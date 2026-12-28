package service

import (
	"fmt"
	"strings"
	"sync"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/utils/eltemplate"
	"github.com/rulego/rulego/api/types"
)

// 安全边界策略：一进程一引擎约束下以包级状态保存
// 当前引擎的 SecurityConfig，供无 engine 上下文的部署期校验（ValidateChainExpressions /
// ValidateChainConfigurations）只读访问；引擎 Start 时应用并校验。
var (
	securityMu       sync.RWMutex
	securityConfig   config.SecurityConfig
	allowedNodeTypes map[string]struct{}
)

// defaultSafeNodeTypes safe 模式未显式配置白名单时的默认 BPM 节点集合：
// 只放行 gflow BPM 节点，排除 RuleGo 原生节点（exprFilter/exprTransform/jsFilter/
// jsSwitch/jsTransform/exec 等直接执行 EL/脚本的节点，避免绕过 eltemplate 能力开关）。
var defaultSafeNodeTypes = []string{
	"start", "end", "startTask", "userTask", "ccTask", "serviceTask",
	"condition", "switch", "msgTypeSwitch", "inclusive", "fork", "join",
	"delay", "subProcess", "waitTask", "startProcess", "httpCall",
	"aiAgent", "automation", "autoPass", "autoReject",
}

// SetSecurityConfig 应用安全边界配置：校验 ELMode 并设置 EL 模板策略与节点白名单。
// ELMode 为 "" 或 compat 时回落 compat；非法值返回 error（Start 拒绝启动）。
// safe 模式未配置 AllowedNodeTypes 时默认启用 BPM 节点白名单（不把 RuleGo 原生节点
// 默认暴露给 safe 部署）；显式配置时以配置为准。
func SetSecurityConfig(sec config.SecurityConfig) error {
	mode, err := eltemplate.NormalizeMode(sec.ELMode)
	if err != nil {
		return err
	}
	eltemplate.SetCurrentPolicy(eltemplate.Policy{Mode: mode})
	names := make([]string, 0, len(sec.AllowedNodeTypes))
	for _, t := range sec.AllowedNodeTypes {
		if t = strings.TrimSpace(t); t != "" {
			names = append(names, t)
		}
	}
	if len(names) == 0 && mode == eltemplate.ModeSafe {
		names = append(names, defaultSafeNodeTypes...)
	}
	allowed := make(map[string]struct{}, len(names))
	for _, t := range names {
		allowed[t] = struct{}{}
	}
	securityMu.Lock()
	securityConfig = config.SecurityConfig{
		ELMode:           string(mode),
		AllowedNodeTypes: append([]string(nil), names...),
	}
	allowedNodeTypes = allowed
	securityMu.Unlock()
	return nil
}

// CurrentSecurityConfig 返回当前生效的安全边界配置快照。
func CurrentSecurityConfig() config.SecurityConfig {
	securityMu.RLock()
	defer securityMu.RUnlock()
	out := securityConfig
	out.AllowedNodeTypes = append([]string(nil), securityConfig.AllowedNodeTypes...)
	return out
}

func hasAllowedNodeTypes() bool {
	securityMu.RLock()
	defer securityMu.RUnlock()
	return len(allowedNodeTypes) > 0
}

func nodeTypeAllowed(nodeType string) bool {
	securityMu.RLock()
	defer securityMu.RUnlock()
	if len(allowedNodeTypes) == 0 {
		return true
	}
	_, ok := allowedNodeTypes[nodeType]
	return ok
}

// ValidateNodeTypeWhitelist 校验链内所有节点类型是否在安全白名单内；白名单为空直接通过。
// 供部署期校验与运行时定义装载复用（防绕过）。
func ValidateNodeTypeWhitelist(chain *types.RuleChain) []string {
	if chain == nil || !hasAllowedNodeTypes() {
		return nil
	}
	var issues []string
	for _, node := range chain.Metadata.Nodes {
		if !nodeTypeAllowed(node.Type) {
			issues = append(issues, fmt.Sprintf("node %s(%s, type=%s): node type %q is not allowed by security.allowed_node_types",
				node.Id, node.Name, node.Type, node.Type))
		}
	}
	return issues
}

// validateNodeTypesAllowedJSON 运行时定义装载路径（PreloadChain/initExecution）的
// 节点类型白名单校验：解析失败交给后续链装载报错，这里不重复拦截。
func validateNodeTypesAllowedJSON(definitionJSON string) error {
	if !hasAllowedNodeTypes() {
		return nil
	}
	chain, err := (&model.WfProcess{DefinitionJSON: definitionJSON}).ToRuleChain()
	if err != nil || chain == nil {
		return nil
	}
	if issues := ValidateNodeTypeWhitelist(chain); len(issues) > 0 {
		return fmt.Errorf("node type not allowed: %w: %s", ErrValidation, FormatConfigIssues(issues))
	}
	return nil
}

// validateExpressionsAllowedJSON 运行时定义装载路径（PreloadChain/initExecution）的
// EL 安全复验：el_mode=safe 下库中已存在的旧定义不经部署校验直接装载时，也要拒绝
// include/fileExists/env 等高危表达式（防 compat 期间落库定义在开启 safe 后继续生效）。
func validateExpressionsAllowedJSON(definitionJSON string) error {
	if eltemplate.CurrentPolicy().Mode != eltemplate.ModeSafe {
		return nil
	}
	chain, err := (&model.WfProcess{DefinitionJSON: definitionJSON}).ToRuleChain()
	if err != nil || chain == nil {
		return nil
	}
	if issues := ValidateChainExpressions(chain); len(issues) > 0 {
		return fmt.Errorf("expression rejected by security policy: %w: %s", ErrValidation, FormatConditionIssues(issues))
	}
	return nil
}

// rawELExpressionKeys 节点配置中承载原始 EL 表达式的字段名（无 ${} 包装）。
var rawELExpressionKeys = map[string]bool{
	"expr": true, "expression": true, "condition": true,
}

// rawELNodeTypes 直接执行原始 EL 表达式的 RuleGo 原生节点类型：仅当部署方显式
// 将节点加入 allowed_node_types 时才会进入流程，此处仍对其全部配置字符串做
// 表达式级 AST 检查（防显式放开后仍能用 include/env/fileExists）。
var rawELNodeTypes = map[string]bool{
	"exprFilter": true, "exprTransform": true, "while": true, "for": true,
}

// validateChainConfigELSafe safe 模式下对全部节点配置与附加信息做递归 EL 扫描：
// 任意字符串里的 ${...} 表达式按混合模板口径检查；配置字段名命中 rawELExpressionKeys
// 或节点类型属于 rawELNodeTypes 时按原始表达式口径检查。条件节点已由
// ValidateChainExpressions 的 validateNodeCases 检查，跳过避免重复报告。
func validateChainConfigELSafe(chain *types.RuleChain) []ConditionIssue {
	if chain == nil || eltemplate.CurrentPolicy().Mode != eltemplate.ModeSafe {
		return nil
	}
	var issues []ConditionIssue
	for _, node := range chain.Metadata.Nodes {
		if conditionNodeTypes[node.Type] {
			continue
		}
		rawAll := rawELNodeTypes[node.Type]
		scanELValue(node, "configuration", map[string]interface{}(node.Configuration), rawAll, &issues)
		scanELValue(node, "additionalInfo", map[string]interface{}(node.AdditionalInfo), rawAll, &issues)
	}
	return issues
}

func scanELValue(node *types.RuleNode, field string, value interface{}, rawAll bool, issues *[]ConditionIssue) {
	if value == nil {
		return
	}
	switch v := value.(type) {
	case string:
		var err error
		// field 是完整路径（如 configuration.expr / additionalInfo.approver.expression），
		// 取末段字段名匹配原始表达式键；数组下标段剥掉。
		leaf := field
		if i := strings.LastIndex(leaf, "."); i >= 0 {
			leaf = leaf[i+1:]
		}
		if i := strings.Index(leaf, "["); i >= 0 {
			leaf = leaf[:i]
		}
		key := strings.ToLower(strings.TrimSpace(leaf))
		if rawAll || rawELExpressionKeys[key] {
			err = eltemplate.CheckExpressionSafe(v)
		} else {
			err = eltemplate.CheckTemplateStringSafe(v)
		}
		if err != nil {
			*issues = append(*issues, ConditionIssue{
				NodeID:     node.Id,
				NodeName:   node.Name,
				NodeType:   node.Type,
				CaseIndex:  -1,
				Expression: field,
				Error:      err.Error(),
			})
		}
	case map[string]interface{}:
		for k, child := range v {
			scanELValue(node, field+"."+k, child, rawAll, issues)
		}
	case []interface{}:
		for i, child := range v {
			scanELValue(node, fmt.Sprintf("%s[%d]", field, i), child, rawAll, issues)
		}
	}
}
