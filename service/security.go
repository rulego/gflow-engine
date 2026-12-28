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

// 安全边界策略（D17/D29）：一进程一引擎约束（D26 A）下以包级状态保存
// 当前引擎的 SecurityConfig，供无 engine 上下文的部署期校验（ValidateChainExpressions /
// ValidateChainConfigurations）只读访问；引擎 Start 时应用并校验。
var (
	securityMu       sync.RWMutex
	securityConfig   config.SecurityConfig
	allowedNodeTypes map[string]struct{}
)

// SetSecurityConfig 应用安全边界配置：校验 ELMode 并设置 EL 模板策略与节点白名单。
// ELMode 为 "" 或 compat 时回落 compat；非法值返回 error（Start 拒绝启动）。
func SetSecurityConfig(sec config.SecurityConfig) error {
	mode, err := eltemplate.NormalizeMode(sec.ELMode)
	if err != nil {
		return err
	}
	eltemplate.SetCurrentPolicy(eltemplate.Policy{Mode: mode})
	allowed := make(map[string]struct{}, len(sec.AllowedNodeTypes))
	for _, t := range sec.AllowedNodeTypes {
		if t = strings.TrimSpace(t); t != "" {
			allowed[t] = struct{}{}
		}
	}
	securityMu.Lock()
	securityConfig = config.SecurityConfig{
		ELMode:           string(mode),
		AllowedNodeTypes: append([]string(nil), sec.AllowedNodeTypes...),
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
