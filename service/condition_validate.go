package service

import (
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/utils/eltemplate"
	"github.com/rulego/rulego/api/types"
)

// conditionNodeTypes 携带 cases[].case 条件表达式的节点类型。
// switch 家族与 inclusive 在 Init 时用 el.NewExprTemplate 编译 case；
// condition 为设计器独立条件节点（单元素 cases），同口径校验。
var conditionNodeTypes = map[string]bool{
	constants.NodeTypeSwitch:        true,
	constants.NodeTypeJsSwitch:      true,
	constants.NodeTypeMsgTypeSwitch: true,
	constants.NodeTypeInclusive:     true,
	"condition":                     true,
}

// ConditionIssue DSL 部署期校验的一条问题（条件表达式编译失败或服务函数未注册）。
type ConditionIssue struct {
	NodeID     string `json:"nodeId"`
	NodeName   string `json:"nodeName"`
	NodeType   string `json:"nodeType"`
	CaseIndex  int    `json:"caseIndex"` // 1-based；serviceTask 无 case 时为 -1
	Expression string `json:"expression"`
	Error      string `json:"error"`
}

// serviceFunctionChecker serviceTask 函数名存在性校验器，由组件层
// （components.Services 所在包）经 SetServiceFunctionChecker 注入，避免
// service→components 循环依赖。nil 时跳过函数名校验（宿主未完成装配的场景）。
// 读侧在 Deploy/Update 请求处理路径（ValidateChainExpressions）并发执行，
// 写侧在宿主装配（components.Register）时注入，故须加锁避免并发读写竞态。
var (
	serviceFunctionChecker   func(name string) bool
	serviceFunctionCheckerMu sync.RWMutex
)

// SetServiceFunctionChecker 注入 serviceTask 函数名校验器；传 nil 恢复跳过。并发安全。
func SetServiceFunctionChecker(fn func(name string) bool) {
	serviceFunctionCheckerMu.Lock()
	defer serviceFunctionCheckerMu.Unlock()
	serviceFunctionChecker = fn
}

// serviceFunctionCheckerForRead 并发安全地读取当前校验器（读锁）。
func serviceFunctionCheckerForRead() func(name string) bool {
	serviceFunctionCheckerMu.RLock()
	defer serviceFunctionCheckerMu.RUnlock()
	return serviceFunctionChecker
}

// ValidateChainExpressions 校验链内所有分支条件表达式可编译、serviceTask
// 函数名已注册，返回问题列表（空=通过）。
//
// 背景：链加载（PreloadChain/initExecution）失败目前只 warn，语法错误的
// case 能部署成功、实例启动才炸。本方法供部署/更新/编辑期调用，把失败
// 提前到写入前。注意 el.NewExprTemplate 走 AllowUndefinedVariables，
// 只能抓语法/结构错误（如 !contains），抓不到拼错的 msg 字段名。
func ValidateChainExpressions(chain *types.RuleChain) []ConditionIssue {
	if chain == nil {
		return nil
	}
	nodeIDs := make(map[string]bool, len(chain.Metadata.Nodes))
	for _, node := range chain.Metadata.Nodes {
		nodeIDs[node.Id] = true
	}
	// switch cases[].then 是 connection.type（关系名）不是节点 ID；按节点收集出边
	// 关系，部署期拦住指向不存在连线/节点的分支，避免运行期 TellNext 落空静默卡死。
	outgoing := make(map[string]map[string][]string)
	for _, conn := range chain.Metadata.Connections {
		if outgoing[conn.FromId] == nil {
			outgoing[conn.FromId] = make(map[string][]string)
		}
		outgoing[conn.FromId][conn.Type] = append(outgoing[conn.FromId][conn.Type], conn.ToId)
	}
	var issues []ConditionIssue
	for _, node := range chain.Metadata.Nodes {
		if node.Type == constants.NodeTypeUserTask {
			issues = append(issues, validateUserTaskListeners(node)...)
		}
		cfg := map[string]interface{}(node.Configuration)
		if cfg == nil {
			continue
		}
		if conditionNodeTypes[node.Type] {
			issues = append(issues, validateNodeCases(node, cfg)...)
			issues = append(issues, validateCaseRoutes(node, cfg, outgoing[node.Id], nodeIDs)...)
		}
		if node.Type == constants.NodeTypeServiceTask {
			issues = append(issues, validateServiceTaskFunction(node, cfg)...)
		}
	}
	// safe 模式：对全部节点配置/附加信息做递归 EL 扫描（含显式放开的 RuleGo 原生
	// 表达式节点），仅检查实际 EL 语法，纯文本不误伤。
	if eltemplate.CurrentPolicy().Mode == eltemplate.ModeSafe {
		issues = append(issues, validateChainConfigELSafe(chain)...)
	}
	return issues
}

// validateCaseRoutes 校验 cases[].then 命中本节点出边关系且目标节点存在。
// rulego SwitchNode 按 relationType 路由；then 悬空时 TellNext 落空，实例停在
// 原节点、无待办无报错。
func validateCaseRoutes(node *types.RuleNode, cfg map[string]interface{}, outgoing map[string][]string, nodeIDs map[string]bool) []ConditionIssue {
	cases, _ := cfg["cases"].([]interface{})
	var issues []ConditionIssue
	for idx, raw := range cases {
		c, _ := raw.(map[string]interface{})
		if c == nil {
			continue
		}
		then, _ := c["then"].(string)
		issue := ConditionIssue{
			NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
			CaseIndex:  idx + 1,
			Expression: fmt.Sprint(c["case"]),
		}
		switch {
		case strings.TrimSpace(then) == "":
			issue.Error = "case then target is empty"
		case len(outgoing[then]) == 0:
			issue.Error = fmt.Sprintf("case then %q has no matching outgoing connection", then)
		default:
			reachable := false
			for _, to := range outgoing[then] {
				if nodeIDs[to] {
					reachable = true
					break
				}
			}
			if !reachable {
				issue.Error = fmt.Sprintf("case then %q points to missing node", then)
			}
		}
		if issue.Error != "" {
			issues = append(issues, issue)
		}
	}
	return issues
}

// validateUserTaskListeners 校验 userTask 节点 additionalInfo.listeners：事件限
// enter/leave，函数名非空且已注册（复用 serviceTask 的函数名校验器，与
// components.Services 同一注册面）。与组件侧运行期解析
// （components.parseNodeListeners）解析同一 DSL 结构，改动须两边同步。
func validateUserTaskListeners(node *types.RuleNode) []ConditionIssue {
	v, ok := node.GetAdditionalInfo("listeners")
	if !ok {
		return nil
	}
	items, ok := v.([]interface{})
	if !ok {
		return []ConditionIssue{{
			NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
			CaseIndex: -1, Expression: "listeners",
			Error: "listeners must be an array",
		}}
	}
	var issues []ConditionIssue
	for i, item := range items {
		m, ok := item.(map[string]interface{})
		if !ok {
			issues = append(issues, ConditionIssue{
				NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
				CaseIndex: -1, Expression: fmt.Sprintf("listeners[%d]", i),
				Error: "listener must be an object with event and function",
			})
			continue
		}
		event, _ := m["event"].(string)
		function, _ := m["function"].(string)
		issue := ConditionIssue{
			NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
			CaseIndex: -1, Expression: function,
		}
		switch event {
		case "enter", "leave":
		default:
			issue.Error = fmt.Sprintf("unknown listener event %q (supported: enter, leave)", event)
			issues = append(issues, issue)
			continue
		}
		if function == "" {
			issue.Expression = fmt.Sprintf("listeners[%d].function", i)
			issue.Error = "listener function is empty"
			issues = append(issues, issue)
			continue
		}
		if checker := serviceFunctionCheckerForRead(); checker != nil && !checker(function) {
			issue.Error = "listener function is not registered"
			issues = append(issues, issue)
		}
	}
	return issues
}

var starterFieldPattern = regexp.MustCompile(`msg\._starter\.([A-Za-z_][A-Za-z0-9_]*)`)

var allowedStarterFields = map[string]bool{
	"deptPathIds":   true,
	"deptPathNames": true,
	"managerId":     true,
	"managerName":   true,
}

func validateStarterFields(expression string) string {
	for _, match := range starterFieldPattern.FindAllStringSubmatch(expression, -1) {
		field := match[1]
		if !allowedStarterFields[field] {
			return fmt.Sprintf("unknown starter field %q; supported fields are deptPathIds, deptPathNames, managerId and managerName", field)
		}
	}
	return ""
}

// validateNodeCases 逐条编译 cases[].case，与 rulego SwitchNode.Init 同口径。
func validateNodeCases(node *types.RuleNode, cfg map[string]interface{}) []ConditionIssue {
	cases, _ := cfg["cases"].([]interface{})
	var issues []ConditionIssue
	for idx, raw := range cases {
		c, _ := raw.(map[string]interface{})
		if c == nil {
			continue
		}
		expr, _ := c["case"].(string)
		issue := ConditionIssue{
			NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
			CaseIndex: idx + 1, Expression: expr,
		}
		if expr == "" {
			issue.Error = "empty case expression"
			issues = append(issues, issue)
			continue
		}
		if _, err := eltemplate.NewExprTemplate(expr); err != nil {
			issue.Error = err.Error()
			issues = append(issues, issue)
			continue
		}
		if errMsg := validateStarterFields(expr); errMsg != "" {
			issue.Error = errMsg
			issues = append(issues, issue)
		}
	}
	return issues
}

// validateServiceTaskFunction 校验 functionName 非空且已注册。
// 空 functionName 在运行时必然 TellFailure（ServiceTaskNode.New 清空了默认值），
// 未注册函数同样运行时才炸——两者都应在部署期拦截。
func validateServiceTaskFunction(node *types.RuleNode, cfg map[string]interface{}) []ConditionIssue {
	name, _ := cfg["functionName"].(string)
	issue := ConditionIssue{
		NodeID: node.Id, NodeName: node.Name, NodeType: node.Type,
		CaseIndex: -1, Expression: name,
	}
	if name == "" {
		issue.Error = "functionName is empty"
		return []ConditionIssue{issue}
	}
	if checker := serviceFunctionCheckerForRead(); checker != nil && !checker(name) {
		issue.Error = "function is not registered"
		return []ConditionIssue{issue}
	}
	return nil
}

// ValidateExpressions 编译校验裸条件表达式（设计器编辑期逐条校验用）。
// 返回 下标→编译错误；全部通过时返回空 map。
func ValidateExpressions(expressions []string) map[int]string {
	errs := make(map[int]string)
	for i, expr := range expressions {
		if expr == "" {
			errs[i] = "empty expression"
			continue
		}
		if _, err := eltemplate.NewExprTemplate(expr); err != nil {
			errs[i] = err.Error()
			continue
		}
		if errMsg := validateStarterFields(expr); errMsg != "" {
			errs[i] = errMsg
		}
	}
	return errs
}

// FormatConditionIssues 把问题列表拼成单行可读错误（用于 ErrValidation 消息）。
func FormatConditionIssues(issues []ConditionIssue) string {
	parts := make([]string, 0, len(issues))
	for _, i := range issues {
		if i.CaseIndex > 0 {
			parts = append(parts, fmt.Sprintf("node %s(%s, type=%s) case #%d %q: %s",
				i.NodeID, i.NodeName, i.NodeType, i.CaseIndex, i.Expression, i.Error))
		} else {
			parts = append(parts, fmt.Sprintf("node %s(%s, type=%s) functionName %q: %s",
				i.NodeID, i.NodeName, i.NodeType, i.Expression, i.Error))
		}
	}
	return strings.Join(parts, "; ")
}
