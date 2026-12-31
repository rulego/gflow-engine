package service

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/utils/eltemplate"
)

func resetSecurityForTest(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		_ = SetSecurityConfig(config.SecurityConfig{})
	})
}

func securityTestDefinition() string {
	return `{
		"ruleChain": {"id": "rc-sec", "name": "sec"},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [
				{"id": "start", "type": "start"},
				{"id": "app", "type": "userTask", "name": "审批"},
				{"id": "js", "type": "jsSwitch", "name": "js 分支", "configuration": {"cases": []}},
				{"id": "end", "type": "end"}
			],
			"connections": [
				{"fromId": "start", "toId": "app", "type": "Success"},
				{"fromId": "app", "toId": "js", "type": "Success"},
				{"fromId": "js", "toId": "end", "type": "Success"}
			]
		}
	}`
}

func TestSetSecurityConfigValidation(t *testing.T) {
	resetSecurityForTest(t)
	require.Error(t, SetSecurityConfig(config.SecurityConfig{ELMode: "strict"}))
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: ""}))
	require.Equal(t, eltemplate.ModeCompat, eltemplate.CurrentPolicy().Mode)
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	require.Equal(t, eltemplate.ModeSafe, eltemplate.CurrentPolicy().Mode)
	require.Equal(t, "safe", CurrentSecurityConfig().ELMode)
}

func TestEngineStartRejectsInvalidELMode(t *testing.T) {
	engine, err := NewWorkflowEngineBuilder().SetName("bad-el-mode").
		SetConfig(&config.Config{
			Database: &config.DatabaseConfig{Driver: "postgres", Dsn: "host=127.0.0.1"},
			Security: &config.SecurityConfig{ELMode: "strict"},
		}).Build()
	require.NoError(t, err)
	err = engine.Start(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid security config")
}

func TestELSafeModeRejectsDangerousExpressions(t *testing.T) {
	resetSecurityForTest(t)

	chainWithExpr := func(expr string) *model.WfProcess {
		def := `{"ruleChain":{"id":"rc-el"},"metadata":{"nodes":[
			{"id":"sw","type":"switch","configuration":{"cases":[{"case":` + expr + `,"then":"end"}]}},
			{"id":"end","type":"end"}
		],"connections":[{"fromId":"sw","toId":"end","type":"end"}]}}`
		return &model.WfProcess{ID: "p", DefinitionJSON: def}
	}
	danger := `"${include(\"/etc/passwd\") == \"\"}"`
	normal := `"msg.amount > 100"`

	// compat 默认：既有表达式通过
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{}))
	rc, err := chainWithExpr(danger).ToRuleChain()
	require.NoError(t, err)
	require.Empty(t, ValidateChainExpressions(rc))
	require.Empty(t, ValidateExpressions([]string{`include("/tmp/x") == ""`}))

	// safe：包含 include/env/fileExists 的表达式被拒绝并定位到节点
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	issues := ValidateChainExpressions(rc)
	require.Len(t, issues, 1)
	require.Equal(t, "sw", issues[0].NodeID)
	require.Contains(t, issues[0].Error, "disabled in safe mode")

	require.NotEmpty(t, ValidateExpressions([]string{`env.SECRET == "x"`}))
	require.NotEmpty(t, ValidateExpressions([]string{`fileExists("/etc/passwd")`}))

	// 普通表达式继续通过
	rcOK, err := chainWithExpr(normal).ToRuleChain()
	require.NoError(t, err)
	require.Empty(t, ValidateChainExpressions(rcOK))

	// 运行时装载复验：safe 模式下存量定义中的高危表达式在装载前被拒绝，普通定义放行
	dangerProc := chainWithExpr(danger)
	require.Error(t, validateExpressionsAllowedJSON(dangerProc.DefinitionJSON))
	require.NoError(t, validateExpressionsAllowedJSON(chainWithExpr(normal).DefinitionJSON))
	// compat 模式不做运行时复验（保持旧行为）
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{}))
	require.NoError(t, validateExpressionsAllowedJSON(dangerProc.DefinitionJSON))
}

func TestNodeTypeWhitelist(t *testing.T) {
	resetSecurityForTest(t)
	proc := &model.WfProcess{ID: "p", DefinitionJSON: securityTestDefinition()}
	chain, err := proc.ToRuleChain()
	require.NoError(t, err)

	// 未配置白名单：jsSwitch 允许（兼容）
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{}))
	require.Empty(t, ValidateNodeTypeWhitelist(chain))
	for _, issue := range ValidateChainConfigurations(chain) {
		require.NotContains(t, issue, "not allowed by security.allowed_node_types")
	}

	// 配置白名单：未包含 jsSwitch 被拒（含节点 ID 与类型），审批核心链通过
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{
		AllowedNodeTypes: []string{"start", "userTask", "end", "switch", "condition", "serviceTask", "httpCall", "subProcess"},
	}))
	issues := ValidateNodeTypeWhitelist(chain)
	require.Len(t, issues, 1)
	require.Contains(t, issues[0], "js")
	require.Contains(t, issues[0], "jsSwitch")
	require.Contains(t, issues[0], "not allowed by security.allowed_node_types")

	// 部署期校验入口也带出白名单问题
	all := ValidateChainConfigurations(chain)
	found := false
	for _, issue := range all {
		if strings.Contains(issue, "js") && strings.Contains(issue, "jsSwitch") && strings.Contains(issue, "not allowed by security.allowed_node_types") {
			found = true
		}
	}
	require.True(t, found, "ValidateChainConfigurations 应包含白名单问题: %v", all)

	// 运行时装载路径同样拒绝（防绕过）
	err = validateNodeTypesAllowedJSON(securityTestDefinition())
	require.ErrorIs(t, err, ErrValidation)
	require.Contains(t, err.Error(), "jsSwitch")

	// 白名单包含全部类型时通过
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{
		AllowedNodeTypes: []string{"start", "userTask", "jsSwitch", "end"},
	}))
	require.Empty(t, ValidateNodeTypeWhitelist(chain))
	require.NoError(t, validateNodeTypesAllowedJSON(securityTestDefinition()))
}

// safe 模式默认启用 BPM 节点白名单（RuleGo 原生表达式节点默认拒绝）；
// 即使显式放开 exprFilter，全节点配置递归 AST 扫描仍拦截 include/env/fileExists。
func TestSafeModeBlocksRulegoNativeELNodes(t *testing.T) {
	resetSecurityForTest(t)
	def := `{
		"ruleChain": {"id": "rc-native"},
		"metadata": {
			"nodes": [
				{"id": "f", "type": "exprFilter", "name": "filter", "configuration": {"expr": "include(\"/etc/passwd\") != \"\""}},
				{"id": "end", "type": "end"}
			],
			"connections": [{"fromId": "f", "toId": "end", "type": "Success"}]
		}
	}`
	chain, err := (&model.WfProcess{ID: "p", DefinitionJSON: def}).ToRuleChain()
	require.NoError(t, err)

	// safe 默认白名单拒绝 RuleGo 原生节点（冷装载 / 热重载同口径）
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	whitelistIssues := ValidateNodeTypeWhitelist(chain)
	require.Len(t, whitelistIssues, 1)
	require.Contains(t, whitelistIssues[0], "exprFilter")
	require.Error(t, validateNodeTypesAllowedJSON(def))

	// 显式放开节点类型后，AST 扫描仍拦截危险表达式（表达式字段按原始表达式口径）
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{
		ELMode: "safe", AllowedNodeTypes: []string{"exprFilter", "end"},
	}))
	issues := ValidateChainExpressions(chain)
	require.NotEmpty(t, issues)
	require.Contains(t, issues[0].Error, "disabled in safe mode")
	require.Error(t, validateExpressionsAllowedJSON(def))

	// 普通表达式配置放行（不影响合法原生节点使用）
	normalDef := strings.ReplaceAll(def, `include(\"/etc/passwd\") != \"\"`, `msg.ok == true`)
	normalChain, err := (&model.WfProcess{ID: "p2", DefinitionJSON: normalDef}).ToRuleChain()
	require.NoError(t, err)
	require.Empty(t, ValidateChainExpressions(normalChain))
}

// safe 模式对全部节点配置做递归扫描：非条件节点里的 ${env...} 模板被拒，
// 纯文本（无 ${}）不误伤。
func TestSafeModeScansAllNodeConfigsAndAllowsPlainText(t *testing.T) {
	resetSecurityForTest(t)
	def := `{
		"ruleChain": {"id": "rc-scan-all"},
		"metadata": {
			"nodes": [
				{"id": "st", "type": "serviceTask", "name": "st", "configuration": {
					"functionName": "noop",
					"note": "plain text mentioning env. and include( without template syntax",
					"remark": "${env.SECRET}"
				}},
				{"id": "end", "type": "end"}
			],
			"connections": [{"fromId": "st", "toId": "end", "type": "Success"}]
		}
	}`
	chain, err := (&model.WfProcess{ID: "p-scan", DefinitionJSON: def}).ToRuleChain()
	require.NoError(t, err)

	// compat：不做 safe 扫描
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{}))
	require.Empty(t, ValidateChainExpressions(chain))

	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	issues := ValidateChainExpressions(chain)
	require.Len(t, issues, 1, "仅 ${env.SECRET} 命中，纯文本 note 不误伤")
	require.Equal(t, "st", issues[0].NodeID)
	require.Contains(t, issues[0].Error, "disabled in safe mode")
}

// safe 模式递归扫描按「末段字段名」识别原始表达式键（如 additionalInfo.approver.expression）：
// 嵌套路径下裸表达式里的 include 同样被拦截。
func TestSafeModeScansNestedRawExpressionKey(t *testing.T) {
	resetSecurityForTest(t)
	def := `{
		"ruleChain": {"id": "rc-nested-expr"},
		"metadata": {
			"nodes": [
				{"id": "u", "type": "userTask", "name": "审批", "additionalInfo": {
					"approver": {"expression": "include(\"/etc/passwd\") != \"\""}
				}},
				{"id": "end", "type": "end"}
			],
			"connections": [{"fromId": "u", "toId": "end", "type": "Success"}]
		}
	}`
	chain, err := (&model.WfProcess{ID: "p-nested", DefinitionJSON: def}).ToRuleChain()
	require.NoError(t, err)
	require.NoError(t, SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	issues := ValidateChainExpressions(chain)
	require.NotEmpty(t, issues)
	found := false
	for _, issue := range issues {
		if issue.NodeID == "u" && strings.Contains(issue.Error, "disabled in safe mode") {
			found = true
		}
	}
	require.True(t, found, "嵌套 expression 字段的裸表达式应被 safe 扫描拦截: %+v", issues)
}
