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
			{"id":"sw","type":"switch","configuration":{"cases":[{"case":` + expr + `,"next":"end"}]}}
		],"connections":[]}}`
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
