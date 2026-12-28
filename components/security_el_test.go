package components

import (
	"testing"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/service"
)

func resetComponentSecurity(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		_ = service.SetSecurityConfig(config.SecurityConfig{})
	})
}

func TestCCTaskConfigValidationSafeEL(t *testing.T) {
	resetComponentSecurity(t)
	cfg := map[string]interface{}{"ccUserIds": []interface{}{"${include(\"/etc/passwd\")}"}}

	// compat：既有模板可编译
	require.NoError(t, service.SetSecurityConfig(config.SecurityConfig{}))
	require.Empty(t, validateCCTaskConfig(cfg))

	// safe：高危模板被部署期校验拒绝
	require.NoError(t, service.SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))
	issues := validateCCTaskConfig(cfg)
	require.Len(t, issues, 1)
	require.Contains(t, issues[0], "disabled in safe mode")

	// 普通模板仍通过
	require.Empty(t, validateCCTaskConfig(map[string]interface{}{"ccUserIds": []interface{}{"${msg.owner}"}}))
}

func TestNodeInitSafeELRejectsIncludeTemplate(t *testing.T) {
	resetComponentSecurity(t)
	require.NoError(t, service.SetSecurityConfig(config.SecurityConfig{ELMode: "safe"}))

	n := &HttpCallNode{}
	err := n.Init(types.Config{}, types.Configuration{"url": `${include("/etc/passwd")}`})
	require.Error(t, err)
	require.Contains(t, err.Error(), "disabled in safe mode")

	// 普通变量模板可正常初始化
	n2 := &HttpCallNode{}
	require.NoError(t, n2.Init(types.Config{}, types.Configuration{"url": "http://example.com/${msg.id}"}))

	// compat 下既有行为不变
	require.NoError(t, service.SetSecurityConfig(config.SecurityConfig{}))
	n3 := &HttpCallNode{}
	require.NoError(t, n3.Init(types.Config{}, types.Configuration{"url": `${include("/tmp/x")}`}))
}
