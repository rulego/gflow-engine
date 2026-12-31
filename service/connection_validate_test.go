package service

import (
	"strings"
	"testing"
)

// 悬空 connection 端点部署期必须拦下：rulego 加载时不拒绝，走到该边只会静默
// DoOnEnd，实例卡在原节点且无待办无报错。
func TestValidateChainConfigurations_ConnectionEndpoints(t *testing.T) {
	base := `{"ruleChain":{"id":"p1","name":"p"},"metadata":{"nodes":[
		{"id":"start","type":"startTask","name":"发起人"},
		{"id":"end","type":"end","name":"结束"}
	],"connections":[{"fromId":"start","toId":"end","type":"Success"}]}}`
	if issues := ValidateChainConfigurations(chainFromDSL(t, base)); len(issues) != 0 {
		t.Fatalf("合法连线不应报错：%v", issues)
	}

	badTo := strings.Replace(base, `"toId":"end"`, `"toId":"ghost"`, 1)
	issues := ValidateChainConfigurations(chainFromDSL(t, badTo))
	if len(issues) != 1 || !strings.Contains(issues[0], "to node not found") || !strings.Contains(issues[0], "ghost") {
		t.Fatalf("悬空 toId 应被拦截，got: %v", issues)
	}

	// fromId 缺失只是死边（历史 DSL 常见 fromId="start" 而节点表无 start），不拦。
	badFrom := strings.Replace(base, `"fromId":"start"`, `"fromId":"ghost"`, 1)
	if issues := ValidateChainConfigurations(chainFromDSL(t, badFrom)); len(issues) != 0 {
		t.Fatalf("悬空 fromId 只是死边不应拦截，got: %v", issues)
	}
}
