package components

import (
	"testing"
	"time"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
)

// TestComponentLimitsRetry 自定义 NodeRetryMax 与退避时基生效（默认保持原值）。
func TestComponentLimitsRetry(t *testing.T) {
	defer SetLimits(config.Limits{})
	SetLimits(config.Limits{NodeRetryMax: 1, NodeRetryBackoffUnit: 10 * time.Millisecond})
	require.Equal(t, 1, retryCountFromConfig(types.Configuration{"retryCount": float64(5)}, 3))
	require.Equal(t, 1, retryCountFromConfig(types.Configuration{"retryCount": float64(3)}, 2))
	require.Equal(t, 0, retryCountFromConfig(types.Configuration{"retryCount": float64(0)}, 2))
	require.Equal(t, 10*time.Millisecond, retryBackoffDelay(0))
	require.Equal(t, 40*time.Millisecond, retryBackoffDelay(1))
	require.Equal(t, 160*time.Millisecond, retryBackoffDelay(2))

	// 默认（重置后）行为与旧常量一致
	SetLimits(config.Limits{})
	require.Equal(t, 5, retryCountFromConfig(types.Configuration{"retryCount": float64(9)}, 3))
	require.Equal(t, time.Second, retryBackoffDelay(0))
}

// TestComponentLimitsHTTPCallDefaults httpCall 默认超时/重试从 limits 读取。
func TestComponentLimitsHTTPCallDefaults(t *testing.T) {
	defer SetLimits(config.Limits{})
	SetLimits(config.Limits{
		HTTPCallDefaultTimeoutMs:  2500,
		HTTPCallDefaultRetryCount: 1,
		NodeRetryMax:              4,
	})
	n := &HttpCallNode{}
	require.NoError(t, n.Init(types.Config{}, types.Configuration{"url": "http://example.com"}))
	require.Equal(t, 2500, n.Config.TimeoutMs)
	require.Equal(t, 1, n.maxRetries)

	// 显式配置优先
	n2 := &HttpCallNode{}
	require.NoError(t, n2.Init(types.Config{}, types.Configuration{
		"url": "http://example.com", "timeoutMs": float64(700), "retryCount": float64(9),
	}))
	require.Equal(t, 700, n2.Config.TimeoutMs)
	require.Equal(t, 4, n2.maxRetries)
}

// TestComponentLimitsAIAgentDefaults AI 节点默认超时与重走上限从 limits 读取。
func TestComponentLimitsAIAgentDefaults(t *testing.T) {
	defer SetLimits(config.Limits{})
	SetLimits(config.Limits{AIAgentDefaultTimeoutSec: 45, MaxToStarterRestarts: 1})
	n := &AIAgentNode{}
	require.NoError(t, n.Init(types.Config{}, types.Configuration{"agentId": "a1"}))
	require.Equal(t, 45, n.Config.TimeoutSec)
	require.Equal(t, 1, getLimits().MaxToStarterRestarts)
}

// TestComponentLimitsServiceTaskDefaultRetry serviceTask 默认重试从 limits 读取。
func TestComponentLimitsServiceTaskDefaultRetry(t *testing.T) {
	defer SetLimits(config.Limits{})
	SetLimits(config.Limits{ServiceTaskDefaultRetryCount: 1})
	s := &ServiceTaskNode{}
	require.NoError(t, s.Init(types.Config{}, types.Configuration{"functionName": "f1"}))
	require.Equal(t, 1, s.retryCount)
}
