package service

import (
	"encoding/json"
	"testing"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/stretchr/testify/require"
)

// TestReservedVarClassification 锁定保留变量键的各路径归类口径：
// isEngineReservedVarKey（任务级标记）来自 constants 注册表 TaskMark，
// isReservedInstanceVariableKey 来自 InstanceReserved，行为与拆分注册表前一致。
func TestReservedVarClassification(t *testing.T) {
	taskMarks := []string{
		constants.VarsProxyOperator, constants.VarsProxyTime,
		constants.VarsFallbackPolicy, constants.VarsFallbackFrom,
		constants.VarsFallbackReason, constants.VarsFallbackTime,
		constants.VarsSignAddedBy,
		constants.VarsTransferFrom, constants.VarsTransferReason, constants.VarsTransferTime,
		constants.VarsForwardBy, constants.VarsForwardTo,
		constants.VarsTraceOperator, constants.VarsTraceTarget,
		constants.VarsReassignPrefix + "operator",
		constants.VarsStarter, constants.VarsStarterResubmit,
	}
	for _, key := range taskMarks {
		require.True(t, isEngineReservedVarKey(key), "task mark: %s", key)
		require.True(t, isReservedTaskVariableKey(key), "task variable blocked: %s", key)
		require.True(t, isReservedInstanceVariableKey(key), "instance blocked: %s", key)
		require.True(t, constants.IsReservedVarKeyInLayer(key, constants.ReservedLayerVariable), "variable layer: %s", key)
	}

	// 实例级内部键不是任务级标记：实例变量接口禁写，但任务变量接口口径不变。
	instanceOnly := []string{
		constants.VarsRecallCount,
		constants.VarsChildEndReason,
		constants.VarsSubProcessParentNode,
		constants.VarsAIRestartPrefix + "n1",
		constants.VarsAIOutputPrefix + "n1",
	}
	for _, key := range instanceOnly {
		require.False(t, isEngineReservedVarKey(key), "not task mark: %s", key)
		require.False(t, isReservedTaskVariableKey(key), "not task-variable blocked: %s", key)
		require.True(t, isReservedInstanceVariableKey(key), "instance blocked: %s", key)
	}

	// 审批协议键：保留键但既不是任务标记也不是实例接口禁写集（保持旧口径）。
	// _waitSignal 是任务标记 + 实例接口禁写：随等待行建行写入，流转出口剥离、
	// 实例变量接口禁写（否则随下游任务快照扩散污染归档）。
	for _, key := range []string{constants.VarsApproved, constants.VarsComment} {
		require.True(t, constants.IsReservedVarKey(key), "reserved: %s", key)
		require.False(t, isEngineReservedVarKey(key), "not task mark: %s", key)
		require.False(t, isReservedInstanceVariableKey(key), "not instance blocked: %s", key)
		require.False(t, isReservedTaskVariableKey(key), "not task variable blocked: %s", key)
	}
	require.True(t, isEngineReservedVarKey(constants.VarsWaitTaskSignal), "wait signal is task mark")
	require.True(t, isReservedInstanceVariableKey(constants.VarsWaitTaskSignal), "wait signal instance blocked")

	// 顺序签推进缓存只拦任务变量接口，不进任务级剥离集。
	require.True(t, isReservedTaskVariableKey(constants.KeySequentialAssignees))
	require.False(t, isEngineReservedVarKey(constants.KeySequentialAssignees))
	require.False(t, isReservedInstanceVariableKey(constants.KeySequentialAssignees))

	// 普通业务键与相似前缀不命中。
	for _, key := range []string{"amount", "approved_by_risk", "ai_output", "proxy_operator_extra", ""} {
		require.False(t, constants.IsReservedVarKey(key), "reserved? %q", key)
		require.False(t, isEngineReservedVarKey(key), "task mark? %q", key)
		require.False(t, isReservedInstanceVariableKey(key), "instance blocked? %q", key)
		require.False(t, isReservedTaskVariableKey(key), "task variable blocked? %q", key)
	}
}

// TestStripReservedVarsCharacterization 锁定各剥离入口的旧行为集合。
func TestStripReservedVarsCharacterization(t *testing.T) {
	full := func() map[string]interface{} {
		return map[string]interface{}{
			"amount":                             1,
			"approved":                           true,
			"comment":                            "ok",
			"proxy_operator":                     "admin",
			"fallback_policy":                    "auto",
			"transfer_from":                      "u1",
			"forward_by":                         "u1",
			"trace_operator":                     "u1",
			"reassign_operator":                  "admin",
			"reassign_to":                        "u2",
			constants.VarsStarter:                map[string]interface{}{"dept": "d1"},
			constants.VarsStarterResubmit:        "reason",
			constants.VarsRecallCount:            2,
			constants.VarsChildEndReason:         "rejected",
			constants.VarsAIRestartPrefix + "n1": 1,
			constants.VarsAIOutputPrefix + "n1":  "{}",
			constants.KeySequentialAssignees:     []interface{}{"u1"},
		}
	}

	require.Equal(t, map[string]interface{}{
		"amount":                             1,
		"approved":                           true,
		"comment":                            "ok",
		constants.VarsRecallCount:            2,
		constants.VarsChildEndReason:         "rejected",
		constants.VarsAIRestartPrefix + "n1": 1,
		constants.VarsAIOutputPrefix + "n1":  "{}",
		constants.KeySequentialAssignees:     []interface{}{"u1"},
	}, func() map[string]interface{} {
		vars := full()
		stripEngineReservedVars(vars)
		return vars
	}())

	require.Equal(t, map[string]interface{}{
		"amount":                             1,
		"approved":                           true,
		"comment":                            "ok",
		constants.VarsRecallCount:            2,
		constants.VarsChildEndReason:         "rejected",
		constants.VarsAIRestartPrefix + "n1": 1,
		constants.VarsAIOutputPrefix + "n1":  "{}",
	}, func() map[string]interface{} {
		vars := full()
		stripClientReservedVars(vars)
		return vars
	}())

	// 流转出口：任务标记剥离但 _starter 组织快照保留，推进缓存保留。
	require.Equal(t, map[string]interface{}{
		"amount":                             1,
		"approved":                           true,
		"comment":                            "ok",
		constants.VarsStarter:                map[string]interface{}{"dept": "d1"},
		constants.VarsRecallCount:            2,
		constants.VarsChildEndReason:         "rejected",
		constants.VarsAIRestartPrefix + "n1": 1,
		constants.VarsAIOutputPrefix + "n1":  "{}",
		constants.KeySequentialAssignees:     []interface{}{"u1"},
	}, stripReservedTaskVars(full()))

	// 无保留标记时原样返回同一 map（老行为：不触发重建）。
	plain := map[string]interface{}{"amount": 1, constants.KeySequentialAssignees: []string{"u1"}}
	require.Equal(t, plain, stripReservedTaskVars(plain))
	require.Len(t, stripReservedTaskVars(plain), 2)

	// stripReservedMarks：前缀感知剥离，_starter 保留；reassign_* 前缀族键同批剥离
	// （旧精确键集漏剥，重建任务带着上一轮改派留痕）。
	raw, err := json.Marshal(full())
	require.NoError(t, err)
	s := string(raw)
	out := stripReservedMarks(&s)
	require.NotNil(t, out)
	var got map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(*out), &got))
	_, hasProxy := got["proxy_operator"]
	_, hasReassign := got["reassign_operator"]
	_, hasStarter := got[constants.VarsStarter]
	require.False(t, hasProxy)
	require.False(t, hasReassign, "reassign_* 前缀键按 IsTaskMarkVarKey 前缀族口径剥离")
	require.True(t, hasStarter)
	require.NotNil(t, got[constants.VarsRecallCount])
	require.NotNil(t, got[constants.VarsAIRestartPrefix+"n1"])

	// 解析失败/无命中保持原指针语义不变。
	bad := "not-json"
	require.Equal(t, &bad, stripReservedMarks(&bad))
	noop := `{"amount":1}`
	noopPtr := &noop
	require.Same(t, noopPtr, stripReservedMarks(noopPtr))
	require.Nil(t, stripReservedMarks(nil))
}
