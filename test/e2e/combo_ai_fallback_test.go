package e2e

// 场景 2、3：智能体未裁决转人工兜底，以及调用失败后的处理。
//   - unresolved=human：兜底人同意则继续、拒绝则走拒绝策略；多兜底人需全部表态
//   - 兜底人为空时放行并标记；unresolved=pass / reject
//   - 调用失败/超时：有兜底人建待办；无兜底人走 Failure 边，没有 Failure 边则实例终止

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// comboChainWithFallback 发起、审批、智能体、审批依次相连；aiExtra 为智能体节点追加配置。
func comboChainWithFallback(key string, aiExtra map[string]interface{}) map[string]interface{} {
	return comboLinearDef(key, []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", aiExtra),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil)
}

// comboNodeStatuses 指定节点在运行表与归档表中全部任务行的状态
func comboNodeStatuses(env *e2eTestEnv, instanceID, defKey string) []string {
	env.t.Helper()
	out := []string{}
	for _, tk := range comboAllTasks(env, instanceID)[defKey] {
		out = append(out, tk.TaskType+"/"+tk.Status)
	}
	return out
}

// comboAIUnresolved 无裁决标记的智能体输出
func comboAIUnresolved(call int, input string) (string, error) {
	return "这份申请材料基本完整，未见明显风险。", nil
}

func TestE2E_Combo_AI_Unresolved_HumanFallback_SingleApprove(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_approve"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{},
		"failureHandler": []string{"combo_fb1"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	fb := comboWaitTasks(env, inst, "combo_fb1", 1)
	assert.Equal(t, "ai_node", fb[0].TaskDefKey, "兜底待办挂在智能体节点上")
	assert.Equal(t, "userTask", fb[0].TaskType)
	require.NotNil(t, fb[0].Description, "兜底待办应说明原因")
	assert.Contains(t, *fb[0].Description, "未按判定协议")
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_b"), "人工表态前下游不得出任务")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst))

	env.approveAs(fb[0].ID, "combo_fb1", "人工判定同意")

	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount(), "人工结论直接路由，不再调用智能体")
	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
	statuses := comboNodeStatuses(env, inst, "ai_node")
	t.Logf("智能体节点任务行: %v", statuses)
	for _, s := range statuses {
		assert.False(t, strings.HasSuffix(s, "/pending") || strings.HasSuffix(s, "/active"),
			"实例完结后智能体节点不应残留未终结的任务行，实际 %v", statuses)
	}
}

func TestE2E_Combo_AI_Unresolved_HumanFallback_SingleReject_Terminates(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_reject"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{"rejectStrategy": "terminate"},
		"failureHandler": []string{"combo_fb1"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")
	fb := comboWaitTasks(env, inst, "combo_fb1", 1)

	env.rejectAs(fb[0].ID, "combo_fb1", "人工判定拒绝")

	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Equal(t, 1, exec.callCount())
	assert.Empty(t, env.activeTasksFor(inst, ""), "终止后不应留下在办任务")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"))
}

func TestE2E_Combo_AI_Unresolved_HumanFallback_TwoHandlers_NeedBoth(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_two"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{},
		"failureHandler": []string{"combo_fb1", "combo_fb2"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")
	h1 := comboWaitTasks(env, inst, "combo_fb1", 1)
	h2 := comboWaitTasks(env, inst, "combo_fb2", 1)
	assert.Len(t, h2, 1)

	// 一人同意：另一人仍在办，流程继续等待
	env.approveAs(h1[0].ID, "combo_fb1", "同意")
	time.Sleep(800 * time.Millisecond)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst))
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_b"), "仍有兜底人未表态时下游不得出任务")

	// 第二人同意：放行
	env.approveAs(h2[0].ID, "combo_fb2", "同意")
	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount(), "人工结论路由不重复调用智能体")
	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_Unresolved_HumanFallback_TwoHandlers_OneRejects(t *testing.T) {
	env := newE2EEnv(t)
	comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_two_reject"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{"rejectStrategy": "terminate"},
		"failureHandler": []string{"combo_fb1", "combo_fb2"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")
	h1 := comboWaitTasks(env, inst, "combo_fb1", 1)
	h2 := comboWaitTasks(env, inst, "combo_fb2", 1)

	// 一人同意、另一人拒绝：按拒绝策略处理
	env.approveAs(h1[0].ID, "combo_fb1", "同意")
	env.rejectAs(h2[0].ID, "combo_fb2", "拒绝")

	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.activeTasksFor(inst, ""), "终止后不应留下在办任务")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"))
}

func TestE2E_Combo_AI_Unresolved_NoHandler_Passes(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_nohandler"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision": map[string]interface{}{},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	// 未配置兜底人：放行，不建任何待办，下游直接出任务
	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount())
	assert.Len(t, env.activeTasksFor(inst, ""), 1, "除下游审批外不应有其它在办任务")
	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_Unresolved_StrategyPass_IgnoresHandler(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_pass"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{"unresolved": "pass"},
		"failureHandler": []string{"combo_fb1"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount())
	assert.Empty(t, activeTasksOfAssignee(env, "combo_fb1"), "unresolved=pass 时不建兜底待办")
}

func TestE2E_Combo_AI_Unresolved_StrategyReject_ToStarter(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, comboAIUnresolved)
	key := "combo_ai_unres_reject_strategy"
	comboDeploy(env, key, comboChainToStarterWithAI(key, map[string]interface{}{
		"decision":       map[string]interface{}{"unresolved": "reject", "rejectStrategy": "toStarter"},
		"failureHandler": []string{"combo_fb1"},
	}))

	inst := env.startInstance(key, "combo_starter")
	a1 := comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(a1[0].ID, "combo_u_a", "首次提交")

	// unresolved=reject：即使配置了兜底人也不建待办，直接按拒绝策略退回发起人，
	// 流程停在发起人的待修改任务上
	starterTask := waitStarterResubmitTask(env, inst, "combo_starter")
	assert.Equal(t, "这份申请材料基本完整，未见明显风险。", comboVarsOf(env, starterTask)[constants.VarsStarterResubmit],
		"退回原因是智能体未裁决时的原始输出")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_fb1"))
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_a"), "发起人重新提交前审批任务不重建")
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_b"))
	assert.Equal(t, 1, exec.callCount())

	// 发起人重新提交后重走审批
	require.NoError(t, env.resubmitAs(starterTask.ID, "combo_starter", "已补充", nil))
	a2 := comboWaitTasks(env, inst, "combo_u_a", 1)
	assert.NotEqual(t, a1[0].ID, a2[0].ID, "重新提交后应重建审批任务")
}

// comboChainToStarterWithAI 发起、审批、智能体、审批依次相连的流程定义，智能体配置由调用方给出。
func comboChainToStarterWithAI(key string, aiExtra map[string]interface{}) map[string]interface{} {
	return comboLinearDef(key, []map[string]interface{}{
		comboStart(),
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", aiExtra),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil)
}

func TestE2E_Combo_AI_CallFailure_HandlerApprove_Continues(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "", errors.New("agent unavailable: 503")
	})
	key := "combo_ai_fail_handler"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{},
		"failureHandler": []string{"combo_fb1"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	fb := comboWaitTasks(env, inst, "combo_fb1", 1)
	require.NotNil(t, fb[0].Description)
	assert.Contains(t, *fb[0].Description, "调用失败", "兜底待办应说明调用失败")
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_b"))
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst), "调用失败有兜底人时实例保持 active")

	env.approveAs(fb[0].ID, "combo_fb1", "人工处理完成")
	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount(), "人工结论路由不重试智能体")
	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_CallTimeout_HandlerReject_Terminates(t *testing.T) {
	env := newE2EEnv(t)
	comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "", context.DeadlineExceeded
	})
	key := "combo_ai_timeout_reject"
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision":       map[string]interface{}{},
		"failureHandler": []string{"combo_fb1", "combo_fb2"},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")
	h1 := comboWaitTasks(env, inst, "combo_fb1", 1)
	h2 := comboWaitTasks(env, inst, "combo_fb2", 1)

	env.approveAs(h1[0].ID, "combo_fb1", "同意")
	env.rejectAs(h2[0].ID, "combo_fb2", "拒绝")

	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.activeTasksFor(inst, ""))
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"))
}

func TestE2E_Combo_AI_CallFailure_NoHandler_NoFailureEdge_Terminates(t *testing.T) {
	env := newE2EEnv(t)
	comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "", errors.New("agent unavailable: 503")
	})
	key := "combo_ai_fail_noedge"
	nodes := []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{"decision": map[string]interface{}{}}),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
		comboEnd(),
	}
	// 智能体节点不接 Failure 边
	comboDeploy(env, key, comboDef(key, nodes, []map[string]interface{}{
		comboConn("node_a", "ai_node", "Success"),
		comboConn("node_a", "end", "Failure"),
		comboConn("ai_node", "node_b", "Success"),
		comboConn("node_b", "end", "Success"),
		comboConn("node_b", "end", "Failure"),
	}, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.activeTasksFor(inst, ""), "终止后不应留下在办任务")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"))
	assert.Contains(t, comboEndReason(env, inst), "503", "实例结束原因应带上调用失败的错误信息")
}

func TestE2E_Combo_AI_CallFailure_NoHandler_FailureEdgeToRescueApproval(t *testing.T) {
	env := newE2EEnv(t)
	comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "", errors.New("agent unavailable: 503")
	})
	key := "combo_ai_fail_rescue"
	nodes := []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{"decision": map[string]interface{}{}}),
		comboUserTask("rescue", []string{"combo_u_rescue"}, nil),
		comboEnd(),
	}
	comboDeploy(env, key, comboDef(key, nodes, []map[string]interface{}{
		comboConn("node_a", "ai_node", "Success"),
		comboConn("node_a", "end", "Failure"),
		comboConn("ai_node", "end", "Success"),
		comboConn("ai_node", "rescue", "Failure"),
		comboConn("rescue", "end", "Success"),
		comboConn("rescue", "end", "Failure"),
	}, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	// 失败沿 Failure 边到达补救审批节点：实例保持 active，补救审批人收到待办
	rescue := comboWaitTasks(env, inst, "combo_u_rescue", 1)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst))
	env.approveAs(rescue[0].ID, "combo_u_rescue", "补救通过")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_CallFailure_NoHandler_FailureEdgeSkipsApproval(t *testing.T) {
	env := newE2EEnv(t)
	comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "", errors.New("agent unavailable: 503")
	})
	key := "combo_ai_fail_edge"
	// 智能体节点同步调用且不配兜底人；Failure 边直达 end
	comboDeploy(env, key, comboChainWithFallback(key, map[string]interface{}{
		"decision": map[string]interface{}{},
	}))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	// 失败沿 Failure 边到达 end：按 end 正常完结，下游审批不出任务
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"), "失败分支直达 end，下游审批不应出任务")
	assert.Empty(t, env.activeTasksFor(inst, ""))
}
