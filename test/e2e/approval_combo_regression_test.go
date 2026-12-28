package e2e

// 审批节点组合回归：空审批人兜底×all/vote、驳回×条件分支、减签权限、或签×加签同节点审批人。

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// emptyApproverModesDef 空审批人兜底流程：空审批节点 → 下一审批节点 → end。
// 不连 Failure 边，节点报错会直接暴露为实例终止。
func emptyApproverModesDef(key, mode, policy string) map[string]interface{} {
	approverCfg := map[string]interface{}{
		"approver": map[string]interface{}{
			"type":       "initiatorSelect",
			"expression": "${selectApprover}",
		},
		"approveMode": mode,
	}
	if policy != "" {
		approverCfg["emptyApproverPolicy"] = policy
	}
	if mode == "vote" {
		approverCfg["voteRule"] = map[string]interface{}{"type": "count", "value": float64(2)}
	}
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id":   key,
			"name": key,
			"root": true,
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{
					"id":            "approval_node",
					"type":          "userTask",
					"name":          "空审批节点",
					"configuration": approverCfg,
				},
				{
					"id":   "next_node",
					"type": "userTask",
					"name": "下一审批",
					"configuration": map[string]interface{}{
						"approver":    map[string]interface{}{"type": "user", "userIds": []string{"a_next"}},
						"approveMode": "single",
					},
				},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "approval_node", "toId": "next_node", "type": "Success"},
				{"fromId": "next_node", "toId": "end", "type": "Success"},
			},
		},
	}
}

// TestE2E_EmptyApprover_AllAndVoteFallbackAdvanceToNextNode：tenant_admin/park 兜底在
// all/vote 下建平铺任务，兜底审批人通过后应完成本节点并推进下游。
func TestE2E_EmptyApprover_AllAndVoteFallbackAdvanceToNextNode(t *testing.T) {
	cases := []struct {
		name   string
		mode   string
		policy string
	}{
		{"all_tenant_admin", "all", ""},
		{"vote_tenant_admin", "vote", ""},
		{"all_park", "all", "park"},
		{"vote_park", "vote", "park"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			resetE2ETables(t)
			env.clearSideTables()
			env.mockIdentity().SetTenantAdmins([]string{"adm1"})

			key := "ea_modes_" + tc.name
			env.deployRawProcess(key, key, key, emptyApproverModesDef(key, tc.mode, tc.policy))
			instID := env.startInstance(key, "starter1")

			waitFor(t, "fallback task", func() bool {
				return len(nodeTasksFor(t, env, instID, "approval_node")) > 0
			})
			fallback := nodeTasksFor(t, env, instID, "approval_node")[0]
			if tc.policy == "park" {
				require.Equal(t, string(enums.TaskStatusPending), fallback.Status)
				require.NoError(t, env.claimTask("adm1", fallback.ID))
			} else {
				require.Equal(t, string(enums.TaskStatusActive), fallback.Status)
				require.NotNil(t, fallback.Assignee)
				require.Equal(t, "adm1", *fallback.Assignee)
			}

			env.approveAs(fallback.ID, "adm1", "兜底审批通过")

			waitFor(t, "next node task", func() bool {
				return len(env.activeTasksFor(instID, "a_next")) > 0
			})
			assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
				"兜底任务通过后应推进到下一审批节点而不是终止/完结实例")
			nextTask := env.activeTasksFor(instID, "a_next")[0]
			env.approveAs(nextTask.ID, "a_next", "下一节点通过")
			env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
		})
	}
}

// TestE2E_EmptyApprover_CountersignFallbackRejectUsesRejectStrategy：兜底平铺任务拒绝
// 时应按节点驳回策略处理，而非节点失败。
func TestE2E_EmptyApprover_CountersignFallbackRejectUsesRejectStrategy(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)
	env.clearSideTables()
	env.mockIdentity().SetTenantAdmins([]string{"adm1"})

	const key = "ea_modes_all_reject"
	env.deployRawProcess(key, key, key, emptyApproverModesDef(key, "all", ""))
	instID := env.startInstance(key, "starter1")

	waitFor(t, "fallback task", func() bool {
		return len(nodeTasksFor(t, env, instID, "approval_node")) > 0
	})
	fallback := nodeTasksFor(t, env, instID, "approval_node")[0]
	env.rejectAs(fallback.ID, "adm1", "兜底审批驳回")

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated)
	}, 3*time.Second, 20*time.Millisecond, "default reject strategy should terminate instance")
	assert.Empty(t, env.activeTasksFor(instID, "a_next"), "驳回后不得推进下游节点")
}

// TestE2E_RejectToPrev_ConditionalBranch_UsesExecutedPath：条件分支汇合后的 toPrev
// 按实际执行路径回到 small 分支，不重建未走过的 big 分支。
func TestE2E_RejectToPrev_ConditionalBranch_UsesExecutedPath(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)

	fin := gatewayNode{
		"id": "fin", "type": "userTask", "name": "终审",
		"configuration": gatewayNode{
			"approver":     gatewayNode{"type": "user", "userIds": []string{"u_fin"}},
			"approveMode":  "single",
			"selfApproval": "none",
			"reject":       gatewayNode{"strategy": "toPrev", "target": ""},
		},
	}
	const key = "reject_toprev_switch"
	env.deployGatewayProcess(key, "sw",
		[]gatewayNode{
			{
				"id": "sw", "type": "switch", "name": "金额路由",
				"configuration": gatewayNode{"cases": []map[string]interface{}{gwCase("msg.amount > 100", "big")}},
			},
			gwUserTask("big", "single", "u_big"),
			gwUserTask("small", "single", "u_small"),
			fin,
		},
		gwEdge("sw", "big", "big"),
		gwEdge("sw", "small", "Default"),
		gwEdge("big", "fin", "Success"),
		gwEdge("small", "fin", "Success"),
		gwEdge("fin", "end", "Success"),
	)

	instID := env.startInstanceWithVars(key, "starter1", map[string]interface{}{"amount": 50})
	waitFor(t, "small branch task", func() bool {
		return len(env.activeTasksFor(instID, "u_small")) == 1
	})
	smallTask := env.activeTasksFor(instID, "u_small")[0]
	env.approveAs(smallTask.ID, "u_small", "小额通过")

	waitFor(t, "fin task", func() bool {
		return len(env.activeTasksFor(instID, "u_fin")) == 1
	})
	finTask := env.activeTasksFor(instID, "u_fin")[0]
	env.rejectAs(finTask.ID, "u_fin", "退回上一审批节点")

	waitFor(t, "small re-opened", func() bool {
		return len(env.activeTasksFor(instID, "u_small")) == 1
	})
	assert.Empty(t, env.activeTasksFor(instID, "u_big"), "不得重建未执行过的 big 分支任务")
	var bigTasks int64
	require.NoError(t, env.db.Raw("SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_def_key = ?", instID, "big").Scan(&bigTasks).Error)
	assert.Zero(t, bigTasks, "big 分支从未执行，不应产生任务行")

	// 回退后的 small 再审通过，终审再通过，全链应正常完结
	env.approveAs(env.activeTasksFor(instID, "u_small")[0].ID, "u_small", "小额再审通过")
	waitFor(t, "fin after rework", func() bool {
		return len(env.activeTasksFor(instID, "u_fin")) == 1
	})
	env.approveAs(env.activeTasksFor(instID, "u_fin")[0].ID, "u_fin", "终审通过")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_RejectToNode_UnexecutedBranchFallsBack：条件分支跳过 big 分支后，终审
// 节点配置 toNode=big 仍不能跳进从未执行的分支（运行期校验兜底终止/走 Failure 边）。
func TestE2E_RejectToNode_UnexecutedBranchFallsBack(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)

	fin := gatewayNode{
		"id": "fin", "type": "userTask", "name": "终审",
		"configuration": gatewayNode{
			"approver":     gatewayNode{"type": "user", "userIds": []string{"u_fin"}},
			"approveMode":  "single",
			"selfApproval": "none",
			"reject":       gatewayNode{"strategy": "toNode", "target": "big"},
		},
	}
	const key = "reject_tonode_switch"
	env.deployGatewayProcess(key, "sw",
		[]gatewayNode{
			{
				"id": "sw", "type": "switch", "name": "金额路由",
				"configuration": gatewayNode{"cases": []map[string]interface{}{gwCase("msg.amount > 100", "big")}},
			},
			gwUserTask("big", "single", "u_big"),
			gwUserTask("small", "single", "u_small"),
			fin,
		},
		gwEdge("sw", "big", "big"),
		gwEdge("sw", "small", "Default"),
		gwEdge("big", "fin", "Success"),
		gwEdge("small", "fin", "Success"),
		gwEdge("fin", "end", "Success"),
	)

	instID := env.startInstanceWithVars(key, "starter1", map[string]interface{}{"amount": 50})
	waitFor(t, "small branch task", func() bool {
		return len(env.activeTasksFor(instID, "u_small")) == 1
	})
	env.approveAs(env.activeTasksFor(instID, "u_small")[0].ID, "u_small", "小额通过")
	waitFor(t, "fin task", func() bool {
		return len(env.activeTasksFor(instID, "u_fin")) == 1
	})
	env.rejectAs(env.activeTasksFor(instID, "u_fin")[0].ID, "u_fin", "驳回指定未执行分支")

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated)
	}, 3*time.Second, 20*time.Millisecond, "未执行目标降级且无 Failure 边时应终止实例")
	assert.Empty(t, env.activeTasksFor(instID, "u_big"), "不得重建未执行过的 big 分支任务")
	var bigTasks int64
	require.NoError(t, env.db.Raw("SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_def_key = ?", instID, "big").Scan(&bigTasks).Error)
	assert.Zero(t, bigTasks, "big 分支从未执行，不应产生任务行")
}

// TestE2E_ReduceSign_ConfiguredRejected_AddSignRemovable：会签节点上流程配置审批人
// 不可被同节点参与人减签，自己加签的人可以减掉；拒绝后事务回滚，配置审批人任务保留。
func TestE2E_ReduceSign_ConfiguredRejected_AddSignRemovable(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)
	env.deploySimpleProcess("reduce_sign_hardening", "减签权限加固", "all", []string{"u_a", "u_b"}, nil)
	instID := env.startInstance("reduce_sign_hardening", "starter1")

	waitFor(t, "countersign tasks", func() bool {
		return len(env.activeTasksFor(instID, "u_a")) == 1 && len(env.activeTasksFor(instID, "u_b")) == 1
	})
	var parent *model.WfTask
	for _, tk := range nodeTasksFor(t, env, instID, "approval_node") {
		if tk.ParentID == nil || *tk.ParentID == "" {
			parent = tk
			break
		}
	}
	require.NotNil(t, parent, "会签节点应有聚合父行")

	taskSvc := env.engine.GetTaskService()
	actorA := service.Actor{UserID: "u_a", TenantID: e2eTenantID}
	require.NoError(t, taskSvc.AddSign(env.userCtxAs("u_a"), actorA, parent.ID, []string{"u_c"}, "加签 c"))
	waitFor(t, "add-sign task", func() bool {
		return len(env.activeTasksFor(instID, "u_c")) == 1
	})

	err := taskSvc.ReduceSign(env.userCtxAs("u_a"), actorA, parent.ID, []string{"u_b"}, "减配置审批人")
	require.ErrorIs(t, err, service.ErrValidation, "配置审批人不可减签")
	assert.Len(t, env.activeTasksFor(instID, "u_b"), 1, "被拒后配置审批人任务应保留")
	assert.Len(t, env.activeTasksFor(instID, "u_c"), 1, "整笔事务回滚，加签人任务也应保留")

	require.NoError(t, taskSvc.ReduceSign(env.userCtxAs("u_a"), actorA, parent.ID, []string{"u_c"}, "移除自己加签的 c"))
	waitFor(t, "add-sign removed", func() bool {
		return len(env.activeTasksFor(instID, "u_c")) == 0
	})

	env.approveAs(env.activeTasksFor(instID, "u_a")[0].ID, "u_a", "a 同意")
	env.approveAs(env.activeTasksFor(instID, "u_b")[0].ID, "u_b", "b 同意")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_ReduceSign_CompletesParentWithDuration：减签移除最后一张未决加签票后，
// 父任务经减签路径定局，必须与普通完成路径一致写入 Duration（否则会签耗时统计漏计）。
func TestE2E_ReduceSign_CompletesParentWithDuration(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)
	env.deploySimpleProcess("reduce_sign_duration", "减签完结耗时", "all", []string{"u_a", "u_b"}, nil)
	instID := env.startInstance("reduce_sign_duration", "starter1")

	waitFor(t, "countersign tasks", func() bool {
		return len(env.activeTasksFor(instID, "u_a")) == 1 && len(env.activeTasksFor(instID, "u_b")) == 1
	})
	var parent *model.WfTask
	for _, tk := range nodeTasksFor(t, env, instID, "approval_node") {
		if tk.ParentID == nil || *tk.ParentID == "" {
			parent = tk
			break
		}
	}
	require.NotNil(t, parent, "会签节点应有聚合父行")

	taskSvc := env.engine.GetTaskService()
	actorA := service.Actor{UserID: "u_a", TenantID: e2eTenantID}
	require.NoError(t, taskSvc.AddSign(env.userCtxAs("u_a"), actorA, parent.ID, []string{"u_c"}, "加签 c"))
	waitFor(t, "add-sign task", func() bool {
		return len(env.activeTasksFor(instID, "u_c")) == 1
	})

	env.approveAs(env.activeTasksFor(instID, "u_a")[0].ID, "u_a", "a 同意")
	env.approveAs(env.activeTasksFor(instID, "u_b")[0].ID, "u_b", "b 同意")
	require.NotEqual(t, string(enums.InstanceStatusCompleted), env.instanceStatus(instID),
		"u_c 未决时节点不应完成")

	// 减掉最后未决加签票：剩余 a/b 均已通过 → 父任务经减签路径定局并推进完结
	require.NoError(t, taskSvc.ReduceSign(env.userCtxAs("u_a"), actorA, parent.ID, []string{"u_c"}, "移除加签 c"))
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
	waitFor(t, "parent duration recorded", func() bool {
		var rows []model.WfHiTask
		if err := env.db.Where("process_instance_id = ? AND parent_id IS NULL AND approval_type = ?",
			instID, string(enums.ApprovalTypeCountersign)).Find(&rows).Error; err != nil {
			return false
		}
		for _, r := range rows {
			if r.Status == string(enums.TaskStatusCompleted) && r.Duration != nil {
				return true
			}
		}
		return false
	})
}

// TestE2E_AnyNode_AddSign_CoApproverNoDuplicateTask：或签节点加签同节点审批人时去重，
// 不产生重复待办。
func TestE2E_AnyNode_AddSign_CoApproverNoDuplicateTask(t *testing.T) {
	env := newE2EEnv(t)
	resetE2ETables(t)
	env.deploySimpleProcess("any_addsign_coapprover", "或签加签同节点审批人", "any", []string{"u_a", "u_b"}, nil)
	instID := env.startInstance("any_addsign_coapprover", "starter1")

	waitFor(t, "both or-sign tasks", func() bool {
		return len(env.activeTasksFor(instID, "u_a")) == 1 && len(env.activeTasksFor(instID, "u_b")) == 1
	})
	aTask := env.activeTasksFor(instID, "u_a")[0]
	err := env.engine.GetTaskService().AddSign(
		env.userCtxAs("u_a"),
		service.Actor{UserID: "u_a", TenantID: e2eTenantID},
		aTask.ID, []string{"u_b"}, "加签同节点审批人",
	)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "u_b")) == 1
	}, time.Second, 20*time.Millisecond, "b 仍只应持有原有一张 active 任务")
	var totalActive int64
	require.NoError(t, env.db.Raw("SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_def_key = ? AND status = ?",
		instID, "approval_node", string(enums.TaskStatusActive)).Scan(&totalActive).Error)
	assert.Equal(t, int64(2), totalActive, "或签节点仍应只有两张 active 任务（a、b），不得多出加签子任务")

	bTask := env.activeTasksFor(instID, "u_b")[0]
	env.approveAs(bTask.ID, "u_b", "或签通过")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}
