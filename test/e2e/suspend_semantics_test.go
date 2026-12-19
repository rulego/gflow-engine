package e2e

// 挂起语义的端到端用例：挂起期间内部驱动（延时计时器、子流程回传）不得推进实例，
// 唤醒后能续上；同时钉住"挂起实例上的内部续跑不被状态闸拒绝"——AI 拒绝退回发起人
// 一类路径把 ExecuteNext 失败当节点失败降级终止，状态闸对内部调用必须放行。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// delayThenApproveDef：延时 → 审批 → end。延时到期后应出现审批任务。
func delayThenApproveDef(delayMs string) map[string]interface{} {
	approver := map[string]interface{}{
		"approver":    map[string]interface{}{"type": "user", "userIds": []string{"after_delay_approver"}},
		"approveMode": "single",
	}
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "e2e_delay_suspend", "name": "延时后审批", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "delay_node", "type": "delay", "name": "延时",
					"configuration": map[string]interface{}{"delayMs": delayMs}},
				{"id": "after", "type": "userTask", "name": "延时后的审批", "configuration": approver},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "delay_node", "toId": "after", "type": "Success"},
				{"fromId": "delay_node", "toId": "end", "type": "Failure"},
				{"fromId": "after", "toId": "end", "type": "Success"},
				{"fromId": "after", "toId": "end", "type": "Failure"},
			},
		},
	}
}

// tasksOfAssignee 实例下指定办人的任务行，不限状态（挂起级联会把行置 suspended）
func tasksOfAssignee(env *e2eTestEnv, instanceID, assignee string) []*model.WfTask {
	var rows []*model.WfTask
	require.NoError(env.t, env.db.Raw(
		"SELECT * FROM wf_task WHERE process_instance_id = ? AND assignee = ?", instanceID, assignee).
		Scan(&rows).Error)
	return rows
}

// 延时在挂起期间到期：挂起语义要求实例不推进；唤醒后已到期的延时立即续流。
// 唤醒这一步不依赖宿主巡检（巡检有到期宽限加 30 秒节拍，最长约 90 秒）。
func TestE2E_SuspendDuringDelay_NoAdvanceUntilResumed(t *testing.T) {
	env := newE2EEnv(t)
	env.deployRawProcess("e2e_delay_suspend", "e2e_delay_suspend", "延时后审批", delayThenApproveDef("1500"))

	instID := env.startInstance("e2e_delay_suspend", "starter")
	// 延时行落库后立刻挂起，赶在 1.5 秒到期之前
	require.Eventually(t, func() bool { return env.waitingDelayTask(instID) != nil },
		3*time.Second, 20*time.Millisecond, "delay task row should exist")
	rs := env.engine.GetRuntimeService()
	require.NoError(t, rs.SuspendProcessInstance(env.userCtx("admin"), adminActor(), instID))

	// 延时在挂起期间到期
	time.Sleep(2500 * time.Millisecond)
	assert.Equal(t, string(enums.InstanceStatusSuspended), env.instanceStatus(instID))
	assert.Empty(t, tasksOfAssignee(env, instID, "after_delay_approver"),
		"挂起期间延时到期不得推进到下游审批")

	require.NoError(t, rs.ActivateProcessInstance(env.userCtx("admin"), adminActor(), instID))
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "after_delay_approver")) == 1
	}, 4*time.Second, 50*time.Millisecond, "唤醒后已到期的延时应立即续流到下游审批")
}

// 挂起实例上的内部续跑不被状态闸拒绝。AI 节点拒绝退回发起人走的就是这条路径，
// ExecuteNext 报错会被它当成节点失败降级终止实例。
func TestE2E_SuspendedInstance_InternalExecuteNextAllowed(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_susp_internal_next", "挂起实例内部续跑", "single", []string{"approver_b"}, nil)
	instID := env.startInstance("e2e_susp_internal_next", "starter")
	rs := env.engine.GetRuntimeService()
	require.NoError(t, rs.SuspendProcessInstance(env.userCtx("admin"), adminActor(), instID))

	err := env.engine.GetRuntimeServiceInternal().ExecuteNext(
		service.WithInternalCallingMode(env.userCtx("starter")), instID, "approval_node", nil)
	require.NoError(t, err, "内部续跑不得被挂起状态闸拒绝")
	assert.Equal(t, string(enums.InstanceStatusSuspended), env.instanceStatus(instID),
		"内部续跑不改变实例的挂起态")
}

// 父流程停在子流程节点时被挂起：子流程在挂起期间完成，父流程不得推进；唤醒后由
// 卡死巡检的同一入口从子流程节点重入续跑（宿主巡检 5 分钟一拍，这里直接调用）。
func TestE2E_SuspendedParent_SubProcessCompletionDeferred(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_susp_child", "被挂起父流程的子流程", "single", []string{"child_approver"}, nil)
	afterApprover := map[string]interface{}{
		"approver":    map[string]interface{}{"type": "user", "userIds": []string{"parent_approver"}},
		"approveMode": "single",
	}
	env.deployRawProcess("e2e_susp_parent", "e2e_susp_parent_chain", "父流程", map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "e2e_susp_parent_chain", "name": "父流程", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "sub", "type": "subProcess", "name": "子流程",
					"configuration": map[string]interface{}{"targetId": "e2e_susp_child"}},
				{"id": "after", "type": "userTask", "name": "子流程后的审批", "configuration": afterApprover},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "sub", "toId": "after", "type": "Success"},
				{"fromId": "sub", "toId": "end", "type": "Failure"},
				{"fromId": "after", "toId": "end", "type": "Success"},
				{"fromId": "after", "toId": "end", "type": "Failure"},
			},
		},
	})

	rs := env.engine.GetRuntimeService()
	parentID := env.startInstance("e2e_susp_parent", "starter")
	childTask := waitSingleActiveTask(env, "child_approver", "")
	require.NoError(t, rs.SuspendProcessInstance(env.userCtx("admin"), adminActor(), parentID))

	// 子流程在父流程挂起期间完成
	env.approveAs(childTask, "child_approver", "child ok")
	require.Eventually(t, func() bool { return archivedChildCount(env, parentID) == 1 },
		5*time.Second, 50*time.Millisecond, "子实例应归档")
	time.Sleep(800 * time.Millisecond)
	assert.Equal(t, string(enums.InstanceStatusSuspended), env.instanceStatus(parentID))
	assert.Empty(t, tasksOfAssignee(env, parentID, "parent_approver"),
		"父流程挂起期间子流程完成不得推进父流程")

	// 唤醒 + 卡死巡检同款重入
	require.NoError(t, rs.ActivateProcessInstance(env.userCtx("admin"), adminActor(), parentID))
	require.NoError(t, rs.ReDriveProcessInstance(context.Background(), service.SystemActor(), parentID))
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(parentID, "parent_approver")) == 1
	}, 5*time.Second, 50*time.Millisecond, "唤醒后父流程应从子流程节点续跑到后续审批")
}
