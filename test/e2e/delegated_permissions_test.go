package e2e

// 协办（delegate）权限回归：协办中的任务只允许协办人提交意见并归还，
// 不开放转办/协办/加签/减签/回退/取消签收；原审批人可收回协办，归还后可再次协办；
// 系统改投保留协办关系，管理员改派终止协办关系。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

func delegatedPermDef(key string) map[string]interface{} {
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": key, "name": key, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "start", "type": "startTask", "name": "发起人"},
				{
					"id": "approval_node", "type": "userTask", "name": "审批",
					"configuration": map[string]interface{}{
						"approver":    map[string]interface{}{"type": "user", "userIds": []string{"a_user"}},
						"approveMode": "single",
					},
					"additionalInfo": map[string]interface{}{
						"actionPermissions": map[string]interface{}{
							"transfer": true, "delegate": true, "return": true,
							"addSign": true, "reduceSign": true, "uploadAttachment": true, "addComment": true,
						},
					},
				},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "start", "toId": "approval_node", "type": "Success"},
				{"fromId": "approval_node", "toId": "end", "type": "Success"},
				{"fromId": "approval_node", "toId": "end", "type": "Failure"},
			},
		},
	}
}

func TestE2E_DelegatedTask_PermissionsAndReDelegate(t *testing.T) {
	env := newE2EEnv(t)
	env.deployRawProcess("dlg_perm_e2e", "dlg_perm_e2e", "协办权限", delegatedPermDef("dlg_perm_e2e"))
	instID := env.startInstance("dlg_perm_e2e", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	taskSvc := env.engine.GetTaskService()

	// 普通审批人拥有设计器开启的全部可选动作
	detail, err := env.engine.GetRuntimeService().GetProcessInstanceDetail(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, instID)
	require.NoError(t, err)
	for _, key := range []string{"transfer", "delegate", "return", "addSign", "uploadAttachment"} {
		assert.Equal(t, true, detail.ActionPermissions[key], "协办前审批人应有 %s 权限位", key)
	}

	require.NoError(t, taskSvc.Delegate(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "b_user", "请先协办"))

	// 协办中：只保留通过/拒绝、附件（意见随通过/拒绝提交，独立评论位不下发，
	// 桌面/移动端按钮同源渲染——2026-12-28 起与移动端「协办只有通过/拒绝」口径对齐）
	detail, err = env.engine.GetRuntimeService().GetProcessInstanceDetail(env.userCtxAs("b_user"),
		service.Actor{UserID: "b_user", TenantID: e2eTenantID}, instID)
	require.NoError(t, err)
	assert.Equal(t, true, detail.ActionPermissions["approve"])
	assert.Equal(t, true, detail.ActionPermissions["reject"])
	assert.NotEqual(t, true, detail.ActionPermissions["addComment"], "协办票不下发独立评论位")
	assert.Equal(t, true, detail.ActionPermissions["uploadAttachment"])
	for _, key := range []string{"transfer", "delegate", "return", "addSign", "reduceSign", "unclaim", "urge"} {
		v, ok := detail.ActionPermissions[key]
		assert.False(t, ok && v == true, "协办中不应下发 %s 权限位", key)
	}
	assert.True(t, detail.CurrentUserActivityTask.Delegated, "协办人的当前任务应标记为协办票")

	// 原审批人视角：拿到收回协办的权限位与协办任务 ID
	ownerView, err := env.engine.GetRuntimeService().GetProcessInstanceDetail(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, instID)
	require.NoError(t, err)
	assert.Equal(t, true, ownerView.ActionPermissions["resolve"], "原审批人应可收回协办")
	assert.Equal(t, task.ID, ownerView.DelegatedTaskID)

	// 写路径兜底：绕过按钮直接调用同样被拒绝
	actorB := service.Actor{UserID: "b_user", TenantID: e2eTenantID}
	ctxB := env.userCtxAs("b_user")
	require.ErrorIs(t, taskSvc.Transfer(ctxB, actorB, task.ID, "c_user", "转办"), service.ErrValidation)
	require.ErrorIs(t, taskSvc.Delegate(ctxB, actorB, task.ID, "c_user", "再协办"), service.ErrValidation)
	require.ErrorIs(t, taskSvc.AddSign(ctxB, actorB, task.ID, []string{"c_user"}, "加签"), service.ErrValidation)
	require.ErrorIs(t, taskSvc.ReduceSign(ctxB, actorB, task.ID, []string{"c_user"}, "减签"), service.ErrValidation)
	require.ErrorIs(t, taskSvc.Return(ctxB, actorB, task.ID, "approval_node", "回退", nil), service.ErrValidation)
	require.ErrorIs(t, taskSvc.Unclaim(ctxB, actorB, task.ID), service.ErrValidation, "协办中不能取消签收")
	stillDelegated := env.taskByID(task.ID)
	require.Equal(t, "b_user", *stillDelegated.Assignee, "取消签收被拒后办理人不变")
	require.Equal(t, "a_user", *stillDelegated.Owner, "取消签收被拒后 Owner 不变")

	// 协办人提交意见后归还原审批人
	env.approveAs(task.ID, "b_user", "协办意见")

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "a_user")) == 1
	}, 3*time.Second, 20*time.Millisecond, "协办办结后任务应归还原审批人")

	detail, err = env.engine.GetRuntimeService().GetProcessInstanceDetail(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, instID)
	require.NoError(t, err)
	assert.Equal(t, true, detail.ActionPermissions["delegate"], "归还原审批人后恢复协办按钮位")
	assert.NotEqual(t, true, detail.ActionPermissions["resolve"], "归还后不再下发收回协办")

	// 原审批人可以再次发起协办，并在协办人办理前收回
	require.NoError(t, taskSvc.Delegate(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "c_user", "再次协办"))
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "c_user")) == 1
	}, 3*time.Second, 20*time.Millisecond, "再次协办应落到 c_user")
	require.NoError(t, taskSvc.Resolve(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID))
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "a_user")) == 1 && len(env.activeTasksFor(instID, "c_user")) == 0
	}, 3*time.Second, 20*time.Millisecond, "收回协办后任务回到原审批人名下")
	// 无关人不能替原审批人收回
	require.Error(t, taskSvc.Resolve(env.userCtxAs("c_user"), service.Actor{UserID: "c_user", TenantID: e2eTenantID}, task.ID))

	// 协办人离岗：系统改投保留协办关系，接手人提交意见后仍归还原审批人
	require.NoError(t, taskSvc.Delegate(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "c_user", "协办给即将离岗的人"))
	sysCtx := service.WithInternalCallingMode(context.Background())
	_, err = taskSvc.Reassign(sysCtx, service.Actor{UserID: constants.UserSystem, TenantID: e2eTenantID},
		task.ID, "d_user", "离岗交接")
	require.NoError(t, err)
	redirected := env.taskByID(task.ID)
	require.Equal(t, "d_user", *redirected.Assignee)
	require.Equal(t, "a_user", *redirected.Owner, "系统改投不终止协办关系")
	env.approveAs(task.ID, "d_user", "接手人的协办意见")
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "a_user")) == 1
	}, 3*time.Second, 20*time.Millisecond, "接手人提交意见后应归还原审批人")

	// 管理员改派终止协办关系：新受理人即最终办理人
	require.NoError(t, taskSvc.Delegate(env.userCtxAs("a_user"),
		service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "c_user", "协办给 c"))
	_, err = taskSvc.Reassign(context.Background(),
		service.Actor{UserID: "admin_user", TenantID: e2eTenantID, WorkflowAdmin: true}, task.ID, "d_user", "管理员改派")
	require.NoError(t, err)
	forced := env.taskByID(task.ID)
	require.Equal(t, "d_user", *forced.Assignee)
	require.Empty(t, *forced.Owner, "管理员改派后新受理人是最终办理人")
	env.approveAs(task.ID, "d_user", "改派后直接办结")
	env.waitForInstanceStatus(instID, "completed")
}
