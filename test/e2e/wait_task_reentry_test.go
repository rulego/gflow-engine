package e2e

// 回退/驳回越过已完成 waitTask 节点后的重入语义：重执行区域清理（returnRegionNodes/
// resetRejectNodes）纳入 waitTask 后，旧 completed 行被作废，重走重新建行等新信号。

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// deployStartWaitTaskBProcess: A(userTask) → wait_node(waitTask) → B(userTask) → end
func (e *e2eTestEnv) deployStartWaitTaskBProcess(processKey, name, bRejectStrategy string) {
	e.t.Helper()
	bCfg := map[string]interface{}{
		"approver":    map[string]interface{}{"type": "user", "userIds": []string{"b_user"}},
		"approveMode": "single",
	}
	if bRejectStrategy != "" {
		bCfg["reject"] = map[string]interface{}{"strategy": bRejectStrategy}
	}
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": name, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "task_a", "type": "userTask", "name": "A", "configuration": map[string]interface{}{
					"approver":    map[string]interface{}{"type": "user", "userIds": []string{"a_user"}},
					"approveMode": "single",
				}},
				{"id": "wait_node", "type": "waitTask", "name": "W", "configuration": map[string]interface{}{
					"signal": "go_live",
				}},
				{"id": "task_b", "type": "userTask", "name": "B", "configuration": bCfg},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "task_a", "toId": "wait_node", "type": "Success"},
				{"fromId": "wait_node", "toId": "task_b", "type": "Success"},
				{"fromId": "task_a", "toId": "end", "type": "Failure"},
				{"fromId": "task_b", "toId": "end", "type": "Success"},
				{"fromId": "task_b", "toId": "end", "type": "Failure"},
			},
		},
	}
	e.deployRawProcessDef(processKey, name, def)
}

func (e *e2eTestEnv) deployRawProcessDef(processKey, name string, def map[string]interface{}) {
	e.t.Helper()
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	ctx := e.userCtx("admin")
	_, err = e.engine.GetProcessService().Deploy(ctx, service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
		ProcessKey:     processKey,
		Name:           name,
		DefinitionJSON: string(raw),
		Status:         string(enums.ProcessStatusActive),
		TenantID:       e2eTenantID,
		CreatedBy:      "admin",
	}, true)
	require.NoError(e.t, err, "deploy process")
}

// waitActiveWaitRowUntil 等待实例上出现 N 条 waitTask 行。
func waitActiveWaitRowUntil(t *testing.T, env *e2eTestEnv, instanceID string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return env.activeWaitRowCount(instanceID) == n
	}, 3*time.Second, 20*time.Millisecond, "waitTask 行数应等于 %d", n)
}

func (e *e2eTestEnv) activeWaitRowCount(instanceID string) int {
	e.t.Helper()
	var n int64
	require.NoError(e.t, e.db.Raw(
		"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_type = 'waitTask'",
		instanceID).Scan(&n).Error)
	return int(n)
}

func dumpAllTasks(t *testing.T, env *e2eTestEnv, instanceID, tag string) {
	t.Helper()
	var rows []*model.WfTask
	require.NoError(t, env.db.Raw(
		"SELECT * FROM wf_task WHERE process_instance_id = ? ORDER BY created_at", instanceID).Scan(&rows).Error)
	for _, r := range rows {
		t.Logf("[%s] task defKey=%s type=%s status=%s assignee=%v endReason=%v", tag,
			r.TaskDefKey, r.TaskType, r.Status, r.Assignee, r.EndReason)
	}
	var hi []*model.WfHiTask
	require.NoError(t, env.db.Raw(
		"SELECT * FROM wf_hi_task WHERE process_instance_id = ? ORDER BY created_at", instanceID).Scan(&hi).Error)
	for _, r := range hi {
		t.Logf("[%s] hi   defKey=%v type=%s status=%s assignee=%v endReason=%v", tag,
			r.TaskDefKey, r.TaskType, r.Status, r.Assignee, r.EndReason)
	}
	t.Logf("[%s] instance status=%s", tag, env.instanceStatus(instanceID))
}

// driveThroughWaitToTaskB 完整走一遍：A 通过 → waitTask 建行 → Signal 唤醒 → B 出现待办。
func (e *e2eTestEnv) driveThroughWaitToTaskB(instanceID string) string {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		return len(e.activeTasksFor(instanceID, "a_user")) > 0
	}, 3*time.Second, 20*time.Millisecond, "A 应出现待办")
	aTasks := e.activeTasksFor(instanceID, "a_user")
	require.Len(e.t, aTasks, 1)
	e.approveAs(aTasks[0].ID, "a_user", "a ok")

	waitActiveWaitRowUntil(e.t, e, instanceID, 1)

	actor := service.Actor{UserID: "starter", TenantID: e2eTenantID}
	ctx := service.SetUserToCtx(context.Background(), &actor)
	require.NoError(e.t, e.engine.GetRuntimeService().Signal(ctx, actor, instanceID, "go_live", nil),
		"signal should succeed")

	require.Eventually(e.t, func() bool {
		return len(e.activeTasksFor(instanceID, "b_user")) > 0
	}, 3*time.Second, 20*time.Millisecond, "B 应出现待办")
	bTasks := e.activeTasksFor(instanceID, "b_user")
	require.Len(e.t, bTasks, 1)
	return bTasks[0].ID
}

// 场景1：驳回 toPrev 越过 waitTask 节点。区域清理把上一轮已完成的等待行作废归档，
// 驳回停在 task_a；A 重审通过后 waitTask 重新建行等新信号，不跳过等待。
func TestE2E_WaitTask_RejectToPrevRewaits(t *testing.T) {
	env := newE2EEnv(t)
	env.deployStartWaitTaskBProcess("zz_wt_reject", "ZZ Reject Over Wait", "toPrev")
	instID := env.startInstance("zz_wt_reject", "starter")

	bTaskID := env.driveThroughWaitToTaskB(instID)
	env.rejectAs(bTaskID, "b_user", "b 驳回")
	time.Sleep(500 * time.Millisecond)
	dumpAllTasks(t, env, instID, "after reject")

	// 断言：驳回 toPrev 后应停在 task_a 重审（正确语义），而不是直接回到 task_b。
	bAgain := env.activeTasksFor(instID, "b_user")
	assert.Empty(t, bAgain, "toPrev 不应跳过 A 与 waitTask 直接重建 B 的待办")

	// A 重审通过：旧等待行已作废，重走重新建行等待
	aTasks2 := env.activeTasksFor(instID, "a_user")
	require.Len(t, aTasks2, 1)
	env.approveAs(aTasks2[0].ID, "a_user", "a ok again")
	waitActiveWaitRowUntil(t, env, instID, 1)
	status := env.instanceStatus(instID)
	assert.NotEqual(t, string(enums.InstanceStatusCompleted), status, "不应跳过等待直达完成")
}

// 场景2：退回（Return 到 task_a）越过 waitTask 节点。区域清理把上一轮已完成的
// 等待行作废归档；A 重审通过后 waitTask 重新建行等新信号，不跳过等待。
func TestE2E_WaitTask_ReturnOverWaitNodeRewaits(t *testing.T) {
	env := newE2EEnv(t)
	env.deployStartWaitTaskBProcess("zz_wt_return", "ZZ Return Over Wait", "")
	instID := env.startInstance("zz_wt_return", "starter")

	bTaskID := env.driveThroughWaitToTaskB(instID)

	require.NoError(t, env.engine.GetTaskService().Return(env.userCtxAs("b_user"),
		service.Actor{UserID: "b_user", TenantID: e2eTenantID}, bTaskID, "task_a", "材料不齐退回", nil),
		"return should be accepted")

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "a_user")) > 0
	}, 3*time.Second, 20*time.Millisecond, "退回后 A 应重建待办")
	aTasks2 := env.activeTasksFor(instID, "a_user")
	require.Len(t, aTasks2, 1)
	env.approveAs(aTasks2[0].ID, "a_user", "a ok again")

	// 正确行为：旧等待行已作废归档，重走重新建行（wf_task 只剩新的 active 行）
	time.Sleep(800 * time.Millisecond)
	dumpAllTasks(t, env, instID, "after re-approve A")
	waitActiveWaitRowUntil(t, env, instID, 1)
	var voided int64
	require.NoError(t, env.db.Raw(
		"SELECT COUNT(*) FROM wf_hi_task WHERE process_instance_id = ? AND task_type = 'waitTask' AND status = 'terminated'",
		instID).Scan(&voided).Error)
	assert.Equal(t, int64(1), voided, "上一轮已完成的等待行应作废归档")
	status := env.instanceStatus(instID)
	assert.NotEqual(t, string(enums.InstanceStatusCompleted), status, "不应跳过等待直达完成")
}

// 场景3：挂起 → 激活 → Signal。激活后等待行变 pending，Signal 应仍可唤醒。
func TestE2E_WaitTask_SuspendActivateThenSignal(t *testing.T) {
	env := newE2EEnv(t)
	env.deployStartWaitTaskBProcess("zz_wt_suspend", "ZZ Suspend Signal", "")
	instID := env.startInstance("zz_wt_suspend", "starter")

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "a_user")) > 0
	}, 3*time.Second, 20*time.Millisecond)
	aTasks := env.activeTasksFor(instID, "a_user")
	env.approveAs(aTasks[0].ID, "a_user", "a ok")
	waitActiveWaitRowUntil(t, env, instID, 1)

	require.NoError(t, env.engine.GetRuntimeService().SuspendProcessInstance(
		env.userCtx("starter"), service.Actor{UserID: "starter", TenantID: e2eTenantID}, instID), "suspend")
	var rowStatus string
	require.NoError(t, env.db.Raw(
		"SELECT status FROM wf_task WHERE process_instance_id = ? AND task_type = 'waitTask'",
		instID).Scan(&rowStatus).Error)
	assert.Equal(t, string(enums.TaskStatusSuspended), rowStatus, "挂起后等待行应冻结")

	require.NoError(t, env.engine.GetRuntimeService().ActivateProcessInstance(
		env.userCtx("starter"), service.Actor{UserID: "starter", TenantID: e2eTenantID}, instID), "activate")
	require.NoError(t, env.db.Raw(
		"SELECT status FROM wf_task WHERE process_instance_id = ? AND task_type = 'waitTask'",
		instID).Scan(&rowStatus).Error)
	t.Logf("激活后等待行状态: %s", rowStatus)

	actor := service.Actor{UserID: "starter", TenantID: e2eTenantID}
	ctx := service.SetUserToCtx(context.Background(), &actor)
	require.NoError(t, env.engine.GetRuntimeService().Signal(ctx, actor, instID, "go_live", nil), "signal after activate")
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "b_user")) > 0
	}, 3*time.Second, 20*time.Millisecond, "激活后 Signal 应唤醒流程到 B")
}
