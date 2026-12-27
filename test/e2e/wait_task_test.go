package e2e

// 等待节点（waitTask）端到端测试：等待 → Signal 唤醒 → 续跑完成、超时动作
// （到期放行/到期终止/到期提醒发起人）、等待中重启恢复后仍可唤醒、并行分支里
// 一条等待另一条照常推进、重复唤醒/错误信号名/跨租户唤醒的错误路径。

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// deployWaitProcess 部署 waitTask → end 流程，等待节点配置由 extra 追加。
func (e *e2eTestEnv) deployWaitProcess(processKey, name, signal string, extra map[string]interface{}) {
	e.t.Helper()
	cfg := map[string]interface{}{"signal": signal}
	for k, v := range extra {
		cfg[k] = v
	}
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": name, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "wait_node", "type": "waitTask", "name": name, "configuration": cfg},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "wait_node", "toId": "end", "type": "Success"},
			},
		},
	}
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
	require.NoError(e.t, err, "deploy wait process")
}

// deployForkWaitProcess 部署 fork → [wait_a(waitTask), task_b(userTask)] → join → end。
func (e *e2eTestEnv) deployForkWaitProcess(processKey, assigneeB string) {
	e.t.Helper()
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": processKey, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "fork1", "type": "fork", "name": "Fork"},
				{"id": "wait_a", "type": "waitTask", "name": "Branch Wait",
					"configuration": map[string]interface{}{"signal": "branch_ready"}},
				{
					"id": "task_b", "type": "userTask", "name": "Branch B",
					"configuration": map[string]interface{}{
						"approver":    map[string]interface{}{"type": "user", "userIds": []string{assigneeB}},
						"approveMode": "single",
					},
				},
				{"id": "join1", "type": "join", "name": "Join", "configuration": map[string]interface{}{"timeout": 5}},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "fork1", "toId": "wait_a", "type": "Success"},
				{"fromId": "fork1", "toId": "task_b", "type": "Success"},
				{"fromId": "wait_a", "toId": "join1", "type": "Success"},
				{"fromId": "task_b", "toId": "join1", "type": "Success"},
				{"fromId": "task_b", "toId": "join1", "type": "Failure"},
				{"fromId": "join1", "toId": "end", "type": "Success"},
			},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal fork/wait def")
	ctx := e.userCtx("admin")
	_, err = e.engine.GetProcessService().Deploy(ctx, service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
		ProcessKey:     processKey,
		Name:           processKey,
		DefinitionJSON: string(raw),
		Status:         string(enums.ProcessStatusActive),
		TenantID:       e2eTenantID,
		CreatedBy:      "admin",
	}, true)
	require.NoError(e.t, err, "deploy fork/wait process")
}

// waitingTaskOf 等到实例上出现等待节点任务行并返回（启动驱动是异步的）。
func (e *e2eTestEnv) waitingTaskOf(instanceID string) *model.WfTask {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		var n int64
		require.NoError(e.t, e.db.Raw(
			"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_type = ?",
			instanceID, "waitTask",
		).Scan(&n).Error)
		return n == 1
	}, 3*time.Second, 20*time.Millisecond, "实例应有且仅有一条等待任务行")
	var rows []*model.WfTask
	require.NoError(e.t, e.db.Raw(
		"SELECT * FROM wf_task WHERE process_instance_id = ? AND task_type = ? ORDER BY created_at LIMIT 1",
		instanceID, "waitTask",
	).Scan(&rows).Error)
	return rows[0]
}

// signalAs 以指定身份唤醒实例。ctx 与 actor 同源（引擎从 ctx 读身份做租户与属主校验）。
func (e *e2eTestEnv) signalAs(userID string, admin bool, tenantID, instanceID, signal string, vars map[string]interface{}) error {
	actor := service.Actor{UserID: userID, TenantID: tenantID, WorkflowAdmin: admin}
	ctx := service.SetUserToCtx(context.Background(), &actor)
	return e.engine.GetRuntimeService().Signal(ctx, actor, instanceID, signal, vars)
}

// instanceVarsOf 读实例变量（活表优先，归档后回退历史表）。
func (e *e2eTestEnv) instanceVarsOf(instanceID string) map[string]interface{} {
	e.t.Helper()
	var raw string
	require.NoError(e.t, e.db.Raw(
		"SELECT COALESCE((SELECT variables FROM wf_instance WHERE id = ?), (SELECT variables FROM wf_hi_instance WHERE id = ?), '{}')",
		instanceID, instanceID,
	).Scan(&raw).Error)
	var vars map[string]interface{}
	require.NoError(e.t, json.Unmarshal([]byte(raw), &vars))
	return vars
}

// ---------------------------------------------------------------------------
// 等待 → 唤醒 → 续跑完成
// ---------------------------------------------------------------------------

func TestE2E_WaitTask_SignalResumesFlow(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_signal", "等待唤醒", "go_live", nil)
	instID := env.startInstance("wt_signal", "starter")

	row := env.waitingTaskOf(instID)
	assert.Equal(t, string(enums.TaskStatusActive), row.Status)
	assert.Nil(t, row.Assignee, "等待行无办理人")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	// 唤醒变量并入实例变量；引擎保留键剥除
	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "go_live",
		map[string]interface{}{"order_id": "SO-1", "_recallCount": 5}))

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "唤醒后流程应续跑完成")

	vars := env.instanceVarsOf(instID)
	assert.Equal(t, "SO-1", vars["order_id"])
	assert.NotContains(t, vars, "_recallCount", "引擎保留键不随唤醒变量写入")

	// 等待行已完成（活表或归档表），行上的 end_reason 标记唤醒来源
	var endReason string
	for _, task := range env.allTasksFor(instID) {
		if task.TaskType == "waitTask" {
			require.NotNil(t, task.EndReason)
			endReason = *task.EndReason
		}
	}
	assert.Equal(t, "signalled", endReason)
}

// ---------------------------------------------------------------------------
// 超时动作：到期放行 / 到期终止 / 到期提醒发起人
// ---------------------------------------------------------------------------

func TestE2E_WaitTask_TimeoutAutoApprove(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_to_approve", "等待超时放行", "go_live",
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "autoApprove"}})
	instID := env.startInstance("wt_to_approve", "starter")
	expireTask(t, env, env.waitingTaskOf(instID).ID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "到期放行后续跑完成")
}

func TestE2E_WaitTask_TimeoutAutoReject(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_to_reject", "等待超时终止", "go_live",
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "autoReject"}})
	instID := env.startInstance("wt_to_reject", "starter")
	expireTask(t, env, env.waitingTaskOf(instID).ID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated)
	}, 3*time.Second, 20*time.Millisecond, "到期终止后实例应 terminated")
}

func TestE2E_WaitTask_TimeoutRemindToStarter(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_to_remind", "等待超时提醒", "go_live",
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "remind"}})
	instID := env.startInstance("wt_to_remind", "starter")
	row := env.waitingTaskOf(instID)
	expireTask(t, env, row.ID)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Reminded: 1}, stats)
	assert.Equal(t, string(enums.TaskStatusActive), env.waitingTaskOf(instID).Status, "提醒不改变等待状态")

	var reminded *service.TaskEvent
	for _, evt := range e2eEvents.waitFor(t, service.TaskEventOverdue, 3*time.Second) {
		if evt.Type == service.TaskEventOverdue && evt.TaskID == row.ID {
			e := evt
			reminded = &e
		}
	}
	require.NotNil(t, reminded, "应派发 overdue 事件")
	assert.Equal(t, []string{"starter"}, reminded.ToUsers, "等待行无办理人，提醒发发起人")
}

// ---------------------------------------------------------------------------
// 等待中重启恢复：恢复不建重复行，恢复后仍可唤醒
// ---------------------------------------------------------------------------

func TestE2E_WaitTask_RestoreThenSignal(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_restore", "等待重启恢复", "go_live", nil)
	instID := env.startInstance("wt_restore", "starter")
	env.waitingTaskOf(instID)

	env.restoreInstance(instID)

	// 恢复重入后仍是同一条等待行，不产生重复行
	require.Eventually(t, func() bool {
		var n int64
		require.NoError(t, env.db.Raw(
			"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_type = ?",
			instID, "waitTask",
		).Scan(&n).Error)
		return n == 1
	}, 2*time.Second, 20*time.Millisecond, "恢复后等待行应只有一条")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "go_live", nil))
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "恢复后仍可唤醒续跑")
}

// ---------------------------------------------------------------------------
// 并行分支：一条分支等待，另一条照常推进；两边了结后 join 放行
// ---------------------------------------------------------------------------

func TestE2E_WaitTask_ForkBranch_WaitDoesNotBlockSibling(t *testing.T) {
	env := newE2EEnv(t)
	env.deployForkWaitProcess("wt_fork", "b_user")
	instID := env.startInstance("wt_fork", "starter")

	// 两条分支各自的行都到位
	require.Eventually(t, func() bool {
		return env.activeTaskCountByDefKey(instID, "wait_a") == 1 &&
			env.activeTaskCountByDefKey(instID, "task_b") == 1
	}, 3*time.Second, 20*time.Millisecond, "等待行与兄弟分支审批行应同时就绪")

	// 兄弟分支照常审批推进，不受等待分支阻塞
	env.approveAs(env.firstActiveTaskIDByDefKey(instID, "task_b"), "b_user", "b ok")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "等待分支未唤醒前实例仍在途")
	assert.Equal(t, 1, env.activeTaskCountByDefKey(instID, "wait_a"), "等待分支保持等待")

	// 唤醒等待分支，join 收齐两边，实例完成
	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "branch_ready", nil))
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 5*time.Second, 20*time.Millisecond, "两边了结后合流完成")
}

// ---------------------------------------------------------------------------
// 错误路径：重复唤醒 / 错误信号名 / 跨租户与越权 / 挂起实例
// ---------------------------------------------------------------------------

func TestE2E_WaitTask_SignalErrors(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_err", "等待错误路径", "go_live", nil)
	instID := env.startInstance("wt_err", "starter")
	env.waitingTaskOf(instID)

	// 错误的信号名：找不到匹配的等待任务
	err := env.signalAs("starter", false, e2eTenantID, instID, "wrong_signal", nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrNotFound)
	assert.True(t, service.IsUserError(err))

	// 同租户非发起人：拒绝
	err = env.signalAs("other_user", false, e2eTenantID, instID, "go_live", nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrPermissionDenied)

	// 跨租户（即使 userId 与发起人相同）：拒绝
	err = env.signalAs("starter", false, "tenant-other", instID, "go_live", nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrPermissionDenied)

	// 工作流管理员：放行
	require.NoError(t, env.signalAs("admin", true, e2eTenantID, instID, "go_live", nil))
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond)

	// 重复唤醒：等待行已完成，返回冲突；实例已归档时报实例不存在，两者都是预期业务错误
	err = env.signalAs("starter", false, e2eTenantID, instID, "go_live", nil)
	if err == nil {
		t.Fatal("重复唤醒应报错")
	}
	assert.True(t, errors.Is(err, service.ErrConflict) || errors.Is(err, service.ErrInstanceNotFound), "%v", err)
}

func TestE2E_WaitTask_SignalConflictBeforeComplete(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_dup", "等待重复唤醒", "go_live", nil)
	instID := env.startInstance("wt_dup", "starter")
	env.waitingTaskOf(instID)

	// 首次唤醒成功后立刻重复唤醒：等待行已完成而实例可能尚未归档，返回冲突；
	// 续流已归档实例则返回实例不存在，两者都是业务错误。
	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "go_live", nil))
	err := env.signalAs("starter", false, e2eTenantID, instID, "go_live", nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, service.ErrConflict) || errors.Is(err, service.ErrInstanceNotFound),
		"重复唤醒应返回冲突或实例已归档: %v", err)
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond)
}

func TestE2E_WaitTask_DeployValidation(t *testing.T) {
	env := newE2EEnv(t)

	// signal 为空：部署期拦截
	err := env.deployRawExpectError("wt_cfg_empty", "空信号拦截", map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "wt_cfg_empty", "name": "空信号拦截", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "wait_node", "type": "waitTask", "name": "等待", "configuration": map[string]interface{}{}},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "wait_node", "toId": "end", "type": "Success"},
			},
		},
	})
	require.Error(t, err, "waitTask without signal must fail deployment")
	assert.Contains(t, err.Error(), "signal is empty")

	// 非法超时动作：部署期拦截
	err = env.deployRawExpectError("wt_cfg_action", "非法超时动作拦截", map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "wt_cfg_action", "name": "非法超时动作拦截", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "wait_node", "type": "waitTask", "name": "等待", "configuration": map[string]interface{}{
					"signal":  "s",
					"timeout": map[string]interface{}{"dueInMinutes": 5, "action": "bogus"},
				}},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "wait_node", "toId": "end", "type": "Success"},
			},
		},
	})
	require.Error(t, err, "waitTask with unknown timeout.action must fail deployment")
	assert.Contains(t, err.Error(), "timeout.action")
}
