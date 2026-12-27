package e2e

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// expireTask 把任务到期时间改到一小时前（dueInMinutes 最小粒度是分钟，等不起）。
func expireTask(t *testing.T, env *e2eTestEnv, taskID string) {
	t.Helper()
	require.NoError(t, env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", time.Now().Add(-time.Hour), taskID).Error)
}

func deployTimeoutProcess(env *e2eTestEnv, key, action string) string {
	env.deploySimpleProcess(key, "Overdue "+action, "single", []string{"a_user"},
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": action}})
	return env.startInstance(key, "starter")
}

// approvalTaskOf 取实例上审批节点那行任务；end 节点也会落一行，行数随归档时序变化。
func approvalTaskOf(t *testing.T, env *e2eTestEnv, instID string) *model.WfTask {
	t.Helper()
	for _, task := range env.allTasksFor(instID) {
		if task.TaskDefKey == "approval_node" {
			return task
		}
	}
	t.Fatalf("instance %s has no approval_node task row", instID)
	return nil
}

func TestRunOverdueActions_AutoApprove(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_auto_approve", "autoApprove")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	expireTask(t, env, task.ID)

	var intercepted []service.TaskAction
	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
		intercepted = append(intercepted, in.Action)
		return errors.New("must not be consulted")
	}))

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)
	assert.Empty(t, intercepted, "系统身份的超时办理不经过拦截器")
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "超时自动通过后实例应完成")

	taskRow := approvalTaskOf(t, env, instID)
	require.NotNil(t, taskRow.Comment)
	assert.Equal(t, service.OverdueAutoApproveComment, *taskRow.Comment)

	stats, err = env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{}, stats, "任务已办结，第二轮无事可做")
}

func TestRunOverdueActions_AutoReject(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_auto_reject", "autoReject")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	expireTask(t, env, task.ID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated)
	}, 3*time.Second, 20*time.Millisecond, "缺省驳回策略是终止实例")

	taskRow := approvalTaskOf(t, env, instID)
	require.NotNil(t, taskRow.Comment)
	assert.Equal(t, service.OverdueAutoRejectComment, *taskRow.Comment)
}

// 单签节点加了签且父任务/子任务同轮到期：子任务先自动通过，父任务同一轮紧接着
// 自动通过并推进流程，不因父子处理顺序失败后拖到下一轮巡检。
func TestRunOverdueActions_AddSignParentChildHandledInOneSweep(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_addsign_auto", "autoApprove")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	aActor := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	require.NoError(t, env.engine.GetTaskService().AddSign(env.userCtx("a_user"), aActor, task.ID, []string{"b_user"}, "加签"))

	require.NoError(t, env.db.Exec("UPDATE wf_task SET due_date = ? WHERE process_instance_id = ?",
		time.Now().Add(-time.Hour), instID).Error)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Zero(t, stats.Failed, "子任务先办结后父任务同轮自动通过，不应记失败")
	assert.GreaterOrEqual(t, stats.AutoHandled, 2, "加签子任务与父任务各计一次自动办理")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))

	stats, err = env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{}, stats, "同轮内已完成，下一轮无事可做")
}

func TestRunOverdueActions_RemindEmitsEvent(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_remind", "remind")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	expireTask(t, env, task.ID)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Reminded: 1}, stats)
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "提醒不改变任务状态")

	reminded := lastEventOf(t, service.TaskEventOverdue)
	require.NotNil(t, reminded, "应派发 overdue 事件")
	assert.Equal(t, task.ID, reminded.TaskID)
	assert.Equal(t, []string{"a_user"}, reminded.ToUsers)
	require.NotNil(t, reminded.DueTime)
	assert.True(t, reminded.DueTime.Before(time.Now()))
}

func TestRunOverdueActions_FailureCountedNotFatal(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_blocked", "autoApprove")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	aUser := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	// 有未决加签子任务时主任务不能完成，自动通过必然失败
	require.NoError(t, env.engine.GetTaskService().AddSign(env.userCtx("a_user"), aUser, task.ID, []string{"b_user"}, "请会签"))
	expireTask(t, env, task.ID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Failed: 1}, stats)
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "办理失败的任务保持待审")
}

func TestRunOverdueActions_CustomAction(t *testing.T) {
	handled := make(chan string, 1)
	// 注册表进程级且不能注销，动作名带时间戳，重复跑时各自注册
	action := fmt.Sprintf("e2eEscalate%d", time.Now().UnixNano())
	require.NoError(t, service.RegisterTimeoutActionHandler(action,
		service.TimeoutActionHandlerFunc(func(_ context.Context, task *model.WfTask) error {
			handled <- task.ID
			return nil
		})))

	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_custom", action) // 部署成功即证明校验接受了已注册的动作名
	task := waitSoleActiveTask(t, env, instID, "a_user")
	expireTask(t, env, task.ID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Custom: 1}, stats)
	select {
	case id := <-handled:
		assert.Equal(t, task.ID, id)
	case <-time.After(time.Second):
		t.Fatal("自定义超时动作未被调用")
	}
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "自定义动作自行决定如何处置任务")
}

// 会签节点到期自动通过：父聚合行带子任务时会被加签守卫拒绝（计一次失败），子任务
// 逐个自动通过，全部通过后按会签规则完成节点，实例随流程通过。
func TestRunOverdueActions_CountersignAutoApprove(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("od_cnt_approve", "会签超时自动通过", "all", []string{"a_user", "b_user"},
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "autoApprove"}})
	instID := env.startInstance("od_cnt_approve", "starter")
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "")) >= 3
	}, 3*time.Second, 20*time.Millisecond, "会签节点应有父聚合行与两张子任务")
	require.NoError(t, env.db.Exec("UPDATE wf_task SET due_date = ? WHERE process_instance_id = ?", time.Now().Add(-time.Hour), instID).Error)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Zero(t, stats.Reminded)
	assert.GreaterOrEqual(t, stats.AutoHandled, 2, "每张会签子任务各算一次自动办理")
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "会签子任务全部自动通过后实例应完成")

	for _, task := range env.allTasksFor(instID) {
		if task.TaskDefKey != "approval_node" {
			continue
		}
		assert.Equal(t, string(enums.TaskStatusCompleted), task.Status)
		require.NotNil(t, task.EndReason)
		assert.Equal(t, string(enums.ApprovalResultApproved), *task.EndReason)
	}

	stats, err = env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{}, stats, "节点已办结，第二轮无事可做")
}

// 会签节点到期自动拒绝：任一子任务拒绝即早否决完成节点、终止其余子任务，实例终止。
func TestRunOverdueActions_CountersignAutoReject(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("od_cnt_reject", "会签超时自动拒绝", "all", []string{"a_user", "b_user"},
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "autoReject"}})
	instID := env.startInstance("od_cnt_reject", "starter")
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, "")) >= 3
	}, 3*time.Second, 20*time.Millisecond, "会签节点应有父聚合行与两张子任务")
	require.NoError(t, env.db.Exec("UPDATE wf_task SET due_date = ? WHERE process_instance_id = ?", time.Now().Add(-time.Hour), instID).Error)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, stats.AutoHandled, 1)
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated)
	}, 3*time.Second, 20*time.Millisecond, "会签拒绝后实例应终止")

	rejected, terminated := 0, 0
	for _, task := range env.allTasksFor(instID) {
		if task.TaskDefKey != "approval_node" {
			continue
		}
		if task.ParentID == nil || *task.ParentID == "" {
			assert.Equal(t, string(enums.TaskStatusCompleted), task.Status, "父聚合行随节点完成")
			require.NotNil(t, task.EndReason)
			assert.Equal(t, string(enums.ApprovalResultRejected), *task.EndReason)
			continue
		}
		switch task.Status {
		case string(enums.TaskStatusCompleted):
			require.NotNil(t, task.EndReason)
			assert.Equal(t, string(enums.ApprovalResultRejected), *task.EndReason)
			rejected++
		case string(enums.TaskStatusTerminated):
			terminated++
		default:
			t.Errorf("会签结束后不应留有未决子任务：%s status=%s", task.ID, task.Status)
		}
	}
	assert.GreaterOrEqual(t, rejected, 1, "至少一张子任务被自动拒绝")
	assert.Equal(t, 2, rejected+terminated, "未拒的子任务应随阈值达成终止")

	stats, err = env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{}, stats, "实例已终止，第二轮无事可做")
}

// 单子被自动拒绝后实例归档、在办表删行。审批人拿着过期页面再点同意或转办，
// 得到的应是「任务已办结」，不是「数据不存在」。
func TestRunOverdueActions_AutoRejectThenLateActions(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_reject_late", "autoReject")
	taskID := waitSoleActiveTask(t, env, instID, "a_user").ID
	expireTask(t, env, taskID)

	_, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var rows int64
		env.db.Model(&model.WfTask{}).Where("id = ?", taskID).Count(&rows)
		return env.instanceStatus(instID) == string(enums.InstanceStatusTerminated) && rows == 0
	}, 3*time.Second, 20*time.Millisecond, "实例终止后任务归档，在办表删行")

	ctx := context.Background()
	actor := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	taskSvc := env.engine.GetTaskService()
	err = taskSvc.Approve(ctx, actor, taskID, "同意", nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrTaskAlreadyCompleted, "过期页面点同意应报任务已办结")
	err = taskSvc.Transfer(ctx, actor, taskID, "b_user", "过期后转办")
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrTaskAlreadyCompleted, "过期页面转办同样报任务已办结")
	other := service.Actor{UserID: "a_user", TenantID: "other-tenant"}
	err = taskSvc.Approve(ctx, other, taskID, "同意", nil)
	assert.ErrorIs(t, err, service.ErrNotFound, "别的租户查不到这张任务的存在")
	err = taskSvc.Approve(ctx, actor, "no-such-task", "同意", nil)
	assert.ErrorIs(t, err, service.ErrNotFound, "不存在的任务仍报不存在")
}

// 待签收的候选池任务逾期：提醒发给全部候选人，事件标明还没人签收
func TestRunOverdueActions_RemindsCandidatesOfUnassignedTask(t *testing.T) {
	env := newE2EEnv(t)
	seedClaimIdentity(t, env)
	env.deployCandidateProcess("od_pool_remind", "候选池逾期提醒", "dept", []string{"dept-tech"},
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "remind"}})
	instID := env.startInstance("od_pool_remind", "starter")
	require.Eventually(t, func() bool {
		for _, task := range env.allTasksFor(instID) {
			if task.TaskDefKey == "approval_node" {
				return true
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond, "候选池任务落库")
	expireTask(t, env, approvalTaskOf(t, env, instID).ID)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Reminded: 1}, stats)
	reminded := lastEventOf(t, service.TaskEventOverdue)
	require.NotNil(t, reminded, "应派发 overdue 事件")
	assert.ElementsMatch(t, []string{"alice", "bob", "dave"}, reminded.ToUsers)
	assert.True(t, reminded.AwaitingClaim)
	pool := approvalTaskOf(t, env, instID)
	assert.Equal(t, string(enums.TaskStatusPending), pool.Status, "提醒不改变任务，候选池任务仍待签收")
	assert.Empty(t, pool.Assignee, "提醒不指派办理人")
	assert.Nil(t, pool.ClaimedAt)
}

// lastEventOf 等待指定类型的事件出现，取记录到的最后一条；没有返回 nil。
func lastEventOf(t *testing.T, typ service.TaskEventType) *service.TaskEvent {
	t.Helper()
	var last *service.TaskEvent
	for _, evt := range e2eEvents.waitFor(t, typ, 3*time.Second) {
		if evt.Type == typ {
			e := evt
			last = &e
		}
	}
	return last
}

// 动作在部署后失去处理器（如宿主升级后不再注册）：按提醒处理，不计失败
func TestRunOverdueActions_HandlerGoneReminds(t *testing.T) {
	action := fmt.Sprintf("e2eGone%d", time.Now().UnixNano())
	require.NoError(t, service.RegisterTimeoutActionHandler(action,
		service.TimeoutActionHandlerFunc(func(_ context.Context, _ *model.WfTask) error { return nil })))

	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_gone", action)
	task := waitSoleActiveTask(t, env, instID, "a_user")
	expireTask(t, env, task.ID)
	// 定义里的动作改成没有处理器的名字，等价于处理器被移除
	require.NoError(t, env.db.Exec("UPDATE wf_process SET definition_json = REPLACE(definition_json, ?, 'odMissingAction') WHERE process_key = ?", action, "od_gone").Error)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)

	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{Reminded: 1}, stats, "没有处理器的动作按提醒处理")
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1)
	reminded := lastEventOf(t, service.TaskEventOverdue)
	require.NotNil(t, reminded, "按提醒处理时应派发 overdue 事件")
	assert.Equal(t, []string{"a_user"}, reminded.ToUsers)
}

// 驳回事件带上审批意见，发起人通知据此写明是超时自动拒绝
func TestRunOverdueActions_AutoRejectEventCarriesComment(t *testing.T) {
	env := newE2EEnv(t)
	instID := deployTimeoutProcess(env, "od_reject_comment", "autoReject")
	expireTask(t, env, waitSoleActiveTask(t, env, instID, "a_user").ID)
	e2eEvents.reset()

	_, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)

	rejected := lastEventOf(t, service.TaskEventRejected)
	require.NotNil(t, rejected, "应派发 rejected 事件")
	assert.Equal(t, service.OverdueAutoRejectComment, rejected.Comment)
	assert.Equal(t, []string{"starter"}, rejected.ToUsers)
}

// 超时自动办理直接作用于协办中的任务：节点超时计时不被协办暂停，到点按策略定局，
// 系统意见注明协办人未办理，原审批人不再终审。
func TestRunOverdueActions_AutoHandleDelegatedTask(t *testing.T) {
	for _, action := range []string{"autoApprove", "autoReject"} {
		t.Run(action, func(t *testing.T) {
			env := newE2EEnv(t)
			instID := deployTimeoutProcess(env, "od_delegated_"+action, action)
			task := waitSoleActiveTask(t, env, instID, "a_user")
			require.NoError(t, env.engine.GetTaskService().Delegate(
				env.userCtxAs("a_user"),
				service.Actor{UserID: "a_user", TenantID: e2eTenantID},
				task.ID, "b_user", "出差协办",
			))
			require.Eventually(t, func() bool {
				return len(env.activeTasksFor(instID, "b_user")) == 1
			}, 3*time.Second, 20*time.Millisecond, "协办后任务应落在协办人名下")
			expireTask(t, env, task.ID)

			stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
			require.NoError(t, err)
			assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)

			wantStatus, wantReason, wantComment := string(enums.InstanceStatusCompleted), string(enums.ApprovalResultApproved), service.OverdueAutoApproveComment
			if action == "autoReject" {
				wantStatus, wantReason, wantComment = string(enums.InstanceStatusTerminated), string(enums.ApprovalResultRejected), service.OverdueAutoRejectComment
			}
			wantComment = service.OverdueDelegatedPrefix + wantComment
			require.Eventually(t, func() bool {
				return env.instanceStatus(instID) == wantStatus
			}, 3*time.Second, 20*time.Millisecond, "超时动作应直接办结实例")
			taskRow := approvalTaskOf(t, env, instID)
			require.Equal(t, string(enums.TaskStatusCompleted), taskRow.Status)
			require.NotNil(t, taskRow.EndReason)
			assert.Equal(t, wantReason, *taskRow.EndReason)
			require.NotNil(t, taskRow.Comment)
			assert.Equal(t, wantComment, *taskRow.Comment)
		})
	}
}
