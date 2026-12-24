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

	var reminded *service.TaskEvent
	for _, evt := range e2eEvents.waitFor(t, service.TaskEventOverdue, 3*time.Second) {
		if evt.Type == service.TaskEventOverdue && evt.TaskID == task.ID {
			e := evt
			reminded = &e
		}
	}
	require.NotNil(t, reminded, "应派发 overdue 事件")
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
