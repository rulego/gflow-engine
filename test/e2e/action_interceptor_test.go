package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// e2eInterceptors 挂在共享单例引擎上的可替换拦截器：用例按需 set，进入用例时 reset。
type e2eInterceptorChain struct {
	mu   sync.Mutex
	next service.ActionInterceptor
}

func (c *e2eInterceptorChain) Intercept(ctx context.Context, in *service.ActionInput) error {
	c.mu.Lock()
	next := c.next
	c.mu.Unlock()
	if next == nil {
		return nil
	}
	return next.Intercept(ctx, in)
}

func (c *e2eInterceptorChain) set(i service.ActionInterceptor) {
	c.mu.Lock()
	c.next = i
	c.mu.Unlock()
}

func (c *e2eInterceptorChain) reset() { c.set(nil) }

var e2eInterceptors = &e2eInterceptorChain{}

// useInterceptor 装入本次用例的拦截器，用例结束时复位。
func useInterceptor(t *testing.T, i service.ActionInterceptor) {
	t.Helper()
	e2eInterceptors.reset()
	t.Cleanup(e2eInterceptors.reset)
	e2eInterceptors.set(i)
}

// waitSoleActiveTask 等待 assignee 名下恰好出现一张待办并返回。
func waitSoleActiveTask(t *testing.T, env *e2eTestEnv, instID, assignee string) *model.WfTask {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(instID, assignee)) == 1
	}, 2*time.Second, 20*time.Millisecond, "%s 应有任务", assignee)
	return env.activeTasksFor(instID, assignee)[0]
}

func TestActionInterceptor_ApproveVeto(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_veto", "Interceptor Veto", "single", []string{"a_user"}, nil)
	instID := env.startInstance("itc_veto", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	var got []service.TaskAction
	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
		got = append(got, in.Action)
		return fmt.Errorf("risk control rejected: %w", service.ErrActionBlocked)
	}))

	ctx := env.userCtxAs("a_user")
	err := env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil)

	require.Error(t, err)
	assert.True(t, errors.Is(err, service.ErrActionBlocked), "%v", err)
	assert.True(t, service.IsUserError(err))
	assert.Equal(t, []service.TaskAction{service.TaskActionApprove}, got)
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "否决后任务保持待审")
}

func TestActionInterceptor_PlainErrorIsFailure(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_failure", "Interceptor Failure", "single", []string{"a_user"}, nil)
	instID := env.startInstance("itc_failure", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, _ *service.ActionInput) error {
		return errors.New("risk service down")
	}))

	ctx := env.userCtxAs("a_user")
	err := env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil)

	require.Error(t, err)
	assert.True(t, errors.Is(err, service.ErrInterceptorFailed), "%v", err)
	assert.False(t, service.IsUserError(err), "不带业务哨兵的错误是执行故障，不是用户错误")
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "故障后任务保持待审")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "故障后流程未推进")
}

func TestActionInterceptor_ApproveRewrite(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_rewrite", "Interceptor Rewrite", "single", []string{"a_user"}, nil)
	instID := env.startInstance("itc_rewrite", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
		if in.Variables == nil {
			in.Variables = map[string]interface{}{}
		}
		in.Variables["injected"] = "by-interceptor"
		in.Comment = "[已复核] " + in.Comment
		return nil
	}))

	ctx := env.userCtxAs("a_user")
	require.NoError(t, env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil))

	tasks := env.allTasksFor(instID)
	require.Len(t, tasks, 1)
	require.NotNil(t, tasks[0].Comment)
	assert.Equal(t, "[已复核] 同意", *tasks[0].Comment)
	assert.Equal(t, "by-interceptor", taskVariables(t, tasks[0])["injected"])
}

func TestActionInterceptor_SystemAutoApproveNotIntercepted(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_auto", "Interceptor Auto", "single", []string{"starter"},
		map[string]interface{}{"selfApproval": "autoApprove"})

	var got []service.TaskAction
	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
		got = append(got, in.Action)
		return errors.New("must not be consulted")
	}))

	instID := env.startInstance("itc_auto", "starter")
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "发起人自动通过后实例应完成")
	assert.Empty(t, got, "发起人自动通过走系统内部调用，不经过拦截器")
}

func TestActionInterceptor_OtherActionsVetoed(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_others", "Interceptor Others", "single", []string{"a_user"}, nil)
	instID := env.startInstance("itc_others", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	aUser := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	starter := service.Actor{UserID: "starter", TenantID: e2eTenantID}
	admin := service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}
	ts := env.engine.GetTaskService()
	cases := []struct {
		action service.TaskAction
		call   func() error
	}{
		{service.TaskActionTransfer, func() error { return ts.Transfer(env.userCtx("a_user"), aUser, task.ID, "b_user", "转办") }},
		{service.TaskActionDelegate, func() error { return ts.Delegate(env.userCtx("a_user"), aUser, task.ID, "b_user", "委派") }},
		{service.TaskActionReassign, func() error {
			_, err := ts.Reassign(env.userCtx("admin"), admin, task.ID, "b_user", "改派")
			return err
		}},
		{service.TaskActionClaim, func() error { return ts.Claim(env.userCtx("a_user"), aUser, task.ID) }},
		{service.TaskActionUnclaim, func() error { return ts.Unclaim(env.userCtx("a_user"), aUser, task.ID) }},
		{service.TaskActionAddSign, func() error { return ts.AddSign(env.userCtx("a_user"), aUser, task.ID, []string{"b_user"}, "加签") }},
		{service.TaskActionReduceSign, func() error {
			return ts.ReduceSign(env.userCtx("a_user"), aUser, task.ID, []string{"b_user"}, "减签")
		}},
		{service.TaskActionReturn, func() error { return ts.Return(env.userCtx("a_user"), aUser, task.ID, "approval_node", "退回", nil) }},
		{service.TaskActionWithdraw, func() error { return ts.Withdraw(env.userCtx("starter"), starter, task.ID, "撤回") }},
	}
	for _, tc := range cases {
		t.Run(string(tc.action), func(t *testing.T) {
			var got service.TaskAction
			useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
				got = in.Action
				return fmt.Errorf("blocked: %w", service.ErrActionBlocked)
			}))

			err := tc.call()

			require.Error(t, err)
			assert.True(t, errors.Is(err, service.ErrActionBlocked), "%v", err)
			assert.Equal(t, tc.action, got)
			assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "否决后任务保持原状")
		})
	}
}

func TestActionInterceptor_ResolveVetoed(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("itc_resolve", "Interceptor Resolve", "single", []string{"a_user"}, nil)
	instID := env.startInstance("itc_resolve", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	aUser := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	bUser := service.Actor{UserID: "b_user", TenantID: e2eTenantID}
	require.NoError(t, env.engine.GetTaskService().Delegate(env.userCtx("a_user"), aUser, task.ID, "b_user", "委派"))
	delegated := waitSoleActiveTask(t, env, instID, "b_user")

	var got service.TaskAction
	useInterceptor(t, service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
		got = in.Action
		return fmt.Errorf("blocked: %w", service.ErrActionBlocked)
	}))

	err := env.engine.GetTaskService().Resolve(env.userCtx("b_user"), bUser, delegated.ID)

	require.Error(t, err)
	assert.True(t, errors.Is(err, service.ErrActionBlocked), "%v", err)
	assert.Equal(t, service.TaskActionResolve, got)
	assert.Len(t, env.activeTasksFor(instID, "b_user"), 1, "否决后任务仍在被委派人名下")
}
