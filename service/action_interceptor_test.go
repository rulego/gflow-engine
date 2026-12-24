package service

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func interceptorRecorder(calls *[]TaskAction, err error) ActionInterceptor {
	return ActionInterceptorFunc(func(_ context.Context, in *ActionInput) error {
		*calls = append(*calls, in.Action)
		return err
	})
}

func engineWithInterceptors(t *testing.T, interceptors ...ActionInterceptor) *TaskServiceImpl {
	t.Helper()
	builder := NewWorkflowEngineBuilder().SetName("interceptor-test")
	for _, i := range interceptors {
		builder = builder.AddActionInterceptor(i)
	}
	eng, err := builder.Build()
	require.NoError(t, err)
	return &TaskServiceImpl{workflowEngine: eng}
}

func TestInterceptTaskAction_RunsInOrder(t *testing.T) {
	var calls []TaskAction
	var seen map[string]interface{}
	s := engineWithInterceptors(t,
		ActionInterceptorFunc(func(_ context.Context, in *ActionInput) error {
			calls = append(calls, in.Action)
			in.Variables["injected"] = true
			return nil
		}),
		ActionInterceptorFunc(func(_ context.Context, in *ActionInput) error {
			calls = append(calls, in.Action)
			seen = in.Variables
			return nil
		}),
	)
	vars := map[string]interface{}{"amount": 100}

	ran, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove, Variables: vars})

	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, []TaskAction{TaskActionApprove, TaskActionApprove}, calls)
	assert.Equal(t, true, seen["injected"])
	_, ok := vars["injected"]
	assert.False(t, ok, "拦截器的改写不得落到调用方传入的 map 上")
}

func TestInterceptTaskAction_NilVariablesStayNil(t *testing.T) {
	s := engineWithInterceptors(t, interceptorRecorder(new([]TaskAction), nil))
	in := &ActionInput{Action: TaskActionTransfer}

	ran, err := s.interceptTaskAction(context.Background(), in)

	require.NoError(t, err)
	assert.True(t, ran)
	assert.Nil(t, in.Variables, "未改写的 nil 变量保持 nil，入口据此不改变请求")
}

func TestInterceptTaskAction_BlockedSentinelIsUserError(t *testing.T) {
	var calls []TaskAction
	s := engineWithInterceptors(t, interceptorRecorder(&calls, fmt.Errorf("risk rejected: %w", ErrActionBlocked)), interceptorRecorder(&calls, nil))

	_, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove})

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrActionBlocked), "%v", err)
	assert.True(t, IsUserError(err))
	assert.Equal(t, []TaskAction{TaskActionApprove}, calls, "否决后不再执行后续拦截器")
}

func TestInterceptTaskAction_PlainErrorIsFailure(t *testing.T) {
	var calls []TaskAction
	s := engineWithInterceptors(t, interceptorRecorder(&calls, errors.New("db down")), interceptorRecorder(&calls, nil))

	_, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove})

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrInterceptorFailed), "%v", err)
	assert.False(t, IsUserError(err))
	assert.Contains(t, err.Error(), "db down")
	assert.Equal(t, []TaskAction{TaskActionApprove}, calls, "故障后不再执行后续拦截器")
}

func TestInterceptTaskAction_PanicIsFailure(t *testing.T) {
	var calls []TaskAction
	s := engineWithInterceptors(t,
		ActionInterceptorFunc(func(context.Context, *ActionInput) error {
			panic("interceptor exploded")
		}),
		interceptorRecorder(&calls, nil))

	_, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove})

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrInterceptorFailed), "%v", err)
	assert.False(t, IsUserError(err))
	assert.Contains(t, err.Error(), "interceptor exploded")
	assert.Empty(t, calls, "panic 后不再执行后续拦截器")
}

func TestInterceptTaskAction_SentinelKept(t *testing.T) {
	s := engineWithInterceptors(t, ActionInterceptorFunc(func(context.Context, *ActionInput) error {
		return fmt.Errorf("not the assignee's department: %w", ErrPermissionDenied)
	}))

	_, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionTransfer})

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrPermissionDenied))
	assert.False(t, errors.Is(err, ErrActionBlocked))
}

func TestInterceptTaskAction_SystemInitiatedSkipped(t *testing.T) {
	var calls []TaskAction
	s := engineWithInterceptors(t, interceptorRecorder(&calls, nil))
	ctx := WithInternalCallingMode(bindActor(context.Background(), SystemActor()))

	ran, err := s.interceptTaskAction(ctx, &ActionInput{Action: TaskActionApprove})

	require.NoError(t, err)
	assert.False(t, ran)
	assert.Empty(t, calls)
}

func TestInterceptTaskAction_InternalWithRealUserStillRuns(t *testing.T) {
	var calls []TaskAction
	s := engineWithInterceptors(t, interceptorRecorder(&calls, nil))
	ctx := WithInternalCallingMode(bindActor(context.Background(), Actor{UserID: "u1", TenantID: "t1"}))

	ran, err := s.interceptTaskAction(ctx, &ActionInput{Action: TaskActionReassign})

	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, []TaskAction{TaskActionReassign}, calls)
}

func TestInterceptTaskAction_NoneRegistered(t *testing.T) {
	s := engineWithInterceptors(t, nil)

	ran, err := s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove})

	require.NoError(t, err)
	assert.False(t, ran)

	s = &TaskServiceImpl{}
	ran, err = s.interceptTaskAction(context.Background(), &ActionInput{Action: TaskActionApprove})
	require.NoError(t, err)
	assert.False(t, ran)
}

func TestTaskActionOf(t *testing.T) {
	assert.Equal(t, TaskActionApprove, taskActionOf(&ApprovalRequest{ApprovalResult: enums.ApprovalResultApproved}))
	assert.Equal(t, TaskActionReject, taskActionOf(&ApprovalRequest{ApprovalResult: enums.ApprovalResultRejected}))
	assert.Equal(t, TaskActionComplete, taskActionOf(&ApprovalRequest{}))
}
