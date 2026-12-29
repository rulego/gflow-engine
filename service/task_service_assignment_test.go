package service

// Tests for task_service_assignment.go: Transfer authorization — only the
// current assignee may transfer, and cross-tenant transfers are rejected.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

func TestSecFix_TransferOnlyAssigneeCanTransfer(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:         "task-tr",
		TaskDefKey: "approve",
		Name:       "审批",
		TaskType:   "user_task",
		Status:     string(enums.TaskStatusActive),
		Assignee:   secFixStrPtr("userA"),
		TenantID:   "t1",
		CreatedBy:  "system",
		CreatedAt:  now,
	}))

	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	// fromUserID 不是当前 assignee → 拒绝（显式参数即操作人，必须拥有任务）
	err := taskSvc.Transfer(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-tr", "userC", "reason")
	require.Error(t, err, "非 assignee 转办必须拒绝")
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// fromUserID 是 assignee → 放行
	require.NoError(t, taskSvc.Transfer(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-tr", "userC", "reason"))
}

func TestSecFix_TransferCrossTenantRejected(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:         "task-tr2",
		TaskDefKey: "approve",
		Name:       "审批",
		TaskType:   "user_task",
		Status:     string(enums.TaskStatusActive),
		Assignee:   secFixStrPtr("userA"),
		TenantID:   "t1",
		CreatedBy:  "system",
		CreatedAt:  time.Now(),
	}))

	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	ctxOther := SetUserToCtx(ctx, &Actor{UserID: "userA", UserName: "A", TenantID: "t2"})
	err := taskSvc.Transfer(ctxOther, Actor{UserID: "userA", UserName: "A", TenantID: "t2"}, "task-tr2", "userC", "reason")
	require.Error(t, err, "跨租户转办必须拒绝")
	require.True(t, errors.Is(err, ErrNotFound), "跨租户应伪装成 not found，got %v", err)
}

func TestSecFix_SetAssigneeRequiresAdmin(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-sa", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), workflowEngine: &testEngineDouble{}}

	// 普通同租户用户非管理员 → 拒绝（改派他人任务是管理操作）
	err := taskSvc.SetAssignee(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-sa", "userC")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// 空身份 → 拒绝
	require.Error(t, taskSvc.SetAssignee(ctx, Actor{TenantID: "t1"}, "task-sa", "userC"))

	// 管理员 → 放行
	require.NoError(t, taskSvc.SetAssignee(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-sa", "userC"))
	persisted, err := taskSvc.taskDAO.Get(ctx, "task-sa")
	require.NoError(t, err)
	require.Equal(t, "userC", *persisted.Assignee)
}

func TestSecFix_SetOwnerRequiresAdmin(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-so", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), workflowEngine: &testEngineDouble{}}

	// 普通同租户用户 → 拒绝
	err := taskSvc.SetOwner(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-so", "userB")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// 管理员 → 放行
	require.NoError(t, taskSvc.SetOwner(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-so", "userB"))
}

// 协办中的任务不能转办：协办人只提交意见归还，转办会清掉 Owner 绕过原审批人终审。
func TestTransfer_DelegatedTaskRejected(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-tr-owner", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status:   string(enums.TaskStatusActive),
		Assignee: secFixStrPtr("userB"), Owner: secFixStrPtr("userA"),
		DelegateFrom: secFixStrPtr("userA"),
		TenantID:     "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	err := taskSvc.Transfer(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-tr-owner", "userC", "reason")
	require.ErrorIs(t, err, ErrValidation, "协办中不允许转办")

	persisted, err := taskSvc.taskDAO.Get(ctx, "task-tr-owner")
	require.NoError(t, err)
	require.Equal(t, "userB", *persisted.Assignee, "拒绝后办理人不变")
	require.Equal(t, "userA", *persisted.Owner, "拒绝后 Owner 不变")
}

// 协办中的任务不能再协办；归还后原审批人可再次发起协办。
func TestDelegateeCannotRedelegateAndOwnerCanAfterResolve(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-chain-dl", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	require.NoError(t, taskSvc.Delegate(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-chain-dl", "userB", "r1"))
	persisted, err := taskSvc.taskDAO.Get(ctx, "task-chain-dl")
	require.NoError(t, err)
	require.Equal(t, "userA", *persisted.Owner, "首次协办应记录原审批人为 Owner")

	err = taskSvc.Delegate(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-chain-dl", "userC", "r2")
	require.ErrorIs(t, err, ErrValidation, "协办人不能再发起协办")
	persisted, err = taskSvc.taskDAO.Get(ctx, "task-chain-dl")
	require.NoError(t, err)
	require.Equal(t, "userB", *persisted.Assignee)
	require.Equal(t, "userA", *persisted.Owner)

	require.NoError(t, taskSvc.Resolve(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-chain-dl"))
	require.NoError(t, taskSvc.Delegate(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-chain-dl", "userC", "r3"))
	persisted, err = taskSvc.taskDAO.Get(ctx, "task-chain-dl")
	require.NoError(t, err)
	require.Equal(t, "userC", *persisted.Assignee, "归还原审批人后可以再次发起协办")
	require.Equal(t, "userA", *persisted.Owner)
}

func TestSecFix_ResolveRequiresOperator(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	owner, delegatee := "owner-1", "delegatee-1"
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-rs", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: &delegatee, Owner: &owner,
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), workflowEngine: &testEngineDouble{}}

	// 无关同租户用户 → 拒绝（既非被委派人、非原办理人、也非管理员）
	err := taskSvc.Resolve(ctx, Actor{UserID: "intruder", TenantID: "t1"}, "task-rs")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// 原办理人（owner）→ 放行
	require.NoError(t, taskSvc.Resolve(ctx, Actor{UserID: owner, TenantID: "t1"}, "task-rs"))
}

// 转办幂等分支必须排在身份校验之后：非办理人把目标填成当前 assignee 不能拿到成功。
func TestTransfer_IdempotentBranchRequiresAssignee(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-tr-idem", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	err := taskSvc.Transfer(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-tr-idem", "userA", "reason")
	require.ErrorIs(t, err, ErrPermissionDenied, "非当前办理人不能借幂等分支拿到成功")
}

// 转办/直接指派后新办理人没有签收过该票：claimed_at 与协办上下文必须清空。
func TestAssignment_ClearsStaleClaimAndDelegateContext(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-tr-clear", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		ClaimedAt: &now, TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-sa-clear", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userB"),
		Owner: secFixStrPtr("userA"), DelegateFrom: secFixStrPtr("userA"),
		ClaimedAt: &now, TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	require.NoError(t, taskSvc.Transfer(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-tr-clear", "userC", "reason"))
	tr, err := taskSvc.taskDAO.Get(ctx, "task-tr-clear")
	require.NoError(t, err)
	require.Equal(t, "userC", *tr.Assignee)
	require.Nil(t, tr.ClaimedAt, "转办后新办理人不应继承签收时间")

	admin := Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}
	require.NoError(t, taskSvc.SetAssignee(ctx, admin, "task-sa-clear", "userC"))
	sa, err := taskSvc.taskDAO.Get(ctx, "task-sa-clear")
	require.NoError(t, err)
	require.Equal(t, "userC", *sa.Assignee)
	require.Nil(t, sa.Owner, "直接指派后不应残留协办 Owner")
	require.Nil(t, sa.DelegateFrom, "直接指派后不应残留协办来源")
	require.Nil(t, sa.ClaimedAt, "直接指派后不应残留签收时间")
}

// 解除分配的挂起任务应保持挂起状态，不能被顺手解冻成 pending。
func TestSetAssignee_ClearKeepsSuspendedStatus(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-sa-susp", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusSuspended), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	admin := Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}
	require.NoError(t, taskSvc.SetAssignee(ctx, admin, "task-sa-susp", ""))
	persisted, err := taskSvc.taskDAO.Get(ctx, "task-sa-susp")
	require.NoError(t, err)
	require.Equal(t, string(enums.TaskStatusSuspended), persisted.Status)
}

// 同一委托人重复协办给同一协办人应命中幂等成功，而非"协办中不能再次协办"。
func TestDelegate_RetryIsIdempotent(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-dl-idem", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{},
	}

	owner := Actor{UserID: "userA", TenantID: "t1"}
	require.NoError(t, taskSvc.Delegate(ctx, owner, "task-dl-idem", "userB", "r1"))
	require.NoError(t, taskSvc.Delegate(ctx, owner, "task-dl-idem", "userB", "r1"), "重复协办同一人应幂等成功")
}

func TestReservedTaskVariableKeys_IncludeTraceKeys(t *testing.T) {
	for _, k := range []string{"forward_by", "forward_to", "trace_operator", "trace_target"} {
		require.True(t, isReservedTaskVariableKey(k), "轨迹键 %s 应纳入保留键集", k)
	}
}

// 转办/协办事件必须携带原因：宿主审计详情从 evt.Reason 取"原因/意见"。
func TestTransferAndDelegate_EventsCarryReason(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	evtCh := make(chan TaskEvent, 4)
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{listener: func(_ context.Context, evt TaskEvent) { evtCh <- evt }},
	}
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-tr-reason", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))

	require.NoError(t, taskSvc.Transfer(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-tr-reason", "userB", "转办原因X"))
	select {
	case evt := <-evtCh:
		require.Equal(t, TaskEventForwarded, evt.Type)
		require.Equal(t, "转办原因X", evt.Reason)
		require.Equal(t, "userA", evt.PrevAssignee, "转办事件应带原办理人，宿主据此作废其未读待办卡")
	case <-time.After(2 * time.Second):
		t.Fatal("transfer event not dispatched")
	}

	require.NoError(t, taskSvc.Delegate(ctx, Actor{UserID: "userB", TenantID: "t1"}, "task-tr-reason", "userC", "协办原因Y"))
	select {
	case evt := <-evtCh:
		require.Equal(t, TaskEventDelegated, evt.Type)
		require.Equal(t, "协办原因Y", evt.Reason)
	case <-time.After(2 * time.Second):
		t.Fatal("delegate event not dispatched")
	}
}
