package service

// Tests for task_service_claim.go: Claim rejects users outside the task's
// candidate pool and allows claims when the pool is empty.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// TestClaim_RejectsNonCandidate 验证：wf_task_assignee 池非空且 userID 非成员时，Claim 被拒绝。
// 候选池通过 AddCandidates 写入 role 引用，identity 展开 role→members 命中校验。
func TestClaim_RejectsNonCandidate(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-claim",
		ProcessID:   "proc-1",
		Name:        "claim_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-claim",
		ProcessInstanceID: secFixStrPtr("inst-claim"),
		TaskDefKey:        "approve-node",
		Name:              "审批",
		TaskType:          "user_task",
		Status:            string(enums.TaskStatusPending),
		ApprovalType:      string(enums.ApprovalTypeAny),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         now,
	}))

	identity := &IdentityServiceImpl{}
	identity.AddMockUser(&User{ID: "userA", TenantID: "t1"})
	identity.AddMockUser(&User{ID: "userC", TenantID: "t1"})
	identity.AddMockRoleUsers("role-1", []string{"userA", "userC"})

	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{identity: identity},
	}

	// 落库 role 候选（模拟 createClaimTask 落库后的状态）
	require.NoError(t, taskSvc.AddCandidates(ctx, Actor{UserID: "system", TenantID: "t1"}, "task-claim", "role", []string{"role-1"}))

	// userB 不是 role-1 成员 → 必须拒绝
	bCtx := SetUserToCtx(ctx, &Actor{UserID: "userB", TenantID: "t1", UserName: "B"})
	err := taskSvc.Claim(bCtx, Actor{UserID: "userB", TenantID: "t1", UserName: "B"}, "task-claim")
	require.Error(t, err, "非候选人认领应被拒绝")
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// 反向验证：候选成员 userA 可认领
	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	require.NoError(t, taskSvc.Claim(aCtx, Actor{UserID: "userA", TenantID: "t1", UserName: "A"}, "task-claim"))
	persisted, err := taskSvc.GetTask(aCtx, ActorFromCtx(aCtx), "task-claim")
	require.NoError(t, err)
	require.NotNil(t, persisted.Assignee)
	require.Equal(t, "userA", *persisted.Assignee)
	// claimed_at 是取消签收显隐/已办时间线的判定字段，签收必须落值
	require.NotNil(t, persisted.ClaimedAt, "签收应写 claimed_at")
}

// TestClaim_EmptyCandidatePool_AllowsClaim 验证业务规则：wf_task_assignee 池为空时放行
// （对应非 role 节点 / 历史数据兜底）。
func TestClaim_EmptyCandidatePool_AllowsClaim(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-empty",
		ProcessID:   "proc-1",
		Name:        "empty_pool_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userX",
		TenantID:    "t1",
		CreatedBy:   "userX",
		CreatedAt:   now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-empty-pool",
		ProcessInstanceID: secFixStrPtr("inst-empty"),
		TaskDefKey:        "role-approve",
		Name:              "角色审批",
		TaskType:          "user_task",
		Status:            string(enums.TaskStatusPending),
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         now,
	}))

	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{identity: NewIdentityService()},
	}
	claimerCtx := SetUserToCtx(ctx, &Actor{UserID: "userX", TenantID: "t1", UserName: "X"})
	require.NoError(t, taskSvc.Claim(claimerCtx, Actor{UserID: "userX", TenantID: "t1", UserName: "X"}, "task-empty-pool"), "空候选人池应放行认领")
}

// TestClaim_RejectsSystemNodeTask 验证：子流程、延时等系统节点的任务行以待认领状态落库
// 且不配候选人，不属于任何人，签收必须被拒绝且行保持原状。
func TestClaim_RejectsSystemNodeTask(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-sys",
		ProcessID:   "proc-1",
		Name:        "system_row_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userX",
		TenantID:    "t1",
		CreatedBy:   "userX",
		CreatedAt:   now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-sys-sub",
		ProcessInstanceID: secFixStrPtr("inst-sys"),
		TaskDefKey:        "sub-node",
		Name:              "子流程",
		TaskType:          "subProcess",
		Status:            string(enums.TaskStatusPending),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         now,
	}))

	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{identity: NewIdentityService()},
	}
	claimerCtx := SetUserToCtx(ctx, &Actor{UserID: "userX", TenantID: "t1", UserName: "X"})
	err := taskSvc.Claim(claimerCtx, Actor{UserID: "userX", TenantID: "t1", UserName: "X"}, "task-sys-sub")
	require.ErrorIs(t, err, ErrTaskNotClaimable, "系统节点的任务行不可签收")

	persisted, err := taskSvc.GetTask(claimerCtx, ActorFromCtx(claimerCtx), "task-sys-sub")
	require.NoError(t, err)
	require.Equal(t, string(enums.TaskStatusPending), persisted.Status)
	require.Nil(t, persisted.Assignee, "被拒绝的签收不得写入受理人")
}

// TestUnclaim_ClearsAssignee_AndReclaim 取消签收必须显式清空 assignee
// （gorm Updates(struct) 忽略 nil），否则残留旧办理人，再签收被 already assigned 拒绝。
func TestUnclaim_ClearsAssignee_AndReclaim(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-unclaim", ProcessID: "proc-1", Name: "unclaim_test",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-unclaim", ProcessInstanceID: secFixStrPtr("inst-unclaim"), TaskDefKey: "approve-node",
		Name: "审批", TaskType: "user_task", Status: string(enums.TaskStatusPending),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))

	identity := &IdentityServiceImpl{}
	identity.AddMockUser(&User{ID: "userA", TenantID: "t1"})
	identity.AddMockRoleUsers("role-1", []string{"userA"})

	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{identity: identity},
	}
	require.NoError(t, taskSvc.AddCandidates(ctx, Actor{UserID: "system", TenantID: "t1"}, "task-unclaim", "role", []string{"role-1"}))

	aActor := Actor{UserID: "userA", TenantID: "t1", UserName: "A"}
	aCtx := SetUserToCtx(ctx, &aActor)
	require.NoError(t, taskSvc.Claim(aCtx, aActor, "task-unclaim"))
	require.NoError(t, taskSvc.Unclaim(aCtx, aActor, "task-unclaim"))

	persisted, err := taskSvc.GetTask(aCtx, ActorFromCtx(aCtx), "task-unclaim")
	require.NoError(t, err)
	require.Equal(t, string(enums.TaskStatusPending), persisted.Status)
	require.True(t, persisted.Assignee == nil || *persisted.Assignee == "", "取消签收后 assignee 应清空, got %v", persisted.Assignee)

	// 再签收应成功（不被残留 assignee 挡住）
	require.NoError(t, taskSvc.Claim(aCtx, aActor, "task-unclaim"))
}

// TestClaim_SiblingCleanupBeyondDefaultPage 验证：同节点待认领任务数超过默认
// 分页大小（10）时，认领后的兄弟终止必须覆盖全部行。task_dao.List 无条件分页，
// 清理路径直接单页查询会把第 11 个起的行截在页外，留下幽灵待办。
func TestClaim_SiblingCleanupBeyondDefaultPage(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-claim-page",
		ProcessID:   "proc-1",
		Name:        "claim_page_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userX",
		TenantID:    "t1",
		CreatedBy:   "userX",
		CreatedAt:   now,
	}))
	const total = 12
	for i := 0; i < total; i++ {
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID:                fmt.Sprintf("task-claim-page-%02d", i),
			ProcessInstanceID: secFixStrPtr("inst-claim-page"),
			TaskDefKey:        "pool-node",
			Name:              "池审批",
			TaskType:          "user_task",
			Status:            string(enums.TaskStatusPending),
			ApprovalType:      string(enums.ApprovalTypeAny),
			TenantID:          "t1",
			CreatedBy:         "system",
			CreatedAt:         now,
		}))
	}

	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{identity: NewIdentityService()},
	}
	claimer := Actor{UserID: "userX", TenantID: "t1", UserName: "X"}
	claimerCtx := SetUserToCtx(ctx, &claimer)
	require.NoError(t, taskSvc.Claim(claimerCtx, claimer, "task-claim-page-00"))

	pending, _, err := taskSvc.QueryTasks(ctx, &dto.TaskQuery{
		InstanceID: secFixStrPtr("inst-claim-page"),
		TaskDefKey: "pool-node",
		PageRequest: dto.PageRequest{
			PageSize: 100,
			Status:   []string{string(enums.TaskStatusPending)},
		},
	})
	require.NoError(t, err)
	require.Empty(t, pending, "认领后同节点不允许残留 Pending 兄弟行（幽灵待办）")

	terminated, _, err := taskSvc.QueryTasks(ctx, &dto.TaskQuery{
		InstanceID: secFixStrPtr("inst-claim-page"),
		TaskDefKey: "pool-node",
		PageRequest: dto.PageRequest{
			PageSize: 100,
			Status:   []string{string(enums.TaskStatusTerminated)},
		},
	})
	require.NoError(t, err)
	require.Len(t, terminated, total-1, "除被认领行外应全部终止")
}

// 直派任务（从未签收，claimed_at 为空）不得退回候选池：退池后池空状态下
// 任意同租户人可认领，等于一次无留痕的"转给任何人"。与详情页取消签收按钮
// 的 claimed_at 门槛同口径。
func TestUnclaim_RejectsNeverClaimedTask(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-unclaim-direct", ProcessInstanceID: secFixStrPtr("inst-unclaim-direct"),
		TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	// WithInstanceTx 需要实例行存在（行锁载体）
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-unclaim-direct", ProcessID: "proc-1", Name: "直派单",
		Status: string(enums.InstanceStatusActive), TenantID: "t1",
		StartUserID: "starter", CreatedBy: "starter", CreatedAt: time.Now(),
	}))
	taskSvc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  candGroupEngine{},
	}

	err := taskSvc.Unclaim(ctx, Actor{UserID: "userA", TenantID: "t1"}, "task-unclaim-direct")
	require.Error(t, err, "直派任务退池应被拒绝")
	require.True(t, errors.Is(err, ErrValidation), "期望 ErrValidation，got %v", err)

	persisted, perr := taskSvc.taskDAO.Get(ctx, "task-unclaim-direct")
	require.NoError(t, perr)
	require.Equal(t, string(enums.TaskStatusActive), persisted.Status, "任务须保持原状态")
	require.NotNil(t, persisted.Assignee)
	require.Equal(t, "userA", *persisted.Assignee)
}
