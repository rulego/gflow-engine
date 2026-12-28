package service

// Tests for runtime_instance_detail.go: GetProcessInstanceDetail rejects
// same-tenant users who are not participants (IDOR protection).

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"strings"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/gflow-engine/utils/lock"
)

// secFixEngine 提供真实 TaskService/RuntimeService 的最小 mock 引擎。
// GetTaskService / GetRuntimeService 返回注入的真实 service；
// GetProcessService 返回 noop（使详情组装跳过 ProcessDef 分支）。
type secFixEngine struct {
	taskSvc    TaskService
	runtimeSvc RuntimeService
}

func (e *secFixEngine) GetDB() *gorm.DB                                 { return nil }
func (e *secFixEngine) GetTaskService() TaskService                     { return e.taskSvc }
func (e *secFixEngine) GetProcessService() ProcessService               { return noopSecFixProcessService{} }
func (e *secFixEngine) GetRuntimeService() RuntimeService               { return e.runtimeSvc }
func (e *secFixEngine) GetHistoryService() HistoryService               { return nil }
func (e *secFixEngine) GetIdentityService() IdentityService             { return nil }
func (e *secFixEngine) GetLocker() lock.Locker                          { return nil }
func (e *secFixEngine) Start(context.Context) error                     { return nil }
func (e *secFixEngine) Stop(context.Context) error                      { return nil }
func (e *secFixEngine) IsRunning() bool                                 { return false }
func (e *secFixEngine) GetName() string                                 { return "secfix-test" }
func (e *secFixEngine) GetVersion() string                              { return "" }
func (e *secFixEngine) GetIDGenerator() IDGenerator                     { return nil }
func (e *secFixEngine) GetRuleChainExecutor() RuleChainExecutor         { return nil }
func (e *secFixEngine) GetCCTaskCreatedListener() CCTaskCreatedListener { return nil }
func (e *secFixEngine) GetTaskEventListener() TaskEventListener         { return nil }
func (e *secFixEngine) GetTaskServiceInternal() TaskServiceInternal {
	return asTaskServiceInternal(e.taskSvc)
}
func (e *secFixEngine) GetRuntimeServiceInternal() RuntimeServiceInternal {
	return asRuntimeServiceInternal(e.runtimeSvc)
}
func (e *secFixEngine) CountTenantData(ctx context.Context, tenantID string) (map[string]int64, error) {
	return nil, nil
}

// noopSecFixProcessService 使 GetProcessInstanceDetail 在详情组装时跳过 ProcessDef 分支
// （Get 返回 nil,nil → procDef==nil → 不进入 definitionJSON 解析）。
type noopSecFixProcessService struct{}

func (noopSecFixProcessService) Deploy(context.Context, Actor, *model.WfProcess, bool) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) Create(context.Context, Actor, *model.WfProcess, bool) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) Update(context.Context, Actor, *model.WfProcess) error { return nil }
func (noopSecFixProcessService) List(context.Context, Actor, *dto.ProcessQueryRequest) ([]*model.WfProcess, int64, error) {
	return nil, 0, nil
}
func (noopSecFixProcessService) Get(context.Context, string) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) CategoriesByIDs(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (noopSecFixProcessService) GetByKey(context.Context, string, string) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) GetByKeyAndVersion(context.Context, string, string, int32) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) GetVersions(context.Context, string, string, int, int) ([]*model.WfProcess, int64, error) {
	return nil, 0, nil
}
func (noopSecFixProcessService) Delete(context.Context, Actor, string) error { return nil }
func (noopSecFixProcessService) Activate(context.Context, Actor, string) (*model.WfProcess, error) {
	return nil, nil
}
func (noopSecFixProcessService) Retire(context.Context, Actor, string) error { return nil }
func (noopSecFixProcessService) DiscardDraft(context.Context, Actor, string) error {
	return nil
}
func (noopSecFixProcessService) UpdateStatus(context.Context, Actor, string, enums.ProcessStatus) error {
	return nil
}
func (noopSecFixProcessService) UpdateStatusByKey(context.Context, Actor, string, enums.ProcessStatus) error {
	return nil
}
func (noopSecFixProcessService) IsFormReferenced(context.Context, string, string) (bool, error) {
	return false, nil
}

// TestGetProcessInstanceDetail_IDOR_RejectsNonParticipant 验证：
// 同租户用户 B 枚举用户 A 的实例 ID 读取详情，因非发起人/非 assignee/非 CC 抄送归属被拒绝。
func TestGetProcessInstanceDetail_IDOR_RejectsNonParticipant(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	// 种子：实例属于 userA，租户 t1，状态 active
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-idor",
		ProcessID:   "proc-1",
		Name:        "id_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}))
	// 种子：唯一 task 的 assignee 是 userA（userB 不在任何可见角色里）
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-idor",
		ProcessInstanceID: secFixStrPtr("inst-idor"),
		TaskDefKey:        "approve",
		Name:              "审批",
		TaskType:          "user_task",
		Status:            string(enums.TaskStatusActive),
		Assignee:          secFixStrPtr("userA"),
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         time.Now(),
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	// userB 同租户，但既非发起人也非 assignee → 必须拒绝
	bCtx := SetUserToCtx(ctx, &Actor{UserID: "userB", TenantID: "t1", UserName: "B"})
	_, err := rs.GetProcessInstanceDetail(bCtx, Actor{UserID: "userB", TenantID: "t1"}, "inst-idor")
	require.Error(t, err, "非参与用户读取他人实例详情应被拒绝")
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	// 空 UserID（宿主漏传操作人）：fail-closed 拒绝，不得因缺身份而放行可见性校验
	_, err = rs.GetProcessInstanceDetail(ctx, Actor{UserID: "", TenantID: "t1"}, "inst-idor")
	require.Error(t, err, "空 UserID 读取实例详情应被拒绝")
	require.True(t, errors.Is(err, ErrAuthenticationRequired), "期望 ErrAuthenticationRequired，got %v", err)

	// 反向验证：发起人 userA 可读
	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-idor")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, "inst-idor", resp.InstanceID)
}

// 活态实例的时间线须包含已归档任务：回退把 returned 任务写入历史表并从运行时表删除，
// 只读运行时表就丢了回退痕迹。同时校验并入后按创建时间排序。
func TestGetProcessInstanceDetail_TimelineMergesArchivedReturnedTasks(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()

	// 活态实例（回退到一级审批后的形态：实例仍在进行）
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-ret", ProcessID: "proc-1", Name: "ret_test",
		Status: string(enums.InstanceStatusActive), StartUserID: "userA",
		TenantID: "t1", CreatedBy: "userA", CreatedAt: now,
	}))
	// 运行时表：发起任务 + 回退后重建的一级审批（创建时间最晚）
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-start", ProcessInstanceID: secFixStrPtr("inst-ret"), TaskDefKey: "start",
		Name: "发起人", TaskType: "startTask", Status: string(enums.TaskStatusCompleted),
		Assignee: secFixStrPtr("userA"), ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID: "t1", CreatedBy: "userA", CreatedAt: now.Add(-3 * time.Minute),
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-l1-new", ProcessInstanceID: secFixStrPtr("inst-ret"), TaskDefKey: "node_l1",
		Name: "一级审批", TaskType: "user_task", Status: string(enums.TaskStatusActive),
		Assignee: secFixStrPtr("userZ"), ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))
	// 历史表：回退前已办结的一级审批 + 被回退的二级审批
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "task-l1-old", ProcessInstanceID: secFixStrPtr("inst-ret"), TaskDefKey: secFixStrPtr("node_l1"),
		Name: "一级审批", TaskType: "user_task", Status: string(enums.TaskStatusCompleted),
		Assignee: secFixStrPtr("userZ"), ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now.Add(-2 * time.Minute),
	}))
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "task-l2-returned", ProcessInstanceID: secFixStrPtr("inst-ret"), TaskDefKey: secFixStrPtr("node_l2"),
		Name: "二级审批", TaskType: "user_task", Status: string(enums.TaskStatusReturned),
		Assignee: secFixStrPtr("userL"), ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now.Add(-1 * time.Minute),
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	starterCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(starterCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-ret")
	require.NoError(t, err)
	require.NotNil(t, resp)

	// 发起人已提交 → 一级审批已通过 → 二级审批已退回 → 一级审批重新进行中
	ids := make([]string, 0, len(resp.Executions))
	for _, e := range resp.Executions {
		ids = append(ids, e.TaskID)
	}
	require.Len(t, resp.Executions, 4, "时间线应含已归档条目，实际: %v", ids)
	require.Equal(t, []string{"task-start", "task-l1-old", "task-l2-returned", "task-l1-new"}, ids,
		"回退痕迹不得落在重建任务之后")
	for _, e := range resp.Executions {
		if e.TaskID == "task-l2-returned" {
			require.Equal(t, string(enums.TaskStatusReturned), e.Status, "回退条目状态应为 returned")
		}
	}
}

// 候选池成员的详情可见性：待签收任务的候选成员（department/role 展开后）可读
// 实例详情，池外用户拒绝；他人签收后剩余成员失去候选可见性。
func TestGetProcessInstanceDetail_CandidateVisibility(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	identity := newMockIdentity()
	identity.AddMockUser(&User{ID: "alice", TenantID: "t1"})
	identity.AddMockUserDepartment("alice", "dept-1")
	identity.AddMockUser(&User{ID: "bob", TenantID: "t1"})
	identity.AddMockUserDepartment("bob", "dept-1")
	identity.AddMockUser(&User{ID: "carol", TenantID: "t1"})
	identity.AddMockRoleUsers("r1", []string{"carol"})

	// 实例 i1：pending 任务候选池为部门 dept-1
	seedRoleInstance(t, q, "task-dept-vis", "inst-dept-vis")
	require.NoError(t, q.WfTaskAssignee.Create(&model.WfTaskAssignee{
		ID: "pool-dept-vis", TaskID: "task-dept-vis", EntityType: "department", EntityID: "dept-1",
		TenantID: "t1", CreatedAt: now,
	}))
	// 实例 i2：pending 任务候选池为角色 r1
	seedRoleInstance(t, q, "task-role-vis", "inst-role-vis")
	require.NoError(t, q.WfTaskAssignee.Create(&model.WfTaskAssignee{
		ID: "pool-role-vis", TaskID: "task-role-vis", EntityType: "role", EntityID: "r1",
		TenantID: "t1", CreatedAt: now,
	}))

	taskSvc := newCandSvc(q, identity)
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	detail := func(userID, instanceID string) error {
		userCtx := SetUserToCtx(ctx, &Actor{UserID: userID, TenantID: "t1", UserName: userID})
		_, err := rs.GetProcessInstanceDetail(userCtx, Actor{UserID: userID, TenantID: "t1"}, instanceID)
		return err
	}

	// 部门候选：成员可读，池外（仅角色成员）拒绝
	require.NoError(t, detail("alice", "inst-dept-vis"))
	require.ErrorIs(t, detail("carol", "inst-dept-vis"), ErrPermissionDenied)

	// 角色候选：角色成员可读，部门成员拒绝
	require.NoError(t, detail("carol", "inst-role-vis"))
	require.ErrorIs(t, detail("alice", "inst-role-vis"), ErrPermissionDenied)

	// alice 签收部门候选任务后，同部门其他成员失去候选可见性
	require.NoError(t, taskSvc.Claim(SetUserToCtx(ctx, &Actor{UserID: "alice", TenantID: "t1"}),
		Actor{UserID: "alice", TenantID: "t1"}, "task-dept-vis"))
	require.ErrorIs(t, detail("bob", "inst-dept-vis"), ErrPermissionDenied)
}

// errDeptIdentity 部门成员查询恒失败的 identity：展开失败时详情必须拒绝，不得当作空池放行。
type errDeptIdentity struct {
	*mockIdentityService
}

func (errDeptIdentity) GetUserIDsByDepartmentID(context.Context, string, string) ([]string, error) {
	return nil, errors.New("identity backend unavailable")
}

// 候选展开不可用（identity 缺失或查询失败）时，待签收实例详情必须 fail-closed，
// 与认领校验同口径：展开不了不能当作空池对全租户放行。
func TestGetProcessInstanceDetail_CandidateExpandFailureDenied(t *testing.T) {
	q := candGroupDB(t)
	ctx := context.Background()
	now := time.Now()

	seedRoleInstance(t, q, "task-open", "inst-open")
	require.NoError(t, q.WfTaskAssignee.Create(&model.WfTaskAssignee{
		ID: "pool-open", TaskID: "task-open", EntityType: "department", EntityID: "dept-9",
		TenantID: "t1", CreatedAt: now,
	}))

	outsider := func(rs *RuntimeServiceImpl) error {
		userCtx := SetUserToCtx(ctx, &Actor{UserID: "outsider", TenantID: "t1", UserName: "outsider"})
		_, err := rs.GetProcessInstanceDetail(userCtx, Actor{UserID: "outsider", TenantID: "t1"}, "inst-open")
		return err
	}

	// identity 查询失败
	taskSvc := newCandSvc(q, errDeptIdentity{newMockIdentity()})
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	require.ErrorIs(t, outsider(rs), ErrPermissionDenied, "identity 展开失败时不得放行详情")

	// identity 缺失且池含 group 实体
	taskSvc2 := newCandSvc(q, nil)
	engine2 := &secFixEngine{taskSvc: taskSvc2}
	rs2 := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine2,
	}
	engine2.runtimeSvc = rs2
	require.ErrorIs(t, outsider(rs2), ErrPermissionDenied, "identity 缺失且池含 role/dept 时不得放行详情")
}

// 草稿实例发起时不驱动引擎、没有任何任务行，详情变量须回退到实例行的暂存数据，
// 否则暂存的表单数据在详情里不可见（草稿回读丢字段）。
func TestGetProcessInstanceDetail_DraftFallsBackToInstanceVariables(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()

	vars := `{"reason":"draft-reason-xyz","startDate":"2026-09-10"}`
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-draft", ProcessID: "proc-1", Name: "draft_test",
		Status: string(enums.InstanceStatusDraft), StartUserID: "userA",
		TenantID: "t1", CreatedBy: "userA", CreatedAt: now, Variables: &vars,
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	starterCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(starterCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-draft")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, resp.Variables, "草稿详情应回退实例行上的暂存变量")
	require.Equal(t, "draft-reason-xyz", resp.Variables["reason"])
	require.Equal(t, "2026-09-10", resp.Variables["startDate"])
}

// TestGetProcessInstanceDetail_terminatedCarriesEndReason 终态实例的详情响应必须
// 携带 end_reason：前端把 terminated 细化为已拒绝/已撤回依赖它，深链直达详情页
// 没有列表行可带，缺失会把已拒绝实例显示成「已终止」
func TestGetProcessInstanceDetail_terminatedCarriesEndReason(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	// 种子：实例已归档（活表无行，走历史表回退），end_reason 带拒绝前缀
	require.NoError(t, q.WfHiInstance.Create(&model.WfHiInstance{
		ID:          "inst-archived",
		ProcessID:   "proc-1",
		Name:        "archived_test",
		Status:      string(enums.InstanceStatusTerminated),
		EndReason:   secFixStrPtr("审批拒绝：终止流程"),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}))

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-archived")
	require.NoError(t, err)
	require.Equal(t, string(enums.InstanceStatusTerminated), resp.InstanceStatus)
	require.Equal(t, "审批拒绝：终止流程", resp.EndReason, "详情响应必须携带终态缘由供前端细化状态文案")
	require.Equal(t, constants.EndReasonCodeRejected, resp.EndReasonCode, "详情响应必须携带派生机器码")
}

// 时间线任务行的 endReasonCode 由 EndReason 派生，未知自由文本留空。
func TestTask2ExecutionInfoEndReasonCode(t *testing.T) {
	reason := "审批退回作废：approved"
	info := Task2ExecutionInfo(&model.WfTask{ID: "t1", TaskType: "userTask", Status: "terminated", EndReason: &reason}, nil)
	require.Equal(t, constants.EndReasonCodeReturnedVoid, info.EndReasonCode)

	free := "Process execution failed"
	info = Task2ExecutionInfo(&model.WfTask{ID: "t2", TaskType: "userTask", Status: "terminated", EndReason: &free}, nil)
	require.Empty(t, info.EndReasonCode, "未知自由文本不猜码")

	info = Task2ExecutionInfo(&model.WfTask{ID: "t3", TaskType: "userTask", Status: "active"}, nil)
	require.Empty(t, info.EndReasonCode)
}

// failed 是终态（ActivateProcessInstance 恒拒）：详情不得再下发 activate，避免
// 界面出现点了必败的"恢复"入口；失败单的出路是重新发起。
func TestGetProcessInstanceDetail_FailedHasNoActivatePermission(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfHiInstance.Create(&model.WfHiInstance{
		ID:          "inst-failed",
		ProcessID:   "proc-1",
		Name:        "failed_test",
		Status:      string(enums.InstanceStatusFailed),
		EndReason:   secFixStrPtr("节点失败"),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}))

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-failed")
	require.NoError(t, err)
	require.Equal(t, string(enums.InstanceStatusFailed), resp.InstanceStatus)
	require.NotEqual(t, true, resp.ActionPermissions["activate"], "failed 是终态，不应下发 activate")
	require.Equal(t, true, resp.ActionPermissions["resubmit"], "failed 单可重新发起")
}

// TestCompleteProcessInstance_VoidsInflightTasks 管理员强制完成实例时，在途任务
// 必须先作废（terminated + 强制完成作废前缀）再归档：原样归档会留下 active 无
// end_reason 的历史行，已完成实例的时间轴会永久挂「进行中」节点。已完结任务
// 保留原审批结果不动
func TestCompleteProcessInstance_VoidsInflightTasks(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-force",
		ProcessID:   "proc-1",
		Name:        "force_test",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}))
	// 在途任务：active，无 end_reason
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-inflight",
		ProcessInstanceID: secFixStrPtr("inst-force"),
		TaskDefKey:        "approve",
		Name:              "审批",
		TaskType:          constants.TaskTypeUserTask,
		Status:            string(enums.TaskStatusActive),
		Assignee:          secFixStrPtr("userA"),
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         time.Now(),
	}))
	// 已完结任务：completed + approved，强制完成不得改写
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID:                "task-done",
		ProcessInstanceID: secFixStrPtr("inst-force"),
		TaskDefKey:        "manager",
		Name:              "经理审批",
		TaskType:          constants.TaskTypeUserTask,
		Status:            string(enums.TaskStatusCompleted),
		Assignee:          secFixStrPtr("userB"),
		EndReason:         secFixStrPtr("approved"),
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         time.Now(),
	}))

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	require.NoError(t, rs.CompleteProcessInstance(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-force", "管理员强制完成"))

	// 实例完成并归档
	hi, err := q.WfHiInstance.WithContext(ctx).Where(q.WfHiInstance.ID.Eq("inst-force")).First()
	require.NoError(t, err)
	require.Equal(t, string(enums.InstanceStatusCompleted), hi.Status)

	// 在途任务归档行：terminated + 强制作废前缀
	inflight, err := q.WfHiTask.WithContext(ctx).Where(q.WfHiTask.ID.Eq("task-inflight")).First()
	require.NoError(t, err)
	require.Equal(t, string(enums.TaskStatusTerminated), inflight.Status, "在途任务不得以 active 状态归档")
	require.NotNil(t, inflight.EndReason)
	require.True(t, strings.HasPrefix(*inflight.EndReason, "强制完成作废"), "在途任务须带强制作废前缀, got %q", *inflight.EndReason)

	// 已完结任务归档行：原审批结果保留
	done, err := q.WfHiTask.WithContext(ctx).Where(q.WfHiTask.ID.Eq("task-done")).First()
	require.NoError(t, err)
	require.Equal(t, string(enums.TaskStatusCompleted), done.Status)
	require.Equal(t, "approved", *done.EndReason)

	// 活表已清空
	cnt, err := q.WfTask.WithContext(ctx).Where(q.WfTask.ProcessInstanceID.Eq("inst-force")).Count()
	require.NoError(t, err)
	require.Zero(t, cnt)
}

// 转办后原审批人保留实例可见性：转办把票原地换受理人，转办人在 assignee
// 口径上不可达；凭轨迹行的 created_by 仍可读详情（对齐主流审批：转出后
// 可查看进度，不可再操作），无关用户依旧拒绝。
func TestGetProcessInstanceDetail_TransferorStaysVisible(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()
	forwarded := "forwarded"

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-fwd-vis", ProcessID: "proc-1", Name: "fwd_vis",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	// 转办后的活任务：受理人已换成接手人 er
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-fwd-vis", ProcessInstanceID: secFixStrPtr("inst-fwd-vis"),
		TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("er"),
		ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID:     "t1", CreatedBy: "system", CreatedAt: now,
	}))
	// 转办轨迹行：不设 assignee（防统计虚增），转办操作人进 created_by
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "hi-fwd-vis", ProcessInstanceID: secFixStrPtr("inst-fwd-vis"),
		ProcessID: "proc-1", Name: "审批",
		TaskType: constants.TaskTypeForward, Status: string(enums.TaskStatusCompleted),
		EndReason: &forwarded, CreatedBy: "yi", CreatedAt: now, EndedAt: &now,
		TenantID: "t1",
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	// 转办人 yi：凭轨迹行可见
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "Yi"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-fwd-vis")
	require.NoError(t, err, "转办人转出后仍应可读实例详情")
	require.NotNil(t, resp)

	// 无关用户 userB：依旧拒绝
	bCtx := SetUserToCtx(ctx, &Actor{UserID: "userB", TenantID: "t1", UserName: "B"})
	_, err = rs.GetProcessInstanceDetail(bCtx, Actor{UserID: "userB", TenantID: "t1"}, "inst-fwd-vis")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)
}

// 委派存续窗口内原办理人保留实例可见性：任务 assignee 已是被委派人，原办理人
// 凭 delegate 轨迹行的 created_by 可读详情；无关用户依旧拒绝。
func TestGetProcessInstanceDetail_DelegatorStaysVisible(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-dlg-vis", ProcessID: "proc-1", Name: "dlg_vis",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	// 委派中的活任务：assignee=被委派人，owner=原办理人
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-dlg-vis", ProcessInstanceID: secFixStrPtr("inst-dlg-vis"),
		TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userB"),
		Owner:    secFixStrPtr("userA"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))
	delegated := "delegated"
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "hi-dlg-vis", ProcessInstanceID: secFixStrPtr("inst-dlg-vis"),
		ProcessID: "proc-1", Name: "审批",
		TaskType: constants.TaskTypeDelegate, Status: string(enums.TaskStatusCompleted),
		EndReason: &delegated, CreatedBy: "userA", CreatedAt: now, EndedAt: &now,
		TenantID: "t1",
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-dlg-vis")
	require.NoError(t, err, "委派存续窗口内原办理人应可读实例详情")
	require.NotNil(t, resp)

	bCtx := SetUserToCtx(ctx, &Actor{UserID: "userC", TenantID: "t1", UserName: "C"})
	_, err = rs.GetProcessInstanceDetail(bCtx, Actor{UserID: "userC", TenantID: "t1"}, "inst-dlg-vis")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)
}

// 原审批人收回协办的按钮位：协办存续期间原审批人拿到 resolve 与协办任务 ID，协办人
// 的当前任务标 delegated；归还后按钮位消失。
func TestGetProcessInstanceDetail_ResolvePermissionForDelegator(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-dlg-resolve", ProcessID: "proc-1", Name: "dlg_resolve",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	delegateTrace := "delegated"
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "hi-dlg-resolve", ProcessInstanceID: secFixStrPtr("inst-dlg-resolve"),
		ProcessID: "proc-1", Name: "审批",
		TaskType: constants.TaskTypeDelegate, Status: string(enums.TaskStatusCompleted),
		EndReason: &delegateTrace, CreatedBy: "userA", CreatedAt: now, EndedAt: &now,
		TenantID: "t1",
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-dlg-resolve", ProcessInstanceID: secFixStrPtr("inst-dlg-resolve"),
		TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userB"),
		Owner: secFixStrPtr("userA"), ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	owner, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-dlg-resolve")
	require.NoError(t, err)
	require.Equal(t, true, owner.ActionPermissions["resolve"], "原审批人应可收回协办")
	require.Equal(t, "task-dlg-resolve", owner.DelegatedTaskID)
	require.False(t, owner.CurrentUserActivityTask.Delegated, "原审批人名下没有协办票")

	bCtx := SetUserToCtx(ctx, &Actor{UserID: "userB", TenantID: "t1", UserName: "B"})
	helper, err := rs.GetProcessInstanceDetail(bCtx, Actor{UserID: "userB", TenantID: "t1"}, "inst-dlg-resolve")
	require.NoError(t, err)
	require.True(t, helper.CurrentUserActivityTask.Delegated, "协办人的当前任务应标记为协办票")
	require.NotEqual(t, true, helper.ActionPermissions["resolve"], "协办人没有收回协办权限")
	require.NotEqual(t, true, helper.ActionPermissions["addComment"], "协办票不下发独立评论位：只有通过/拒绝，意见随动作提交")
	require.Equal(t, true, helper.ActionPermissions["approve"], "协办保留核心审批动作")
	require.Equal(t, true, helper.ActionPermissions["reject"], "协办保留核心审批动作")

	// 归还后：原审批人重新持有任务，按钮位消失；常规持有者恢复独立评论位
	_, err = q.WfTask.WithContext(ctx).Where(q.WfTask.ID.Eq("task-dlg-resolve")).
		Updates(map[string]interface{}{"assignee": "userA", "owner": ""})
	require.NoError(t, err)
	owner, err = rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-dlg-resolve")
	require.NoError(t, err)
	require.NotEqual(t, true, owner.ActionPermissions["resolve"], "归还后不再下发收回协办")
	require.Empty(t, owner.DelegatedTaskID)
	require.False(t, owner.CurrentUserActivityTask.Delegated)
	require.Equal(t, true, owner.ActionPermissions["addComment"], "归还后常规持有者恢复独立评论位（设计器默认开）")
}

// 改派后被换下的原受理人保留实例可见性：操作人是管理员，created_by 与
// assignee 都指不到原受理人，凭 reassign 轨迹行的 prev_assignee 可读详情；
// 改派管理员凭 created_by 依旧可读（既有锚点不动）；无关用户依旧拒绝。
func TestGetProcessInstanceDetail_ReassignedPrevAssigneeStaysVisible(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	now := time.Now()
	reassigned := "reassigned"

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-rag-vis", ProcessID: "proc-1", Name: "rag_vis",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	// 改派后的活任务：受理人已换成新办理人 userB
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-rag-vis", ProcessInstanceID: secFixStrPtr("inst-rag-vis"),
		TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("userB"),
		ApprovalType: string(enums.ApprovalTypeSingle),
		TenantID:     "t1", CreatedBy: "system", CreatedAt: now,
	}))
	// 改派轨迹行：created_by=管理员，prev_assignee=被换下的原受理人
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "hi-rag-vis", ProcessInstanceID: secFixStrPtr("inst-rag-vis"),
		ProcessID: "proc-1", Name: "审批",
		TaskType: constants.TaskTypeReassign, Status: string(enums.TaskStatusCompleted),
		EndReason: &reassigned, CreatedBy: "admin1",
		PrevAssignee: secFixStrPtr("userA"),
		CreatedAt:    now, EndedAt: &now,
		TenantID: "t1",
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &secFixEngine{taskSvc: taskSvc}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	// 被改派的原受理人 userA：凭轨迹行 prev_assignee 可见
	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-rag-vis")
	require.NoError(t, err, "被改派的原受理人应可读实例详情")
	require.NotNil(t, resp)

	// 改派管理员 admin1：凭 created_by 依旧可见（不动既有锚点）
	adminCtx := SetUserToCtx(ctx, &Actor{UserID: "admin1", TenantID: "t1", UserName: "Admin"})
	resp, err = rs.GetProcessInstanceDetail(adminCtx, Actor{UserID: "admin1", TenantID: "t1"}, "inst-rag-vis")
	require.NoError(t, err, "改派管理员凭 created_by 应可读实例详情")
	require.NotNil(t, resp)

	// 无关用户 userC：依旧拒绝
	cCtx := SetUserToCtx(ctx, &Actor{UserID: "userC", TenantID: "t1", UserName: "C"})
	_, err = rs.GetProcessInstanceDetail(cCtx, Actor{UserID: "userC", TenantID: "t1"}, "inst-rag-vis")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)
}
