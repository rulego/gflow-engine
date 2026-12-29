package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	utils2 "github.com/rulego/gflow-engine/utils"
	"github.com/rulego/gflow-engine/utils/lock"
)

// reassignStrPtr 字符串指针辅助
func reassignStrPtr(s string) *string { return &s }

// 解析 task.Variables JSON 到 map
func reassignVars(t *testing.T, task *model.WfTask) map[string]interface{} {
	t.Helper()
	vars := make(map[string]interface{})
	if task.Variables != nil && *task.Variables != "" {
		if err := utils2.FromJSON(*task.Variables, &vars); err != nil {
			t.Fatalf("unmarshal variables: %v", err)
		}
	}
	return vars
}

func TestReassignTask_UpdatesAssigneeAndVariables(t *testing.T) {
	now := time.Date(2026, 6, 27, 10, 0, 0, 0, time.UTC)
	task := &model.WfTask{
		ID:       "task-1",
		Status:   string(enums.TaskStatusActive),
		Assignee: reassignStrPtr("userA"),
	}
	svc := &TaskServiceImpl{}

	err := svc.applyReassign(task, "admin1", "userB", "负载调整", now, false)
	if err != nil {
		t.Fatalf("applyReassign failed: %v", err)
	}

	if task.Assignee == nil || *task.Assignee != "userB" {
		t.Errorf("expected assignee=userB, got %v", task.Assignee)
	}
	vars := reassignVars(t, task)
	if v, _ := vars["reassign_from"].(string); v != "userA" {
		t.Errorf("expected reassign_from=userA, got %v", vars["reassign_from"])
	}
	if v, _ := vars["reassign_to"].(string); v != "userB" {
		t.Errorf("expected reassign_to=userB, got %v", vars["reassign_to"])
	}
	if v, _ := vars["reassign_operator"].(string); v != "admin1" {
		t.Errorf("expected reassign_operator=admin1, got %v", vars["reassign_operator"])
	}
	if v, _ := vars["reassign_reason"].(string); v != "负载调整" {
		t.Errorf("expected reassign_reason=负载调整, got %v", vars["reassign_reason"])
	}
	if _, ok := vars["reassign_time"]; !ok {
		t.Errorf("expected reassign_time key present, got %v", vars)
	}
}

func TestReassignTask_RejectsNonActive(t *testing.T) {
	task := &model.WfTask{
		ID:       "task-2",
		Status:   string(enums.TaskStatusCompleted),
		Assignee: reassignStrPtr("userA"),
	}
	svc := &TaskServiceImpl{}
	err := svc.applyReassign(task, "admin1", "userB", "", time.Now(), false)
	if err == nil {
		t.Fatal("expected error for non-active task")
	}
	if !errors.Is(err, ErrValidation) {
		t.Errorf("expected ErrValidation, got %v", err)
	}
}

func TestReassignTask_EmptyID(t *testing.T) {
	svc := &TaskServiceImpl{}
	_, err := svc.Reassign(context.Background(), Actor{UserID: "admin1"}, "", "userB", "reason")
	if err == nil {
		t.Fatal("expected error for empty taskID")
	}
}

func TestReassignTask_EmptyNewAssignee(t *testing.T) {
	svc := &TaskServiceImpl{}
	_, err := svc.Reassign(context.Background(), Actor{UserID: "admin1"}, "task-1", "", "reason")
	if err == nil {
		t.Fatal("expected error for empty newAssignee")
	}
}

// ===== 集成测试：端到端覆盖 svc.Reassign（真 DAO + 监听器断言） =====

// reassignTestDB 在内存 SQLite 上建 wf_task，返回 TaskDAO。
func reassignTestDB(t *testing.T) *dao.TaskDAO {
	t.Helper()
	db := testdb.Open(t, "file:reassign_test?mode=memory&cache=shared&_busy_timeout=30000", &gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	testdb.CreateTables(t, db) // 达梦模式清空共享表（sqlite 下 no-op）
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	testdb.ExecDDL(t, db, `CREATE TABLE IF NOT EXISTS wf_task (
		id TEXT PRIMARY KEY,
		process_instance_id TEXT,
		process_id TEXT,
		parent_id TEXT,
		task_def_key TEXT,
		name TEXT,
		task_type TEXT,
		description TEXT,
		status TEXT,
		assignee TEXT,
		owner TEXT,
		due_date DATETIME,
		priority INTEGER,
		form_key TEXT,
		variables TEXT,
		claimed_at DATETIME,
		sequence_order INTEGER,
		approval_type TEXT,
		approval_rule TEXT,
		delegate_from TEXT,
		delegate_reason TEXT,
		delegate_time DATETIME,
		ended_at DATETIME,
		comment TEXT,
		end_reason TEXT,
		duration INTEGER,
		tenant_id TEXT,
		created_by TEXT,
		created_at DATETIME,
		updated_by TEXT,
		updated_at DATETIME
	)`)
	testdb.ExecDDL(t, db, `CREATE TABLE IF NOT EXISTS wf_task_comment (
		id TEXT PRIMARY KEY,
		task_id TEXT,
		process_instance_id TEXT,
		tenant_id TEXT,
		user_id TEXT,
		user_name TEXT,
		content TEXT,
		attachments TEXT,
		created_at DATETIME
	)`)
	require.NoError(t, db.Exec("DELETE FROM wf_task").Error)
	require.NoError(t, db.Exec("DELETE FROM wf_task_comment").Error)
	return dao.NewTaskDAOWithQuery(query.Use(db))
}

// reassignListenerEngine 注入一个捕获事件监听器的占位引擎。
type reassignListenerEngine struct {
	listener TaskEventListener
	identity IdentityService
}

func (e *reassignListenerEngine) GetDB() *gorm.DB                                 { return nil }
func (e *reassignListenerEngine) GetTaskService() TaskService                     { return nil }
func (e *reassignListenerEngine) GetProcessService() ProcessService               { return nil }
func (e *reassignListenerEngine) GetRuntimeService() RuntimeService               { return nil }
func (e *reassignListenerEngine) GetHistoryService() HistoryService               { return nil }
func (e *reassignListenerEngine) GetIdentityService() IdentityService             { return e.identity }
func (e *reassignListenerEngine) GetLocker() lock.Locker                          { return nil }
func (e *reassignListenerEngine) Start(context.Context) error                     { return nil }
func (e *reassignListenerEngine) Stop(context.Context) error                      { return nil }
func (e *reassignListenerEngine) IsRunning() bool                                 { return false }
func (e *reassignListenerEngine) GetName() string                                 { return "reassign-test" }
func (e *reassignListenerEngine) GetVersion() string                              { return "" }
func (e *reassignListenerEngine) GetIDGenerator() IDGenerator                     { return nil }
func (e *reassignListenerEngine) GetRuleChainExecutor() RuleChainExecutor         { return nil }
func (e *reassignListenerEngine) GetCCTaskCreatedListener() CCTaskCreatedListener { return nil }
func (e *reassignListenerEngine) GetTaskEventListener() TaskEventListener         { return e.listener }
func (e *reassignListenerEngine) GetTaskServiceInternal() TaskServiceInternal     { return nil }
func (e *reassignListenerEngine) GetRuntimeServiceInternal() RuntimeServiceInternal {
	return nil
}
func (e *reassignListenerEngine) CountTenantData(ctx context.Context, tenantID string) (map[string]int64, error) {
	return nil, nil
}

// TestReassignTask_EndToEnd 验证 svc.Reassign 端到端：写 assignee + Variables 5 键 + 发 TaskEventForwarded。
func TestReassignTask_EndToEnd(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	now := time.Now()

	// 种子：active 任务，assignee=userA，process_instance_id 留空 → requireActionEnabled 直接放行
	oldAssignee := "userA"
	require.NoError(t, d.Create(ctx, &model.WfTask{
		ID:         "task-e2e",
		Status:     string(enums.TaskStatusActive),
		Assignee:   &oldAssignee,
		TenantID:   "t1",
		TaskDefKey: "approve",
		Name:       "审批",
		TaskType:   "user_task",
		CreatedAt:  now,
		CreatedBy:  "system",
	}))

	var mu sync.Mutex
	var got []TaskEvent
	listener := func(ctx context.Context, evt TaskEvent) {
		mu.Lock()
		got = append(got, evt)
		mu.Unlock()
	}
	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{listener: listener}}

	old, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-e2e", "userB", "负载调整")
	require.NoError(t, err)
	require.Equal(t, "userA", old)

	// 校验落库后的 task：assignee 改为 userB、Variables 含 5 键
	persisted, err := d.Get(ctx, "task-e2e")
	require.NoError(t, err)
	require.NotNil(t, persisted)
	require.NotNil(t, persisted.Assignee)
	require.Equal(t, "userB", *persisted.Assignee)

	vars := reassignVars(t, persisted)
	require.Equal(t, "admin1", vars["reassign_operator"])
	require.Equal(t, "userA", vars["reassign_from"])
	require.Equal(t, "userB", vars["reassign_to"])
	require.Equal(t, "负载调整", vars["reassign_reason"])
	_, hasTime := vars["reassign_time"]
	require.True(t, hasTime, "reassign_time key present")

	// 强制改派同步落系统评论（审批记录可见）：含原/新办理人与原因、操作人=改派管理员
	var comment struct {
		Content string
		UserID  string
	}
	scanErr := d.Query.WfTaskComment.WithContext(ctx).
		Where(d.Query.WfTaskComment.TaskID.Eq("task-e2e")).
		Scan(&comment)
	require.NoError(t, scanErr)
	require.Contains(t, comment.Content, "强制改派")
	require.Contains(t, comment.Content, "userA")
	require.Contains(t, comment.Content, "userB")
	require.Contains(t, comment.Content, "负载调整")
	require.Equal(t, "admin1", comment.UserID)

	// 校验监听器收到 TaskEventForwarded。事件在独立 goroutine 中异步派发，必须轮询等待。
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, 1, "listener should receive exactly one event")
	require.Equal(t, TaskEventForwarded, got[0].Type)
	require.Equal(t, "task-e2e", got[0].TaskID)
	require.True(t, got[0].Reassigned, "reassign event must be marked so host avoids double audit")
	require.Equal(t, []string{"userB"}, got[0].ToUsers)
	require.Equal(t, "admin1", got[0].FromUser)
	require.Equal(t, "userA", got[0].PrevAssignee, "事件应带换手前办理人，宿主据此作废其未读待办卡")
	require.Equal(t, "负载调整", got[0].Reason)
}

// TestReassignTask_EndToEnd_RejectsNonActive 验证非 active 状态在 DB 落库层面被拒绝。
func TestReassignTask_EndToEnd_RejectsNonActive(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, d.Create(ctx, &model.WfTask{
		ID: "task-done", Status: string(enums.TaskStatusCompleted),
		Assignee: reassignStrPtr("userA"), TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task",
		CreatedAt: now, CreatedBy: "system",
	}))
	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: &reassignListenerEngine{}}
	_, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-done", "userB", "")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrValidation))
}

// TestReassignTask_NonAdminDenied 验证：普通同租户用户（无 WorkflowAdmin，也非系统身份）改派被拒绝。
// 鉴权在 DB 读之前执行，故无需建表。
func TestReassignTask_NonAdminDenied(t *testing.T) {
	svc := &TaskServiceImpl{}
	_, err := svc.Reassign(context.Background(), Actor{UserID: "userB", TenantID: "t1"}, "task-1", "userC", "reason")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrPermissionDenied), "非管理员改派必须拒绝，got %v", err)
}

// TestReassignTask_EmptyOperatorDenied 验证：空操作人身份（无 UserID）改派被拒绝。
func TestReassignTask_EmptyOperatorDenied(t *testing.T) {
	svc := &TaskServiceImpl{}
	_, err := svc.Reassign(context.Background(), Actor{TenantID: "t1"}, "task-1", "userC", "reason")
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrAuthenticationRequired), "空身份改派必须拒绝，got %v", err)
}

func TestReassignTask_SameAssigneeClearsDelegatedOwner(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	require.NoError(t, d.Create(ctx, &model.WfTask{
		ID:       "task-same-assignee",
		Status:   string(enums.TaskStatusActive),
		Assignee: reassignStrPtr("userB"),
		Owner:    reassignStrPtr("userA"),
		TenantID: "t1", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		CreatedAt: time.Now(), CreatedBy: "system",
	}))
	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{}}

	old, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-same-assignee", "userB", "same")
	require.NoError(t, err)
	require.Equal(t, "userB", old)

	persisted, err := d.Get(ctx, "task-same-assignee")
	require.NoError(t, err)
	require.NotNil(t, persisted)
	if persisted.Owner != nil {
		require.Empty(t, *persisted.Owner, "改派到同一办理人时仍须清空协办 Owner")
	}
}

// 管理员改派协办中的任务：协办关系终止，新受理人即最终办理人。
func TestReassignTask_AdminReassignClearsDelegatedOwner(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	require.NoError(t, d.Create(ctx, delegatedReassignTask("task-admin-reassign")))

	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{}}
	_, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-admin-reassign", "userC", "管理员改派")
	require.NoError(t, err)

	persisted, err := d.Get(ctx, "task-admin-reassign")
	require.NoError(t, err)
	require.Equal(t, "userC", *persisted.Assignee)
	require.Empty(t, *persisted.Owner, "管理员改派后新受理人是最终办理人")
}

// 系统改投（离岗代理、停用兜底、交接）协办中的任务：协办关系保留，接手人以协办人
// 身份办理，提交意见后仍归还原审批人。
func TestReassignTask_SystemReassignKeepsDelegatedOwner(t *testing.T) {
	d := reassignTestDB(t)
	ctx := WithInternalCallingMode(context.Background())
	require.NoError(t, d.Create(ctx, delegatedReassignTask("task-system-reassign")))

	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{}}
	_, err := svc.Reassign(ctx, Actor{UserID: constants.UserSystem, TenantID: "t1"}, "task-system-reassign", "userC", "离岗交接")
	require.NoError(t, err)

	persisted, err := d.Get(ctx, "task-system-reassign")
	require.NoError(t, err)
	require.Equal(t, "userC", *persisted.Assignee)
	require.Equal(t, "userA", *persisted.Owner, "系统改投不终止协办关系")

	// 改投到当前办理人本人是空操作，同样不动 Owner
	_, err = svc.Reassign(ctx, Actor{UserID: constants.UserSystem, TenantID: "t1"}, "task-system-reassign", "userC", "重复改投")
	require.NoError(t, err)
	persisted, err = d.Get(ctx, "task-system-reassign")
	require.NoError(t, err)
	require.Equal(t, "userA", *persisted.Owner)
}

// 系统改投回原审批人本人（协办人的代理人就是原审批人）：协办关系结束，原审批人
// 直接终审，不能留下办理人与 Owner 同为一人的票。
func TestReassignTask_SystemReassignBackToOwnerEndsDelegation(t *testing.T) {
	d := reassignTestDB(t)
	ctx := WithInternalCallingMode(context.Background())
	require.NoError(t, d.Create(ctx, delegatedReassignTask("task-back-to-owner")))

	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{}}
	_, err := svc.Reassign(ctx, Actor{UserID: constants.UserSystem, TenantID: "t1"}, "task-back-to-owner", "userA", "离岗交接")
	require.NoError(t, err)

	persisted, err := d.Get(ctx, "task-back-to-owner")
	require.NoError(t, err)
	require.Equal(t, "userA", *persisted.Assignee)
	require.Empty(t, *persisted.Owner, "改投回原审批人本人时协办关系结束")
}

// delegatedReassignTask 造一张 userA 协办给 userB 的在办任务。
func delegatedReassignTask(id string) *model.WfTask {
	return &model.WfTask{
		ID: id, Status: string(enums.TaskStatusActive),
		Assignee: reassignStrPtr("userB"), Owner: reassignStrPtr("userA"),
		TenantID: "t1", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		CreatedAt: time.Now(), CreatedBy: "system",
	}
}

// 改派后新办理人没有签收过这张票：旧 claimed_at 与协办字段必须清空，
// 否则新办理人可直接取消签收退回候选池，归档任务也会残留协办标记。
func TestReassignTask_ClearsClaimedAtAndDelegateFields(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	now := time.Now()
	require.NoError(t, d.Create(ctx, &model.WfTask{
		ID: "task-claim-reassign", Status: string(enums.TaskStatusActive),
		Assignee: reassignStrPtr("userB"), Owner: reassignStrPtr("userA"),
		DelegateFrom: reassignStrPtr("userA"), DelegateReason: reassignStrPtr("请协助"),
		DelegateTime: &now, ClaimedAt: &now,
		TenantID: "t1", TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
		CreatedAt: now, CreatedBy: "system",
	}))
	svc := &TaskServiceImpl{taskDAO: d, idGenerator: NewIDGenerator(), workflowEngine: &reassignListenerEngine{}}

	_, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true},
		"task-claim-reassign", "userC", "管理员改派")
	require.NoError(t, err)

	persisted, err := d.Get(ctx, "task-claim-reassign")
	require.NoError(t, err)
	require.Equal(t, "userC", *persisted.Assignee)
	require.Nil(t, persisted.ClaimedAt, "改派后不得继承原办理人的签收时间")
	if persisted.Owner != nil {
		require.Empty(t, *persisted.Owner)
	}
	require.Nil(t, persisted.DelegateFrom, "改派结束协办关系并清空协办来源")
	require.Nil(t, persisted.DelegateReason)
	require.Nil(t, persisted.DelegateTime)
}
