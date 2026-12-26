package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// filterOverdueTasks 单测：管理员全局视角下过滤 DueDate 过期的 active task。
func TestFilterOverdueTasks_Global(t *testing.T) {
	now := time.Date(2026, 6, 27, 12, 0, 0, 0, time.UTC)
	past := now.Add(-2 * time.Hour)
	future := now.Add(2 * time.Hour)

	tasks := []*model.WfTask{
		{ID: "t1", DueDate: &past},   // 过期
		{ID: "t2", DueDate: &future}, // 未过期
		{ID: "t3", DueDate: nil},     // 无到期
		{ID: "t4", DueDate: &past},   // 过期
	}

	got := filterOverdueTasks(tasks, now)
	if len(got) != 2 {
		t.Fatalf("expected 2 overdue, got %d", len(got))
	}
	ids := map[string]bool{got[0].ID: true, got[1].ID: true}
	if !ids["t1"] || !ids["t4"] {
		t.Errorf("expected t1+t4, got %v", ids)
	}
}

func TestFilterOverdueTasks_Empty(t *testing.T) {
	if got := filterOverdueTasks(nil, time.Now()); len(got) != 0 {
		t.Errorf("expected 0, got %d", len(got))
	}
}

// overdueTestDB 内存 SQLite 建 wf_task，返回 TaskDAO。
func overdueTestDB(t *testing.T) *dao.TaskDAO {
	t.Helper()
	db := testdb.Open(t, "file:overdue_test?mode=memory&cache=shared&_busy_timeout=30000", &gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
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
	// wf_instance：ScanOverdueTasks 的实例状态过滤子查询需要
	testdb.ExecDDL(t, db, `CREATE TABLE IF NOT EXISTS wf_instance (
		id TEXT PRIMARY KEY,
		process_id TEXT,
		business_key TEXT,
		name TEXT,
		status TEXT,
		variables TEXT,
		current_activity TEXT,
		priority INTEGER,
		parent_id TEXT,
		tenant_id TEXT,
		created_by TEXT,
		created_at DATETIME,
		updated_by TEXT,
		updated_at DATETIME,
		end_reason TEXT,
		duration INTEGER,
		ended_at DATETIME,
		start_user_id TEXT
	)`)
	require.NoError(t, db.Exec("DELETE FROM wf_task").Error)
	require.NoError(t, db.Exec("DELETE FROM wf_instance").Error)
	return dao.NewTaskDAOWithQuery(query.Use(db))
}

// TestGetOverdueTasks_DBFilter 端到端验证过期判定下推 DB：
// 只返回 due_date 早于 now 的 active/pending 任务，未过期与无 due_date 的行不进内存。
func TestGetOverdueTasks_DBFilter(t *testing.T) {
	d := overdueTestDB(t)
	ctx := context.Background()
	// 用 time.Now() 锚点（服务侧用 time.Now() 判过期），避免硬编码日期随时间失效。
	// 种子须用本地时区：sqlite 把时间存成带时区偏移的文本，与服务端本地时区参数
	// 做字典序比较，UTC 种子会跨时区误序使 due_date 下推失灵（MySQL/PG 无此问题）。
	now := time.Now()
	past := now.Add(-2 * time.Hour)
	future := now.Add(2 * time.Hour)
	statusActive := string(enums.TaskStatusActive)

	seed := []*model.WfTask{
		{ID: "overdue-1", Status: statusActive, DueDate: &past, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "overdue-2", Status: statusActive, DueDate: &past, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "future", Status: statusActive, DueDate: &future, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "no-due", Status: statusActive, DueDate: nil, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "other-tenant", Status: statusActive, DueDate: &past, TenantID: "t2", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
	}
	for _, tk := range seed {
		require.NoError(t, d.Create(ctx, tk))
	}

	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: noopBacklogEngine{}}
	// 全局超时视图属管理员口径，须以 WorkflowAdmin 身份调用
	got, total, err := svc.GetOverdueTasks(ctx, Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}, &dto.TaskQuery{PageRequest: dto.PageRequest{PageSize: 100}})
	require.NoError(t, err)

	ids := map[string]bool{}
	for _, tk := range got {
		ids[tk.ID] = true
	}
	require.True(t, ids["overdue-1"], "should include overdue-1")
	require.True(t, ids["overdue-2"], "should include overdue-2")
	require.False(t, ids["future"], "should exclude future-due task")
	require.False(t, ids["no-due"], "should exclude task without due_date")
	require.False(t, ids["other-tenant"], "should exclude other tenant")
	require.EqualValues(t, 2, total)
}

// TestGetOverdueTasks_TotalAcrossPages 回归：total 用 DAO 计数而非当页行数，
// 超时任务超过一页时第二页必须可达。
func TestGetOverdueTasks_TotalAcrossPages(t *testing.T) {
	d := overdueTestDB(t)
	ctx := context.Background()
	// 本地时区种子，理由同 TestGetOverdueTasks_DBFilter
	now := time.Now()
	past := now.Add(-2 * time.Hour)
	future := now.Add(2 * time.Hour)
	statusActive := string(enums.TaskStatusActive)

	seed := []*model.WfTask{
		{ID: "page-overdue-1", Status: statusActive, DueDate: &past, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "page-overdue-2", Status: statusActive, DueDate: &past, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "page-overdue-3", Status: statusActive, DueDate: &past, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
		{ID: "page-future", Status: statusActive, DueDate: &future, TenantID: "t1", TaskDefKey: "n", Name: "n", TaskType: "user_task", CreatedAt: now, CreatedBy: "s"},
	}
	for _, tk := range seed {
		require.NoError(t, d.Create(ctx, tk))
	}

	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: noopBacklogEngine{}}
	got, total, err := svc.GetOverdueTasks(ctx, Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}, &dto.TaskQuery{PageRequest: dto.PageRequest{Page: 1, PageSize: 2}})
	require.NoError(t, err)
	require.Len(t, got, 2, "第一页只返回 pageSize 条")
	require.EqualValues(t, 3, total, "total 应为全部超时任务数而非当页行数")
}

func TestGetOverdueTasks_EmptyTenant(t *testing.T) {
	d := overdueTestDB(t)
	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: noopBacklogEngine{}}
	if _, _, err := svc.GetOverdueTasks(context.Background(), Actor{}, nil); err == nil {
		t.Fatal("expected error for empty tenant")
	}
}

// TestScanOverdueTasks_AcrossTenants 跨租户巡检：只返回已过期的 active/pending 任务。
// 巡检限定 active 实例：挂起实例的任务即使过期也不进扫描集（超时自动办理不得
// 推进挂起流程）。
func TestScanOverdueTasks_AcrossTenants(t *testing.T) {
	d := overdueTestDB(t)
	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: noopBacklogEngine{}}
	ctx := context.Background()
	past := time.Now().Add(-2 * time.Hour)
	future := time.Now().Add(2 * time.Hour)

	now := time.Now()
	require.NoError(t, d.Query.WfInstance.WithContext(ctx).Create(&model.WfInstance{
		ID: "inst-od-a", ProcessID: "p", Name: "a", Status: "active", TenantID: "t1", CreatedBy: "sys", CreatedAt: now,
	}))
	require.NoError(t, d.Query.WfInstance.WithContext(ctx).Create(&model.WfInstance{
		ID: "inst-od-b", ProcessID: "p", Name: "b", Status: "active", TenantID: "t2", CreatedBy: "sys", CreatedAt: now,
	}))
	require.NoError(t, d.Query.WfInstance.WithContext(ctx).Create(&model.WfInstance{
		ID: "inst-od-sus", ProcessID: "p", Name: "sus", Status: "suspended", TenantID: "t1", CreatedBy: "sys", CreatedAt: now,
	}))

	instID := func(id string) *string { return &id }
	seed := func(id, tenant, status string, due *time.Time, assignee string, inst *string) {
		require.NoError(t, d.Create(ctx, &model.WfTask{
			ID: id, Status: status, TenantID: tenant, DueDate: due,
			Assignee: &assignee, Name: "t", TaskType: "user_task",
			ProcessInstanceID: inst,
			CreatedAt:         time.Now(), CreatedBy: "sys",
		}))
	}
	seed("od-1", "t1", string(enums.TaskStatusActive), &past, "u1", instID("inst-od-a"))
	seed("od-2", "t2", string(enums.TaskStatusPending), &past, "", instID("inst-od-b"))
	seed("od-3", "t1", string(enums.TaskStatusActive), &future, "u1", instID("inst-od-a"))  // 未到期
	seed("od-4", "t1", string(enums.TaskStatusCompleted), &past, "u1", instID("inst-od-a")) // 已完成
	seed("od-5", "t1", string(enums.TaskStatusActive), &past, "u1", instID("inst-od-sus"))  // 挂起实例：不巡检

	tasks, err := svc.ScanOverdueTasks(ctx, 100)
	require.NoError(t, err)
	ids := map[string]bool{}
	for _, tk := range tasks {
		ids[tk.ID] = true
	}
	require.True(t, ids["od-1"], "租户1 过期任务应命中")
	require.True(t, ids["od-2"], "租户2 过期任务应命中（跨租户）")
	require.False(t, ids["od-3"], "未到期任务不应命中")
	require.False(t, ids["od-4"], "已完成任务不应命中")
	require.False(t, ids["od-5"], "挂起实例的任务不应命中")
}

// TestScanOverdueTasks_TiesAcrossPages 会签父子任务的 due_date 完全相同：扫描按
// due_date 翻页取全时，并列行跨页顺序必须确定，否则翻页边界处漏行、漏掉的任务
// 要等下一轮巡检才被处理。
func TestScanOverdueTasks_TiesAcrossPages(t *testing.T) {
	d := overdueTestDB(t)
	svc := &TaskServiceImpl{taskDAO: d, workflowEngine: noopBacklogEngine{}}
	ctx := context.Background()
	now := time.Now()
	due := now.Add(-time.Hour)
	inst := "inst-od-ties"
	require.NoError(t, d.Query.WfInstance.WithContext(ctx).Create(&model.WfInstance{
		ID: inst, ProcessID: "p", Name: "ties", Status: "active", TenantID: "t1", CreatedBy: "sys", CreatedAt: now,
	}))
	instID := &inst
	const total = TaskFetchAllPageSize + 50 // 跨三页，第三页从并列组中间切开
	for i := 0; i < total; i++ {
		assignee := "u1"
		require.NoError(t, d.Create(ctx, &model.WfTask{
			ID: fmt.Sprintf("tie-%04d", i), Status: string(enums.TaskStatusActive), TenantID: "t1", DueDate: &due,
			Assignee: &assignee, Name: "t", TaskType: "userTask", TaskDefKey: "n",
			ProcessInstanceID: instID, CreatedAt: now, CreatedBy: "sys",
		}))
	}

	tasks, err := svc.ScanOverdueTasks(ctx, total)
	require.NoError(t, err)
	require.Len(t, tasks, total, "并列 due_date 跨页不得漏行或重复")
	for i, tk := range tasks {
		require.Equal(t, fmt.Sprintf("tie-%04d", i), tk.ID, "并列行按 id 升序稳定排列")
	}
}

func TestCurrentUserTaskTimeoutMeta(t *testing.T) {
	due := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	// 定义经 JSON 反序列化，数值是 float64，这里按同样形态构造
	policy := func(action string) map[string]interface{} {
		return map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": float64(60), "action": action}}
	}
	chain := &types.RuleChain{Metadata: types.RuleMetadata{Nodes: []*types.RuleNode{
		{Id: "autoReject", Type: "userTask", Configuration: policy("autoReject")},
		{Id: "legacy", Type: "userTask", Configuration: map[string]interface{}{
			"timeoutPolicy": map[string]interface{}{"action": "autoApprove"}}},
		{Id: "defaultRemind", Type: "userTask", Configuration: policy("")},
		{Id: "noPolicy", Type: "userTask", Configuration: map[string]interface{}{}},
	}}}
	task := func(nodeID string, hasDue bool) *model.WfTask {
		t := &model.WfTask{TaskDefKey: nodeID}
		if hasDue {
			t.DueDate = &due
		}
		return t
	}

	gotDue, action, minutes := currentUserTaskTimeoutMeta(task("autoReject", true), chain)
	require.Equal(t, &due, gotDue)
	require.Equal(t, TimeoutActionAutoReject, action)
	require.Equal(t, 60, minutes)

	_, action, minutes = currentUserTaskTimeoutMeta(task("legacy", true), chain)
	require.Equal(t, TimeoutActionAutoApprove, action, "存量 DSL 的旧键 timeoutPolicy 同样识别")
	require.Zero(t, minutes)

	_, action, _ = currentUserTaskTimeoutMeta(task("defaultRemind", true), chain)
	require.Equal(t, TimeoutActionRemind, action, "未填动作按缺省 remind")

	// 有截止时间但节点没配超时（仅人工设过到期时间）：巡检不处理，动作与时长为空
	_, action, minutes = currentUserTaskTimeoutMeta(task("noPolicy", true), chain)
	require.Empty(t, action)
	require.Zero(t, minutes)

	gotDue, action, minutes = currentUserTaskTimeoutMeta(task("autoReject", false), chain)
	require.Nil(t, gotDue, "无截止时间的任务三者皆空")
	require.Empty(t, action)
	require.Zero(t, minutes)

	gotDue, action, _ = currentUserTaskTimeoutMeta(task("autoReject", true), nil)
	require.Equal(t, &due, gotDue)
	require.Empty(t, action, "定义解析失败时只下发截止时间")
}

// 当前在办节点限时：在 active/pending 任务里取最早到期的一张，动作与时长随节点配置；
// 已结束的任务即使有截止时间也不参与。
func TestCurrentActivityTimeoutMeta(t *testing.T) {
	earlier := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	later := earlier.Add(time.Hour)
	chain := &types.RuleChain{Metadata: types.RuleMetadata{Nodes: []*types.RuleNode{
		{Id: "quick", Type: "userTask", Configuration: map[string]interface{}{
			"timeout": map[string]interface{}{"dueInMinutes": float64(30), "action": "autoReject"}}},
		{Id: "slow", Type: "userTask", Configuration: map[string]interface{}{
			"timeout": map[string]interface{}{"dueInMinutes": float64(120), "action": "autoApprove"}}},
	}}}
	active := func(nodeID string, status enums.TaskStatus, due *time.Time) *model.WfTask {
		return &model.WfTask{TaskDefKey: nodeID, Status: string(status), DueDate: due}
	}

	// 并行分支：slow 先建但 quick 到期更早，取 quick；completed 的更早到期不算
	tasks := []*model.WfTask{
		active("slow", enums.TaskStatusActive, &later),
		active("quick", enums.TaskStatusActive, &earlier),
		active("quick", enums.TaskStatusCompleted, &earlier),
		active("slow", enums.TaskStatusPending, nil),
	}
	due, action, minutes := currentActivityTimeoutMeta(tasks, chain)
	require.Equal(t, &earlier, due)
	require.Equal(t, TimeoutActionAutoReject, action)
	require.Equal(t, 30, minutes)

	// 待签收（pending）任务同样是在办任务
	due, action, _ = currentActivityTimeoutMeta([]*model.WfTask{active("slow", enums.TaskStatusPending, &later)}, chain)
	require.Equal(t, &later, due)
	require.Equal(t, TimeoutActionAutoApprove, action)

	due, action, minutes = currentActivityTimeoutMeta([]*model.WfTask{active("slow", enums.TaskStatusCompleted, &later)}, chain)
	require.Nil(t, due, "没有在办的有期限任务时三者皆空")
	require.Empty(t, action)
	require.Zero(t, minutes)
	due, _, _ = currentActivityTimeoutMeta(nil, chain)
	require.Nil(t, due)
}
