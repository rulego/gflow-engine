// 流程级 KPI 统计的聚合测试：sqlite 内存库走 DAO 全链路，覆盖窗口缺省与校验、
// 拒绝口径、子流程排除、会签父行口径、趋势双序列与分组游标分页。

package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func ptrI64(v int64) *int64          { return &v }
func strPtrP(s string) *string       { return &s }
func ptrTime(t time.Time) *time.Time { return &t }

func newProcessStatsTestDB(t *testing.T) *query.Query {
	t.Helper()
	dbName := fmt.Sprintf("file:pstat_%d?mode=memory&cache=shared&_busy_timeout=5000", time.Now().UnixNano())
	db := testdb.Open(t, dbName, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	t.Cleanup(func() {
		if sqlDB, e := db.DB(); e == nil {
			_ = sqlDB.Close()
		}
	})
	ddls := []string{
		`CREATE TABLE IF NOT EXISTS wf_process (
			id TEXT PRIMARY KEY, process_key TEXT NOT NULL, name TEXT NOT NULL,
			version INTEGER NOT NULL DEFAULT 1, category TEXT, description TEXT,
			definition_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL DEFAULT 'active',
			publish_time DATETIME, icon TEXT NOT NULL DEFAULT '', process_type TEXT NOT NULL DEFAULT 'main',
			tenant_id TEXT NOT NULL, created_by TEXT NOT NULL DEFAULT '',
			created_at DATETIME, updated_by TEXT, updated_at DATETIME, ext TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS wf_instance (
			id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT,
			name TEXT NOT NULL, status TEXT NOT NULL, variables TEXT,
			current_activity TEXT, priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT,
			tenant_id TEXT NOT NULL, created_by TEXT NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL, updated_by TEXT, updated_at DATETIME,
			end_reason TEXT, duration INTEGER, ended_at DATETIME,
			start_user_id TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS wf_hi_instance (
			id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT,
			name TEXT NOT NULL, status TEXT NOT NULL, variables TEXT,
			current_activity TEXT, priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT,
			tenant_id TEXT NOT NULL, created_by TEXT NOT NULL DEFAULT '',
			created_at DATETIME NOT NULL, updated_by TEXT, updated_at DATETIME,
			end_reason TEXT, duration INTEGER, ended_at DATETIME,
			start_user_id TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS wf_task (
			id TEXT PRIMARY KEY, process_instance_id TEXT, process_id TEXT, parent_id TEXT,
			task_def_key TEXT, name TEXT, task_type TEXT, description TEXT, status TEXT,
			assignee TEXT, owner TEXT, due_date DATETIME, priority INTEGER, form_key TEXT,
			variables TEXT, claimed_at DATETIME, sequence_order INTEGER, approval_type TEXT,
			approval_rule TEXT, delegate_from TEXT, delegate_reason TEXT, delegate_time DATETIME,
			ended_at DATETIME, comment TEXT, end_reason TEXT, duration INTEGER,
			tenant_id TEXT, created_by TEXT, created_at DATETIME, updated_by TEXT, updated_at DATETIME
		)`,
		`CREATE TABLE IF NOT EXISTS wf_hi_task (
			id TEXT PRIMARY KEY, process_instance_id TEXT, process_id TEXT, parent_id TEXT,
			task_def_key TEXT, name TEXT, task_type TEXT, description TEXT, status TEXT,
			assignee TEXT, owner TEXT, due_date DATETIME, priority INTEGER, form_key TEXT,
			variables TEXT, claimed_at DATETIME, sequence_order INTEGER, approval_type TEXT,
			approval_rule TEXT, delegate_from TEXT, delegate_reason TEXT, delegate_time DATETIME,
			ended_at DATETIME, comment TEXT, end_reason TEXT, duration INTEGER,
			prev_assignee TEXT, tenant_id TEXT, created_by TEXT,
			created_at DATETIME, updated_by TEXT, updated_at DATETIME
		)`,
	}
	testdb.CreateTables(t, db, ddls...)
	return query.Use(db)
}

// newProcessStatsService 组装被测服务：DAO 直连测试库，引擎只贡献 Clock。
func newProcessStatsService(t *testing.T, q *query.Query) *TaskServiceImpl {
	t.Helper()
	eng, err := NewWorkflowEngineBuilder().SetName("pstats-test").Build()
	require.NoError(t, err)
	return &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: eng,
	}
}

func seedPStatsInstance(t *testing.T, q *query.Query, inst *model.WfInstance) {
	t.Helper()
	if inst.TenantID == "" {
		inst.TenantID = "t1"
	}
	if inst.CreatedBy == "" {
		inst.CreatedBy = "u1"
	}
	if inst.Name == "" {
		inst.Name = "实例" + inst.ID
	}
	if inst.ProcessID == "" {
		inst.ProcessID = "proc-1"
	}
	if inst.CreatedAt.IsZero() {
		inst.CreatedAt = time.Now()
	}
	// 运行表放非终态（active/suspended/draft），终态归档到历史表。
	switch enums.InstanceStatus(inst.Status) {
	case enums.InstanceStatusActive, enums.InstanceStatusSuspended, enums.InstanceStatusDraft:
		require.NoError(t, q.WfInstance.WithContext(context.Background()).Create(inst))
	default:
		require.NoError(t, q.WfHiInstance.WithContext(context.Background()).Create(hiInstanceOf(inst)))
	}
}

// hiInstanceOf 运行实例字段复制到历史实例模型（两张表列同形，gen 类型不同）。
func hiInstanceOf(inst *model.WfInstance) *model.WfHiInstance {
	return &model.WfHiInstance{
		ID: inst.ID, ProcessID: inst.ProcessID, BusinessKey: inst.BusinessKey,
		Name: inst.Name, StartUserID: inst.StartUserID, Status: inst.Status,
		Variables: inst.Variables, CurrentActivity: inst.CurrentActivity,
		Priority: inst.Priority, ParentID: inst.ParentID, TenantID: inst.TenantID,
		CreatedBy: inst.CreatedBy, CreatedAt: inst.CreatedAt, EndReason: inst.EndReason,
		Duration: inst.Duration, EndedAt: inst.EndedAt,
	}
}

func seedPStatsTask(t *testing.T, q *query.Query, task *model.WfTask, history bool) {
	t.Helper()
	if task.TenantID == "" {
		task.TenantID = "t1"
	}
	if task.TaskType == "" {
		task.TaskType = constants.TaskTypeUserTask
	}
	if task.ApprovalType == "" {
		task.ApprovalType = "single"
	}
	if task.CreatedBy == "" {
		task.CreatedBy = "u1"
	}
	if task.CreatedAt.IsZero() {
		task.CreatedAt = time.Now()
	}
	if history {
		require.NoError(t, q.WfHiTask.WithContext(context.Background()).Create(hiTaskOf(task)))
	} else {
		require.NoError(t, q.WfTask.WithContext(context.Background()).Create(task))
	}
}

// hiTaskOf 运行任务字段复制到历史任务模型（两张表列同形，gen 类型不同）。
func hiTaskOf(task *model.WfTask) *model.WfHiTask {
	return &model.WfHiTask{
		ID: task.ID, ProcessInstanceID: task.ProcessInstanceID, ProcessID: task.ProcessID,
		TaskDefKey: strPtrP(task.TaskDefKey), TaskType: task.TaskType, Name: task.Name,
		ParentID: task.ParentID, Status: task.Status, Assignee: task.Assignee,
		Owner: task.Owner, DueDate: task.DueDate, Priority: task.Priority,
		SequenceOrder: task.SequenceOrder, ApprovalType: task.ApprovalType,
		EndedAt: task.EndedAt, EndReason: task.EndReason, Duration: task.Duration,
		TenantID: task.TenantID, CreatedBy: task.CreatedBy, CreatedAt: task.CreatedAt,
	}
}

func TestProcessStatsIsRejected(t *testing.T) {
	terminated := string(enums.InstanceStatusTerminated)
	cancelled := string(enums.InstanceStatusCancelled)
	assert.True(t, processStatsIsRejected(terminated, "rejected:与预算不符"))
	assert.True(t, processStatsIsRejected(terminated, "审批拒绝：终止流程"))
	assert.True(t, processStatsIsRejected(cancelled, "rejected:撤回作废"))
	// 撤回/作废/强制完成/失败都不计拒绝
	assert.False(t, processStatsIsRejected(cancelled, "申请人撤回：放弃修改"))
	assert.False(t, processStatsIsRejected(terminated, "流程实例被终止"))
	assert.False(t, processStatsIsRejected(terminated, "审批退回作废：approved"))
	assert.False(t, processStatsIsRejected(string(enums.InstanceStatusFailed), "rejected:执行失败"))
	// 归一化不到机器码的自由文本保守不计
	assert.False(t, processStatsIsRejected(terminated, "客户自己写的原因"))
	assert.False(t, processStatsIsRejected(terminated, ""))
}

func TestProcessStatsNormalizeWindow(t *testing.T) {
	now := time.Date(2026, 12, 28, 18, 0, 0, 0, time.Local)

	// 缺省回看 30 天
	w, err := processStatsNormalizeWindow(nil, nil, now)
	require.NoError(t, err)
	assert.Equal(t, now.Add(-ProcessStatsDefaultWindow), w.From)
	assert.Equal(t, now, w.To)

	// 只给上限时同样回看 30 天
	to := now.Add(-48 * time.Hour)
	w, err = processStatsNormalizeWindow(nil, &to, now)
	require.NoError(t, err)
	assert.Equal(t, to.Add(-ProcessStatsDefaultWindow), w.From)
	assert.Equal(t, to, w.To)

	// 逆序与超上限报错
	_, err = processStatsNormalizeWindow(&now, &to, now)
	assert.ErrorIs(t, err, ErrValidation)
	from := now.Add(-2 * ProcessStatsMaxWindow)
	_, err = processStatsNormalizeWindow(&from, &now, now)
	assert.ErrorIs(t, err, ErrValidation)
}

func TestProcessStatsOverview(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	now := time.Now()

	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-done", Status: string(enums.InstanceStatusCompleted), Duration: ptrI64(3600_000), EndReason: strPtrP("approved"), CreatedAt: now.Add(-48 * time.Hour), EndedAt: ptrTime(now.Add(-47 * time.Hour))})
	// 新格式与旧中文前缀的拒绝都计入
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-rej", Status: string(enums.InstanceStatusTerminated), EndReason: strPtrP("rejected:超预算"), CreatedAt: now.Add(-40 * time.Hour), EndedAt: ptrTime(now.Add(-39 * time.Hour))})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-rej-legacy", Status: string(enums.InstanceStatusTerminated), EndReason: strPtrP("审批拒绝：金额不符"), CreatedAt: now.Add(-30 * time.Hour), EndedAt: ptrTime(now.Add(-29 * time.Hour))})
	// 撤回与在途：进总量，不进拒绝率分母
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-cancel", Status: string(enums.InstanceStatusCancelled), EndReason: strPtrP("申请人撤回：放弃修改"), CreatedAt: now.Add(-20 * time.Hour), EndedAt: ptrTime(now.Add(-19 * time.Hour))})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-active", Status: string(enums.InstanceStatusActive), CreatedAt: now.Add(-2 * time.Hour)})
	// 已挂起仍属在途：冻结而非结束
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-susp", Status: string(enums.InstanceStatusSuspended), CreatedAt: now.Add(-3 * time.Hour)})
	// 窗口外的发起不计
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-old", Status: string(enums.InstanceStatusCompleted), Duration: ptrI64(1000), CreatedAt: now.Add(-90 * 24 * time.Hour), EndedAt: ptrTime(now.Add(-89 * 24 * time.Hour))})
	// 子流程：纵然在窗口内也不进口径
	seedPStatsInstance(t, q, &model.WfInstance{ID: "i-sub", Status: string(enums.InstanceStatusCompleted), Duration: ptrI64(5000), ParentID: strPtrP("i-done"), CreatedAt: now.Add(-30 * time.Hour), EndedAt: ptrTime(now.Add(-29 * time.Hour))})

	// 逾期任务：已签收两张、候选池一张；会签子任务不剥会双计，这里剥
	seedPStatsTask(t, q, &model.WfTask{ID: "t-od-1", ProcessInstanceID: strPtrP("i-active"), ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusActive), Assignee: strPtrP("u1"), DueDate: ptrTime(now.Add(-1 * time.Hour)), CreatedAt: now.Add(-25 * time.Hour)}, false)
	seedPStatsTask(t, q, &model.WfTask{ID: "t-od-2", ProcessInstanceID: strPtrP("i-active"), ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusDelegated), Assignee: strPtrP("u2"), Owner: strPtrP("u1"), DueDate: ptrTime(now.Add(-2 * time.Hour)), CreatedAt: now.Add(-26 * time.Hour)}, false)
	seedPStatsTask(t, q, &model.WfTask{ID: "t-pd", ProcessInstanceID: strPtrP("i-active"), ProcessID: "proc-1", TaskDefKey: "n2", Status: string(enums.TaskStatusPending), DueDate: ptrTime(now.Add(-30 * time.Minute)), CreatedAt: now.Add(-24 * time.Hour)}, false)
	seedPStatsTask(t, q, &model.WfTask{ID: "t-future", ProcessInstanceID: strPtrP("i-active"), ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusActive), Assignee: strPtrP("u1"), DueDate: ptrTime(now.Add(time.Hour)), CreatedAt: now.Add(-time.Hour)}, false)
	seedPStatsTask(t, q, &model.WfTask{ID: "t-child-od", ProcessInstanceID: strPtrP("i-active"), ProcessID: "proc-1", TaskDefKey: "n1", ParentID: strPtrP("t-od-1"), Status: string(enums.TaskStatusActive), Assignee: strPtrP("u3"), DueDate: ptrTime(now.Add(-1 * time.Hour)), CreatedAt: now.Add(-25 * time.Hour)}, false)

	// 任务级耗时：single 一条 1000ms、会签父行 3000ms + 子行 999ms（剥）、抄送行（剥）
	seedPStatsTask(t, q, &model.WfTask{ID: "ht-single", ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusCompleted), ApprovalType: "single", Assignee: strPtrP("u1"), Duration: ptrI64(1000), CreatedAt: now.Add(-24 * time.Hour), EndedAt: ptrTime(now.Add(-23 * time.Hour))}, true)
	seedPStatsTask(t, q, &model.WfTask{ID: "ht-vote-p", ProcessID: "proc-1", TaskDefKey: "n2", Status: string(enums.TaskStatusCompleted), ApprovalType: "vote", Assignee: strPtrP("u1"), Duration: ptrI64(3000), CreatedAt: now.Add(-24 * time.Hour), EndedAt: ptrTime(now.Add(-23 * time.Hour))}, true)
	seedPStatsTask(t, q, &model.WfTask{ID: "ht-vote-c", ProcessID: "proc-1", TaskDefKey: "n2", ParentID: strPtrP("ht-vote-p"), Status: string(enums.TaskStatusCompleted), ApprovalType: "vote", Assignee: strPtrP("u2"), Duration: ptrI64(999), CreatedAt: now.Add(-24 * time.Hour), EndedAt: ptrTime(now.Add(-23 * time.Hour))}, true)
	seedPStatsTask(t, q, &model.WfTask{ID: "ht-cc", ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusCompleted), ApprovalType: "cc", Assignee: strPtrP("u2"), Duration: ptrI64(50), CreatedAt: now.Add(-24 * time.Hour)}, true)

	ov, err := s.GetProcessStatsOverview(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsQuery{})
	require.NoError(t, err)

	assert.Equal(t, int64(6), ov.TotalInstances, "总量=窗口内根实例（草稿/子流程/窗口外除外）")
	assert.Equal(t, int64(1), ov.CompletedInstances)
	assert.Equal(t, int64(2), ov.RejectedInstances)
	assert.InDelta(t, float64(2)/3*100, ov.RejectionRate, 0.01)
	assert.Equal(t, int64(3600_000), ov.AvgDurationMs)
	assert.Equal(t, int64(2), ov.ActiveInstances, "在途含运行中与已挂起")
	assert.Equal(t, int64(2), ov.OverdueTasks)
	assert.Equal(t, int64(1), ov.PendingOverdueTasks)
	assert.Equal(t, int64(2000), ov.AvgTaskDurationMs, "会签按父行、剥子任务与抄送")
	assert.Equal(t, int64(1000), ov.AvgSingleTaskMs)
	assert.Equal(t, int64(3000), ov.AvgCountersignMs)

	// 空租户拒绝
	_, err = s.GetProcessStatsOverview(ctx, Actor{UserID: "admin"}, nil)
	assert.Error(t, err)
}

func TestProcessStatsTrend(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	// 固定窗口：12-01 00:00 ~ 12-04 00:00（本地时区）
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	to := time.Date(2026, 12, 4, 0, 0, 0, 0, time.Local)

	day := func(d int, h int) time.Time {
		return time.Date(2026, 12, d, h, 0, 0, 0, time.Local)
	}
	// 12-01 发起 2 单（1 单当日办结）
	seedPStatsInstance(t, q, &model.WfInstance{ID: "tr-1", Status: string(enums.InstanceStatusCompleted), CreatedAt: day(1, 9), EndedAt: ptrTime(day(1, 15))})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "tr-2", Status: string(enums.InstanceStatusActive), CreatedAt: day(1, 10)})
	// 12-02 发起 1 单，12-03 终止（拒绝）：不进办结序列
	seedPStatsInstance(t, q, &model.WfInstance{ID: "tr-3", Status: string(enums.InstanceStatusTerminated), EndReason: strPtrP("rejected:不符"), CreatedAt: day(2, 9), EndedAt: ptrTime(day(3, 10))})
	// 窗口前发起、窗口内办结：只进办结序列
	seedPStatsInstance(t, q, &model.WfInstance{ID: "tr-4", Status: string(enums.InstanceStatusCompleted), CreatedAt: day(28, 9), EndedAt: ptrTime(day(2, 16))})
	// 撤回（cancelled）不进办结序列：办结只认 completed，与总览/分组同口径
	seedPStatsInstance(t, q, &model.WfInstance{ID: "tr-5", Status: string(enums.InstanceStatusCancelled), CreatedAt: day(3, 8), EndedAt: ptrTime(day(3, 9))})

	tr, err := s.GetProcessStatsTrend(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsTrendQuery{From: &from, To: &to, Bucket: ProcessStatsBucketDay})
	require.NoError(t, err)
	assert.Equal(t, ProcessStatsBucketDay, tr.Bucket)
	// 窗口闭区间：终点 12-04 00:00 自成一桶，空桶补零
	require.Len(t, tr.Rows, 4)

	assert.Equal(t, "2026-12-01", tr.Rows[0].Time)
	assert.Equal(t, int64(2), tr.Rows[0].Started)
	assert.Equal(t, int64(1), tr.Rows[0].Completed)
	assert.Equal(t, int64(1), tr.Rows[1].Started, "12-02")
	assert.Equal(t, int64(1), tr.Rows[1].Completed, "窗口前发起、12-02 办结的单")
	assert.Equal(t, int64(1), tr.Rows[2].Started, "12-03 发起：撤回单")
	assert.Equal(t, int64(0), tr.Rows[2].Completed, "12-03 拒绝单+撤回单均不计办结")
	assert.Equal(t, "2026-12-04", tr.Rows[3].Time)
	assert.Equal(t, int64(0), tr.Rows[3].Started)
	assert.Equal(t, int64(0), tr.Rows[3].Completed)

	// 缺省桶=day、非法桶报错
	tr, err = s.GetProcessStatsTrend(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsTrendQuery{From: &from, To: &to})
	require.NoError(t, err)
	assert.Equal(t, ProcessStatsBucketDay, tr.Bucket)
	_, err = s.GetProcessStatsTrend(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsTrendQuery{From: &from, To: &to, Bucket: "year"})
	assert.ErrorIs(t, err, ErrValidation)
}

func TestProcessStatsBucketKeyUsesClockLocation(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	// 实例时刻为 UTC 2026-11-30 16:30（上海 12-01 00:30）；桶键必须按引擎时区
	// loc（上海）归并为 12-01，不能按时刻自带时区（UTC→11-30）落到 11-30。
	acc := &processStatsInstanceAcc{startedBkt: map[string]int64{}, bucket: ProcessStatsBucketDay, loc: shanghai}
	inst := &model.WfInstance{
		ID: "i-tz", ProcessID: "proc-1", Name: "tz",
		Status:    string(enums.InstanceStatusActive),
		CreatedAt: time.Date(2026, 11, 30, 16, 30, 0, 0, time.UTC),
	}
	acc.feed(inst)
	assert.Equal(t, int64(1), acc.startedBkt["2026-12-01"])
	assert.Empty(t, acc.startedBkt["2026-11-30"])
}

func TestProcessStatsTrendWeekBucketUsesMonday(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	// 2026-12-01 是周二；窗口按周桶补齐从当周周一起
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	to := time.Date(2026, 12, 15, 0, 0, 0, 0, time.Local)
	at := func(day, hour int) time.Time {
		return time.Date(2026, 12, day, hour, 0, 0, 0, time.Local)
	}
	// 周二 + 周日发起都落 11-30（周一）桶；下周周二发起落 12-07 桶
	seedPStatsInstance(t, q, &model.WfInstance{ID: "wk-1", Status: string(enums.InstanceStatusActive), CreatedAt: at(1, 9)})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "wk-2", Status: string(enums.InstanceStatusActive), CreatedAt: at(6, 9)})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "wk-3", Status: string(enums.InstanceStatusActive), CreatedAt: at(8, 9)})
	// 办结落桶同样按周一归并：周三办结归到 12-07 桶
	seedPStatsInstance(t, q, &model.WfInstance{ID: "wk-4", Status: string(enums.InstanceStatusCompleted), CreatedAt: at(1, 8), EndedAt: ptrTime(at(9, 10))})

	tr, err := s.GetProcessStatsTrend(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsTrendQuery{From: &from, To: &to, Bucket: ProcessStatsBucketWeek})
	require.NoError(t, err)
	require.True(t, len(tr.Rows) >= 2)
	assert.Equal(t, "2026-11-30", tr.Rows[0].Time, "周桶键取所在周周一")
	assert.Equal(t, int64(3), tr.Rows[0].Started, "周二与周日发起都归入周一桶")
	assert.Equal(t, "2026-12-07", tr.Rows[1].Time)
	assert.Equal(t, int64(1), tr.Rows[1].Started)
	assert.Equal(t, int64(1), tr.Rows[1].Completed, "周三办结归入所在周周一桶")
}

func TestProcessStatsGroup(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	now := time.Now()
	from := now.Add(-72 * time.Hour)
	to := now.Add(-time.Hour)

	seedPStatsInstance(t, q, &model.WfInstance{ID: "g-1", ProcessID: "proc-1", Status: string(enums.InstanceStatusCompleted), CreatedAt: from.Add(time.Hour), EndedAt: ptrTime(from.Add(2 * time.Hour))})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "g-2", ProcessID: "proc-2", Status: string(enums.InstanceStatusTerminated), EndReason: strPtrP("rejected:不符"), CreatedAt: from.Add(time.Hour), EndedAt: ptrTime(from.Add(2 * time.Hour))})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "g-3", ProcessID: "proc-1", Status: string(enums.InstanceStatusActive), CreatedAt: from.Add(2 * time.Hour)})
	require.NoError(t, q.WfProcess.WithContext(ctx).Create(&model.WfProcess{ID: "proc-1", ProcessKey: "leave", Name: "请假", TenantID: "t1", CreatedBy: "u1", CreatedAt: now}))
	require.NoError(t, q.WfProcess.WithContext(ctx).Create(&model.WfProcess{ID: "proc-2", ProcessKey: "expense", Name: "报销", TenantID: "t1", CreatedBy: "u1", CreatedAt: now}))

	admin := Actor{UserID: "admin", TenantID: "t1"}

	// process 维度：名称回填 + 拒绝率
	gr, err := s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupProcess})
	require.NoError(t, err)
	require.Len(t, gr.Rows, 2)
	byProc := map[string]ProcessStatsGroupRow{}
	for _, r := range gr.Rows {
		byProc[r.Key] = r
	}
	assert.Equal(t, "请假", byProc["proc-1"].Name)
	assert.Equal(t, int64(2), byProc["proc-1"].Total)
	assert.Equal(t, int64(1), byProc["proc-2"].Rejected)
	assert.InDelta(t, 100.0, byProc["proc-2"].RejectionRate, 0.01)

	// approver 维度：经手均耗时 + 在办数
	seedPStatsTask(t, q, &model.WfTask{ID: "ga-1", ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusCompleted), Assignee: strPtrP("u1"), Duration: ptrI64(1000), CreatedAt: from.Add(time.Hour)}, true)
	seedPStatsTask(t, q, &model.WfTask{ID: "ga-2", ProcessID: "proc-1", TaskDefKey: "n1", Status: string(enums.TaskStatusCompleted), Assignee: strPtrP("u1"), Duration: ptrI64(3000), CreatedAt: from.Add(time.Hour)}, true)
	seedPStatsTask(t, q, &model.WfTask{ID: "ga-3", ProcessID: "proc-1", TaskDefKey: "n2", Status: string(enums.TaskStatusActive), Assignee: strPtrP("u2"), CreatedAt: now.Add(-2 * time.Hour)}, false)
	gr, err = s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupApprover})
	require.NoError(t, err)
	require.Len(t, gr.Rows, 2)
	byUser := map[string]ProcessStatsGroupRow{}
	for _, r := range gr.Rows {
		byUser[r.Key] = r
	}
	assert.Equal(t, int64(2), byUser["u1"].HandledCount)
	assert.Equal(t, int64(2000), byUser["u1"].AvgDurationMs)
	assert.Equal(t, int64(1), byUser["u2"].ActiveCount)

	// stuckNode 维度：候选池待签收也计入，均停留按 now-created_at
	seedPStatsTask(t, q, &model.WfTask{ID: "gs-1", ProcessID: "proc-1", TaskDefKey: "n3", Name: "复核", Status: string(enums.TaskStatusPending), CreatedAt: now.Add(-3 * time.Hour)}, false)
	seedPStatsTask(t, q, &model.WfTask{ID: "gs-2", ProcessID: "proc-1", TaskDefKey: "n3", Name: "复核", Status: string(enums.TaskStatusPending), CreatedAt: now.Add(-1 * time.Hour)}, false)
	gr, err = s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{GroupKey: ProcessStatsGroupStuckNode})
	require.NoError(t, err)
	require.Len(t, gr.Rows, 2)
	byNode := map[string]ProcessStatsGroupRow{}
	for _, r := range gr.Rows {
		byNode[r.Key] = r
	}
	assert.Equal(t, int64(2), byNode["n3"].Count)
	assert.Equal(t, "复核", byNode["n3"].Name)
	assert.InDelta(t, float64((2*time.Hour)/time.Millisecond), float64(byNode["n3"].AvgDwellMs), 2000, "停留 3h+1h，均值 2h（毫秒）")
	assert.Equal(t, int64(1), byNode["n2"].Count)

	// status 维度 + 游标翻页：limit=1 逐页取完且不重不漏
	gr, err = s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupStatus, Limit: 1})
	require.NoError(t, err)
	require.Len(t, gr.Rows, 1)
	assert.NotEmpty(t, gr.NextCursor)
	seen := map[string]int64{gr.Rows[0].Key: gr.Rows[0].Count}
	pages := 1
	for gr.NextCursor != "" && pages < 10 {
		gr, err = s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupStatus, Limit: 1, Cursor: gr.NextCursor})
		require.NoError(t, err)
		require.Len(t, gr.Rows, 1)
		seen[gr.Rows[0].Key] = gr.Rows[0].Count
		pages++
	}
	assert.Equal(t, int64(1), seen[string(enums.InstanceStatusCompleted)])
	assert.Equal(t, int64(1), seen[string(enums.InstanceStatusTerminated)])
	assert.Equal(t, int64(1), seen[string(enums.InstanceStatusActive)])

	// 非法维度拒绝
	_, err = s.GetProcessStatsGroup(ctx, admin, &ProcessStatsGroupQuery{GroupKey: "owner"})
	assert.ErrorIs(t, err, ErrValidation)
}

func TestProcessStatsTenantIsolation(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	now := time.Now()
	seedPStatsInstance(t, q, &model.WfInstance{ID: "iso-1", TenantID: "t1", Status: string(enums.InstanceStatusCompleted), CreatedAt: now.Add(-time.Hour)})
	seedPStatsInstance(t, q, &model.WfInstance{ID: "iso-2", TenantID: "t2", Status: string(enums.InstanceStatusCompleted), CreatedAt: now.Add(-time.Hour)})

	ov, err := s.GetProcessStatsOverview(ctx, Actor{UserID: "admin", TenantID: "t1"}, &ProcessStatsQuery{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), ov.TotalInstances, "租户硬过滤：看不到他租实例")

	tr, err := s.GetProcessStatsTrend(ctx, Actor{UserID: "admin", TenantID: "t2"}, &ProcessStatsTrendQuery{})
	require.NoError(t, err)
	var started int64
	for _, r := range tr.Rows {
		started += r.Started
	}
	assert.Equal(t, int64(1), started)
}

// 跨分片与跨批游标：数据量超过分片目标（2500 行）触发切分、片内超过批大小
// （1000 行）触发多批 keyset，且 created_at 与 id 顺序交错、同刻并列成组，
// 覆盖 (窗口列, id) 游标的全部边界（不丢行、不重复、不死循环）。
func TestProcessStatsIterationCrossesChunksAndBatches(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	const total = 2605
	const durMs int64 = 60_000
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	rejected := 0
	for i := 0; i < total; i++ {
		created := base.Add(time.Duration((i*37)%260) * time.Hour)
		ended := created.Add(2 * time.Hour)
		status := string(enums.InstanceStatusCompleted)
		reason := "approved"
		if i%50 == 0 {
			status = string(enums.InstanceStatusTerminated)
			reason = constants.EndReasonCodeRejected + ": 批量样本"
			rejected++
		}
		seedPStatsInstance(t, q, &model.WfInstance{
			ID: fmt.Sprintf("bs-i-%05d", i), ProcessID: "proc-batch", Status: status,
			StartUserID: "u1", CreatedAt: created, EndedAt: &ended,
			Duration: ptrI64(durMs), EndReason: &reason,
		})
		assignee := fmt.Sprintf("ap-%02d", i%7)
		seedPStatsTask(t, q, &model.WfTask{
			ID: fmt.Sprintf("bs-t-%05d", i), ProcessID: "proc-batch", TaskDefKey: "node1",
			Name: "审批", Status: string(enums.TaskStatusCompleted), ApprovalType: "single",
			Assignee: &assignee, CreatedAt: created, EndedAt: &ended, Duration: ptrI64(durMs),
		}, true)
	}
	actor := Actor{UserID: "admin", TenantID: "t1"}
	from, to := base.Add(-time.Hour), base.Add(300*time.Hour)

	ov, err := s.GetProcessStatsOverview(ctx, actor, &ProcessStatsQuery{From: &from, To: &to})
	require.NoError(t, err)
	assert.Equal(t, int64(total), ov.TotalInstances)
	assert.Equal(t, int64(total-rejected), ov.CompletedInstances)
	assert.Equal(t, int64(rejected), ov.RejectedInstances)
	assert.Equal(t, durMs, ov.AvgDurationMs)
	assert.Equal(t, durMs, ov.AvgTaskDurationMs)

	tr, err := s.GetProcessStatsTrend(ctx, actor, &ProcessStatsTrendQuery{From: &from, To: &to, Bucket: ProcessStatsBucketDay})
	require.NoError(t, err)
	var started, completed int64
	for _, r := range tr.Rows {
		started += r.Started
		completed += r.Completed
	}
	assert.Equal(t, int64(total), started)
	assert.Equal(t, int64(total-rejected), completed, "办结趋势与总览/分组同口径，仅 completed 计入")

	gr, err := s.GetProcessStatsGroup(ctx, actor, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupProcess, Limit: 20})
	require.NoError(t, err)
	require.Len(t, gr.Rows, 1)
	assert.Equal(t, int64(total), gr.Rows[0].Total)
	assert.Equal(t, int64(total-rejected), gr.Rows[0].Completed)
	assert.Equal(t, int64(rejected), gr.Rows[0].Rejected)

	ap, err := s.GetProcessStatsGroup(ctx, actor, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupApprover, Limit: 100})
	require.NoError(t, err)
	var handled int64
	for _, r := range ap.Rows {
		handled += r.HandledCount
	}
	assert.Equal(t, int64(total), handled)
}

// 分片边界重叠：相邻分片在切分时刻闭区间重合，恰好落在切分时刻的行只能
// 处理一次（跨片游标延续精确去重）；数据量越过分片目标触发真实切分。
func TestProcessStatsChunkBoundaryRowsNotDoubleCounted(t *testing.T) {
	q := newProcessStatsTestDB(t)
	s := newProcessStatsService(t, q)
	ctx := context.Background()
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	to := from.Add(4 * time.Hour)
	const perStamp = 4500
	stamps := []time.Time{from.Add(1 * time.Hour), from.Add(2 * time.Hour)}
	idx := 0
	for _, ts := range stamps {
		for j := 0; j < perStamp; j++ {
			ended := ts.Add(time.Hour)
			seedPStatsInstance(t, q, &model.WfInstance{
				ID: fmt.Sprintf("bd-i-%05d", idx), ProcessID: "proc-bd", Status: string(enums.InstanceStatusCompleted),
				StartUserID: "u1", CreatedAt: ts, EndedAt: &ended, Duration: ptrI64(1000),
			})
			seedPStatsTask(t, q, &model.WfTask{
				ID: fmt.Sprintf("bd-t-%05d", idx), ProcessID: "proc-bd", TaskDefKey: "node1", Name: "审批",
				Status: string(enums.TaskStatusCompleted), ApprovalType: "single", Assignee: strPtrP("u1"),
				CreatedAt: ts, EndedAt: &ended, Duration: ptrI64(1000),
			}, true)
			idx++
		}
	}
	actor := Actor{UserID: "admin", TenantID: "t1"}
	total := perStamp * len(stamps)
	ov, err := s.GetProcessStatsOverview(ctx, actor, &ProcessStatsQuery{From: &from, To: &to})
	require.NoError(t, err)
	assert.Equal(t, int64(total), ov.TotalInstances)
	assert.Equal(t, int64(total), ov.CompletedInstances)
	assert.Equal(t, int64(1000), ov.AvgTaskDurationMs)
	ap, err := s.GetProcessStatsGroup(ctx, actor, &ProcessStatsGroupQuery{From: &from, To: &to, GroupKey: ProcessStatsGroupApprover, Limit: 100})
	require.NoError(t, err)
	var handled int64
	for _, r := range ap.Rows {
		handled += r.HandledCount
	}
	assert.Equal(t, int64(total), handled)
}
