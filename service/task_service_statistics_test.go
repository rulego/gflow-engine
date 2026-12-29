package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/stretchr/testify/require"
)

func statStrPtr(s string) *string        { return &s }
func statIntPtr(i int64) *int64          { return &i }
func statTimePtr(t time.Time) *time.Time { return &t }

func TestWeekStartOf_MondayStart(t *testing.T) {
	cst := time.FixedZone("CST", 8*3600)
	monday := time.Date(2026, 12, 28, 0, 0, 0, 0, cst)
	cases := []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{name: "monday morning", now: time.Date(2026, 12, 28, 9, 30, 0, 0, cst), want: monday},
		{name: "wednesday night", now: time.Date(2026, 12, 30, 23, 59, 59, 0, cst), want: monday},
		{name: "sunday belongs to previous week", now: time.Date(2027, 1, 3, 18, 0, 0, 0, cst), want: monday},
		{name: "monday midnight keeps day", now: monday, want: monday},
	}
	for _, c := range cases {
		got := weekStartOf(c.now)
		if !got.Equal(c.want) {
			t.Errorf("%s: weekStartOf(%v) = %v, want %v", c.name, c.now, got, c.want)
		}
		if got.Location() != cst {
			t.Errorf("%s: location = %v, want %v", c.name, got.Location(), cst)
		}
	}
}

func TestClampSub(t *testing.T) {
	cases := []struct{ a, b, want int64 }{
		{10, 3, 7},
		{3, 10, 0},
		{5, 5, 0},
		{0, 0, 0},
	}
	for _, c := range cases {
		if got := clampSub(c.a, c.b); got != c.want {
			t.Errorf("clampSub(%d,%d)=%d want %d", c.a, c.b, got, c.want)
		}
	}
}

// seedStatTask 造一条已完成任务（运行表或历史表由 history 决定）。
func seedStatTask(t *testing.T, q *query.Query, history bool, tk *model.WfHiTask) {
	t.Helper()
	if tk.Status == "" {
		tk.Status = "completed"
	}
	if tk.ApprovalType == "" {
		tk.ApprovalType = "single"
	}
	if tk.Name == "" {
		tk.Name = "审批"
	}
	if history {
		require.NoError(t, q.WfHiTask.WithContext(context.Background()).Create(tk))
		return
	}
	require.NoError(t, q.WfTask.WithContext(context.Background()).Create(&model.WfTask{
		ID: tk.ID, ProcessInstanceID: tk.ProcessInstanceID, ProcessID: tk.ProcessID,
		Name: tk.Name, TaskType: tk.TaskType, Status: tk.Status, Assignee: tk.Assignee,
		DueDate: tk.DueDate, ApprovalType: tk.ApprovalType, EndedAt: tk.EndedAt,
		EndReason: tk.EndReason, Duration: tk.Duration, TenantID: tk.TenantID,
		CreatedBy: tk.CreatedBy, CreatedAt: tk.CreatedAt,
	}))
}

// SQL 聚合与逐行内存聚合口径一致：时长均值/极值、超时、拒绝/通过、CC 排除。
func TestUserCompletedAggregate_ParityWithRows(t *testing.T) {
	q := newProcessStatsTestDB(t)
	// base 取 UTC 零点：完成时刻刻意跨两个自然日，且对 UTC 与 +08 两种 DB 会话时区
	// 都形成 4/1 与 1/4 的分布（达梦会话时区 +08，TO_CHAR 会按会话时区折算）。
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	u, other := "u1", "u2"
	pid := func(s string) *string { return &s }
	taskType := "user_task"
	dueEarly := base.Add(-time.Hour)

	tasks := []*model.WfHiTask{
		// 运行表 2 条：通过 + 拒绝（超时）
		{ID: "t1", ProcessInstanceID: pid("i1"), ProcessID: "p1", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(1000), EndedAt: statTimePtr(base.Add(10 * time.Hour)), CreatedAt: base},
		{ID: "t2", ProcessInstanceID: pid("i2"), ProcessID: "p2", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("rejected"), Duration: statIntPtr(3000), DueDate: &dueEarly, EndedAt: statTimePtr(base.Add(17 * time.Hour)), CreatedAt: base},
		// 历史表 5 条：withdrawn、无 duration、duration=0、CC、他人
		{ID: "h1", ProcessInstanceID: pid("i3"), ProcessID: "p1", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("withdrawn"), Duration: statIntPtr(2000), EndedAt: statTimePtr(base.Add(18 * time.Hour)), CreatedAt: base},
		{ID: "h2", ProcessInstanceID: pid("i4"), ProcessID: "p2", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: nil, DueDate: statTimePtr(base.Add(20 * time.Hour)), EndedAt: statTimePtr(base.Add(19 * time.Hour)), CreatedAt: base},
		{ID: "h3", ProcessInstanceID: pid("i5"), ProcessID: "p2", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("rejected"), Duration: statIntPtr(0), EndedAt: statTimePtr(base.Add(26 * time.Hour)), CreatedAt: base},
		{ID: "h-cc", ProcessInstanceID: pid("i6"), ProcessID: "p1", TaskType: taskType, Assignee: &u, TenantID: "t1", ApprovalType: "cc", EndReason: statStrPtr("cc"), Duration: statIntPtr(9000), EndedAt: statTimePtr(base.Add(25 * time.Hour)), CreatedAt: base},
		{ID: "h-other", ProcessInstanceID: pid("i7"), ProcessID: "p1", TaskType: taskType, Assignee: &other, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(9000), EndedAt: statTimePtr(base.Add(24 * time.Hour)), CreatedAt: base},
	}
	for _, tk := range tasks {
		history := tk.ID[0] == 'h'
		seedStatTask(t, q, history, tk)
	}

	from, to := base.Add(9*time.Hour), base.Add(27*time.Hour)
	rt := dao.NewTaskDAOWithQuery(q)
	hi := dao.NewHiTaskDAOWithQuery(q)
	rtAgg, err := rt.AggregateUserCompleted(context.Background(), "t1", u, &from, &to, true)
	require.NoError(t, err)
	hiAgg, err := hi.AggregateUserCompleted(context.Background(), "t1", u, &from, &to, true)
	require.NoError(t, err)
	agg := mergeUserCompletedAggregate(rtAgg, hiAgg)

	// 期望（排除 CC 与未完成）：t1,t2,h1,h2,h3 共 5 条
	require.Equal(t, int64(5), agg.Total)
	require.Equal(t, int64(2), agg.Approved) // t1, h2
	require.Equal(t, int64(2), agg.Rejected) // t2, h3
	require.Equal(t, int64(1), agg.Overtime) // t2 due=base-1h, ended=base+17h
	require.Equal(t, int64(3), agg.DurationCnt)
	require.Equal(t, int64(6000), agg.DurationSum) // 1000+3000+2000
	require.Equal(t, int64(1000), agg.DurationMin)
	require.Equal(t, int64(3000), agg.DurationMax)

	// 不排除 CC 时总数 +1、时长 +9000（月度卡片口径）
	rtNoCC, err := rt.AggregateUserCompleted(context.Background(), "t1", u, &from, &to, false)
	require.NoError(t, err)
	hiNoCC, err := hi.AggregateUserCompleted(context.Background(), "t1", u, &from, &to, false)
	require.NoError(t, err)
	all := mergeUserCompletedAggregate(rtNoCC, hiNoCC)
	require.Equal(t, int64(6), all.Total) // 含 CC 行；他人 assignee 的行仍被过滤
	require.Equal(t, int64(15000), all.DurationSum)

	// 时间窗裁剪：只取 18 点及之后的历史行（h1,h2,h3,h-cc 共 4 条，排除 CC 后 3 条）
	from2 := base.Add(18 * time.Hour)
	rtAgg2, err := rt.AggregateUserCompleted(context.Background(), "t1", u, &from2, &to, true)
	require.NoError(t, err)
	hiAgg2, err := hi.AggregateUserCompleted(context.Background(), "t1", u, &from2, &to, true)
	require.NoError(t, err)
	agg2 := mergeUserCompletedAggregate(rtAgg2, hiAgg2)
	require.Equal(t, int64(3), agg2.Total)

	// 按日+流程分组：各分组之和与合计一致
	var grouped int64
	byKey := map[string]int64{}
	rowsRT, gerr := rt.GroupUserCompletedByDayProcess(context.Background(), "t1", u, &from, &to, true)
	require.NoError(t, gerr)
	rowsHI, gerr := hi.GroupUserCompletedByDayProcess(context.Background(), "t1", u, &from, &to, true)
	require.NoError(t, gerr)
	for _, row := range append(rowsRT, rowsHI...) {
		grouped += row.Count
		byKey[row.Day] += row.Count
	}
	require.Equal(t, agg.Total, grouped)
	// 日桶按 DB 会话时区折算（TO_CHAR/日期函数）：UTC 会话下 t1,t2,h1,h2 落 12-01、
	// h3 落 12-02（4/1）；+08 会话（达梦默认）下 t1 落 12-01、其余落 12-02（1/4）。
	require.Len(t, byKey, 2, "应形成两个自然日桶: %v", byKey)
	dayA, dayB := byKey["2026-12-01"], byKey["2026-12-02"]
	if dayA == 4 && dayB == 1 {
		// UTC 会话时区：符合预期
	} else {
		require.Equal(t, int64(1), dayA, "非 4/1 分布时按 +08 会话口径（12-01=1, 12-02=4），实际=%v", byKey)
		require.Equal(t, int64(4), dayB, "非 4/1 分布时按 +08 会话口径（12-01=1, 12-02=4），实际=%v", byKey)
	}
}

// 月度聚合走 SQL：运行表+历史表合并，通过/拒绝/总数/平均耗时口径与旧纯逻辑一致。
func TestAggregateMonthCompleted_MergesBothTables(t *testing.T) {
	q := newProcessStatsTestDB(t)
	svc := newProcessStatsService(t, q)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	u := "u1"
	pid := func(s string) *string { return &s }
	monthStart := base.Add(-24 * time.Hour)

	for _, tk := range []*model.WfHiTask{
		{ID: "r1", ProcessInstanceID: pid("i1"), ProcessID: "p1", TaskType: "user_task", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(1000), EndedAt: statTimePtr(base), CreatedAt: base},
		{ID: "r2", ProcessInstanceID: pid("i2"), ProcessID: "p1", TaskType: "user_task", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("rejected"), Duration: statIntPtr(3000), EndedAt: statTimePtr(base.Add(time.Hour)), CreatedAt: base},
	} {
		seedStatTask(t, q, false, tk)
	}
	for _, tk := range []*model.WfHiTask{
		{ID: "h1", ProcessInstanceID: pid("i3"), ProcessID: "p1", TaskType: "user_task", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(2000), EndedAt: statTimePtr(base.Add(2 * time.Hour)), CreatedAt: base},
		{ID: "h2", ProcessInstanceID: pid("i4"), ProcessID: "p1", TaskType: "user_task", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("withdrawn"), Duration: statIntPtr(4000), EndedAt: statTimePtr(base.Add(3 * time.Hour)), CreatedAt: base},
		{ID: "h3", ProcessInstanceID: pid("i5"), ProcessID: "p1", TaskType: "user_task", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: nil, EndedAt: statTimePtr(base.Add(4 * time.Hour)), CreatedAt: base},
	} {
		seedStatTask(t, q, true, tk)
	}
	approved, rejected, total, avg := svc.aggregateMonthCompleted(context.Background(), u, "t1", monthStart)
	require.Equal(t, int64(3), approved)
	require.Equal(t, int64(1), rejected)
	require.Equal(t, int64(5), total)
	require.Equal(t, int64(2500), avg) // (1000+3000+2000+4000)/4
}

// 逾期计数走 COUNT：只算在办实例下、当前用户、pending/active 且已过期的任务。
func TestCountOverdueActiveTasks_UsesCountQuery(t *testing.T) {
	q := newProcessStatsTestDB(t)
	svc := newProcessStatsService(t, q)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	u, other := "u1", "u2"
	ctx := context.Background()
	require.NoError(t, q.WfInstance.WithContext(ctx).Create(&model.WfInstance{ID: "i-active", ProcessID: "p1", Name: "在办", Status: "active", TenantID: "t1", CreatedAt: now}))
	require.NoError(t, q.WfInstance.WithContext(ctx).Create(&model.WfInstance{ID: "i-susp", ProcessID: "p1", Name: "挂起", Status: "suspended", TenantID: "t1", CreatedAt: now}))

	past, future := now.Add(-time.Hour), now.Add(time.Hour)
	rows := []*model.WfTask{
		{ID: "t1", ProcessInstanceID: strPtrP("i-active"), ProcessID: "p1", TaskType: "user_task", Name: "a", Status: "pending", Assignee: &u, TenantID: "t1", DueDate: &past, CreatedAt: now},
		{ID: "t2", ProcessInstanceID: strPtrP("i-active"), ProcessID: "p1", TaskType: "user_task", Name: "a", Status: "active", Assignee: &u, TenantID: "t1", DueDate: &past, CreatedAt: now},
		{ID: "t3", ProcessInstanceID: strPtrP("i-active"), ProcessID: "p1", TaskType: "user_task", Name: "a", Status: "active", Assignee: &u, TenantID: "t1", DueDate: &future, CreatedAt: now},
		{ID: "t4", ProcessInstanceID: strPtrP("i-susp"), ProcessID: "p1", TaskType: "user_task", Name: "a", Status: "active", Assignee: &u, TenantID: "t1", DueDate: &past, CreatedAt: now},
		{ID: "t5", ProcessInstanceID: strPtrP("i-active"), ProcessID: "p1", TaskType: "user_task", Name: "a", Status: "active", Assignee: &other, TenantID: "t1", DueDate: &past, CreatedAt: now},
	}
	for _, tk := range rows {
		require.NoError(t, q.WfTask.WithContext(ctx).Create(tk))
	}
	got, err := svc.countOverdueActiveTasks(ctx, u, "t1", now)
	require.NoError(t, err)
	require.Equal(t, int64(2), got)
}

// 游标服务：缺省窗口 90 天、非法游标/超窗校验、首屏总数。
func TestGetUserTaskInstanceListCursor_DefaultsAndValidation(t *testing.T) {
	q := newProcessStatsTestDB(t)
	eng, err := NewWorkflowEngineBuilder().SetName("cursor-test").Build()
	require.NoError(t, err)
	svc := &RuntimeServiceImpl{
		workflowEngine: eng,
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
	}
	ctx := context.Background()
	base := time.Now().Add(-time.Hour)
	u := "u1"
	require.NoError(t, q.WfHiInstance.WithContext(ctx).Create(&model.WfHiInstance{ID: "h1", ProcessID: "p1", Name: "历史单", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base}))
	require.NoError(t, q.WfHiTask.WithContext(ctx).Create(&model.WfHiTask{ID: "ht1", ProcessInstanceID: strPtrP("h1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedAt: base, EndedAt: &base}))

	res, err := svc.GetUserTaskInstanceListCursor(ctx, Actor{UserID: u, TenantID: "t1"}, &UserTaskInstanceCursorQuery{
		TaskStatuses: []string{"completed", "returned"},
		IncludeTrace: true,
		CountTotal:   true,
		Limit:        20,
	})
	require.NoError(t, err)
	require.Len(t, res.Instances, 1)
	require.Equal(t, "h1", res.Instances[0].ID)
	require.Equal(t, int64(1), res.Total)
	require.False(t, res.HasMore)
	require.Empty(t, res.NextCursor)

	_, err = svc.GetUserTaskInstanceListCursor(ctx, Actor{UserID: u, TenantID: "t1"}, &UserTaskInstanceCursorQuery{Cursor: "bad!!"})
	require.True(t, errors.Is(err, ErrValidation))

	from := time.Now().Add(-400 * 24 * time.Hour)
	to := time.Now()
	_, err = svc.GetUserTaskInstanceListCursor(ctx, Actor{UserID: u, TenantID: "t1"}, &UserTaskInstanceCursorQuery{EndedAfter: &from, EndedBefore: &to})
	require.True(t, errors.Is(err, ErrValidation))

	from2, to2 := to, from
	_, err = svc.GetUserTaskInstanceListCursor(ctx, Actor{UserID: u, TenantID: "t1"}, &UserTaskInstanceCursorQuery{EndedAfter: &from2, EndedBefore: &to2})
	require.True(t, errors.Is(err, ErrValidation))
}

// 明细统计区间口径：V2 返回 doneCountInRange/ccCountInRange/overdueCount/rangeFrom/rangeTo，
// 全局字段保留原语义；CC 不计入我办理的区间统计。
func TestGetApprovalStatisticsDetail_RangeFields(t *testing.T) {
	q := newProcessStatsTestDB(t)
	eng := &WorkflowEngineImpl{query: q}
	require.NoError(t, eng.initServices())
	svc, ok := eng.taskService.(*TaskServiceImpl)
	require.True(t, ok)

	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	u := "u1"
	pid := func(s string) *string { return &s }
	for _, inst := range []*model.WfHiInstance{
		{ID: "h1", ProcessID: "p1", Name: "单单1", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "h2", ProcessID: "p1", Name: "单单2", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "h3", ProcessID: "p1", Name: "单单3", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
	} {
		require.NoError(t, q.WfHiInstance.WithContext(ctx).Create(inst))
	}
	for _, tk := range []*model.WfHiTask{
		{ID: "in-done", ProcessInstanceID: pid("h1"), ProcessID: "p1", TaskType: "user_task", Name: "审批", Status: "completed", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(1000), CreatedAt: base, EndedAt: statTimePtr(base.Add(1 * time.Hour))},
		{ID: "in-cc", ProcessInstanceID: pid("h2"), ProcessID: "p1", TaskType: "user_task", Name: "抄送", Status: "completed", Assignee: &u, TenantID: "t1", ApprovalType: "cc", EndReason: statStrPtr("cc"), CreatedAt: base, EndedAt: statTimePtr(base.Add(2 * time.Hour))},
		{ID: "out-done", ProcessInstanceID: pid("h3"), ProcessID: "p1", TaskType: "user_task", Name: "审批", Status: "completed", Assignee: &u, TenantID: "t1", ApprovalType: "single", EndReason: statStrPtr("approved"), Duration: statIntPtr(2000), CreatedAt: base, EndedAt: statTimePtr(base.Add(72 * time.Hour))},
	} {
		require.NoError(t, q.WfHiTask.WithContext(ctx).Create(tk))
	}

	from := base
	to := base.Add(24 * time.Hour)
	res, err := svc.GetApprovalStatisticsDetail(ctx, Actor{UserID: u, TenantID: "t1"}, &from, &to)
	require.NoError(t, err)
	require.Equal(t, int64(1), res["filteredCount"])
	require.Equal(t, int64(1), res["doneCountInRange"])
	require.Equal(t, int64(1), res["ccCountInRange"])
	require.Equal(t, int64(2), res["doneCount"], "全局已办数保持全量口径（含区间外）")
	require.Equal(t, int64(1), res["ccCount"], "全局抄送数保持全量口径")
	require.Contains(t, res, "overdueCount")
	require.Equal(t, &from, res["rangeFrom"])
	require.Equal(t, &to, res["rangeTo"])
	require.Equal(t, int64(1000), res["avgDuration"])
}
