package dao

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func ptrStr(s string) *string     { return &s }
func ptrT(t time.Time) *time.Time { return &t }

// 游标翻页：同实例多任务按最近处理时间归并、跨页不重不漏、双表与轨迹分支合并。
func TestInstanceDAO_ListUserTaskInstancesCursor_PaginationAndDedup(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfTaskAssignee, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	u, other := "u1", "u2"

	runInsts := []*model.WfInstance{
		{ID: "i1", ProcessID: "p1", Name: "i1", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "i2", ProcessID: "p1", Name: "i2", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "i3", ProcessID: "p1", Name: "i3", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "i-del", ProcessID: "p1", Name: "deleted", Status: "deleted", TenantID: "t1", StartUserID: "s", CreatedAt: base},
	}
	for _, in := range runInsts {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed instance %s: %v", in.ID, err)
		}
	}
	hiInsts := []*model.WfHiInstance{
		{ID: "h1", ProcessID: "p1", Name: "h1", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "h2", ProcessID: "p1", Name: "h2", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "h-other", ProcessID: "p1", Name: "h-other", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
	}
	for _, in := range hiInsts {
		if err := q.WfHiInstance.Create(in); err != nil {
			t.Fatalf("seed hi instance %s: %v", in.ID, err)
		}
	}

	runTasks := []*model.WfTask{
		// i1 两条已完成：最近一次 10:40，决定 i1 的排序键
		{ID: "t-i1-a", ProcessInstanceID: ptrStr("i1"), ProcessID: "p1", Name: "审批A", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(10 * time.Minute))},
		{ID: "t-i1-b", ProcessInstanceID: ptrStr("i1"), ProcessID: "p1", Name: "复核B", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(40 * time.Minute))},
		{ID: "t-i2", ProcessInstanceID: ptrStr("i2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(20 * time.Minute))},
		{ID: "t-i3-old", ProcessInstanceID: ptrStr("i3"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "active", Assignee: &other, TenantID: "t1", CreatedBy: "s", CreatedAt: base},
		{ID: "t-del", ProcessInstanceID: ptrStr("i-del"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(30 * time.Minute))},
	}
	for _, tk := range runTasks {
		if err := q.WfTask.Create(tk); err != nil {
			t.Fatalf("seed run task %s: %v", tk.ID, err)
		}
	}
	hiTasks := []*model.WfHiTask{
		{ID: "ht-h1-a", ProcessInstanceID: ptrStr("h1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(5 * time.Minute))},
		{ID: "ht-h1-b", ProcessInstanceID: ptrStr("h1"), ProcessID: "p1", Name: "复核", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(35 * time.Minute))},
		// h2: returned 也算已办
		{ID: "ht-h2", ProcessInstanceID: ptrStr("h2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "returned", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(50 * time.Minute))},
		{ID: "ht-other", ProcessInstanceID: ptrStr("h-other"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &other, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(55 * time.Minute))},
		// 轨迹行：活跃实例 i3 的转办轨迹（prev_assignee=u），经第三分支命中
		{ID: "ht-trace-i3", ProcessInstanceID: ptrStr("i3"), ProcessID: "p1", Name: "审批", TaskType: "forward", Status: "completed", CreatedBy: "other", PrevAssignee: &u, TenantID: "t1", CreatedAt: base, EndedAt: ptrT(base.Add(25 * time.Minute))},
	}
	for _, tk := range hiTasks {
		if err := q.WfHiTask.Create(tk); err != nil {
			t.Fatalf("seed hi task %s: %v", tk.ID, err)
		}
	}

	req := &dto.TaskQuery{
		Assignee:    u,
		TraceUser:   u,
		TenantID:    "t1",
		EndedAfter:  ptrT(base),
		EndedBefore: ptrT(base.Add(time.Hour)),
		PageRequest: dto.PageRequest{Status: []string{"completed", "returned"}},
	}
	total, err := d.CountByTaskConditions(ctx, req)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	// 命中：h2(50m) i1(40m) h1(35m) i3(25m轨迹) i2(20m)；删除实例与未命中实例不计
	if total != 5 {
		t.Fatalf("total = %d, want 5", total)
	}

	var got []string
	seen := map[string]bool{}
	cursorTime, cursorID, hasCursor := time.Time{}, "", false
	for page := 0; page < 10; page++ {
		list, next, more, err := d.ListUserTaskInstancesCursor(ctx, req, cursorTime, cursorID, 2)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		for _, in := range list {
			if seen[in.ID] {
				t.Fatalf("跨页重复实例 %s", in.ID)
			}
			seen[in.ID] = true
			got = append(got, in.ID)
		}
		if !more {
			break
		}
		if next == "" {
			t.Fatalf("hasMore 但 nextCursor 为空")
		}
		var ok bool
		cursorTime, cursorID, ok = DecodeUserTaskCursor(next)
		if !ok {
			t.Fatalf("无法解码游标 %q", next)
		}
		hasCursor = true
	}
	_ = hasCursor
	requireStrings(t, "游标翻页顺序", got, []string{"h2", "i1", "h1", "i3", "i2"})
}

// 时间窗与关键字/租户过滤：窗口外旧单不返回；关键字按实例字段过滤。
func TestInstanceDAO_ListUserTaskInstancesCursor_WindowKeywordTenant(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	u := "u1"

	for _, in := range []*model.WfHiInstance{
		{ID: "recent", ProcessID: "p1", Name: "报销单A", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "old", ProcessID: "p1", Name: "报销单B", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base},
		{ID: "other-tenant", ProcessID: "p1", Name: "报销单C", Status: "completed", TenantID: "t2", StartUserID: "s", CreatedAt: base},
	} {
		if err := q.WfHiInstance.Create(in); err != nil {
			t.Fatalf("seed hi instance %s: %v", in.ID, err)
		}
	}
	for _, tk := range []*model.WfHiTask{
		{ID: "ht-recent", ProcessInstanceID: ptrStr("recent"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(95 * 24 * time.Hour))},
		{ID: "ht-old", ProcessInstanceID: ptrStr("old"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(10 * 24 * time.Hour))},
		{ID: "ht-other-tenant", ProcessInstanceID: ptrStr("other-tenant"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t2", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(95 * 24 * time.Hour))},
	} {
		if err := q.WfHiTask.Create(tk); err != nil {
			t.Fatalf("seed hi task %s: %v", tk.ID, err)
		}
	}
	from := base.Add(90 * 24 * time.Hour)
	to := base.Add(100 * 24 * time.Hour)
	req := &dto.TaskQuery{
		Assignee: u, TenantID: "t1", EndedAfter: &from, EndedBefore: &to,
		PageRequest: dto.PageRequest{Status: []string{"completed"}},
	}
	total, err := d.CountByTaskConditions(ctx, req)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if total != 1 {
		t.Fatalf("window count = %d, want 1", total)
	}
	list, next, more, err := d.ListUserTaskInstancesCursor(ctx, req, time.Time{}, "", 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 || list[0].ID != "recent" || next != "" || more {
		t.Fatalf("window list = %v next=%q more=%v, want [recent]", list, next, more)
	}
	// 关键字过滤（按实例标题）
	req.Keyword = "报销单A"
	from, to = base, base.Add(200*24*time.Hour)
	list, _, _, err = d.ListUserTaskInstancesCursor(ctx, req, time.Time{}, "", 10)
	if err != nil {
		t.Fatalf("keyword list: %v", err)
	}
	if len(list) != 1 || list[0].ID != "recent" {
		t.Fatalf("keyword list = %v, want [recent]", list)
	}
}

// 抄送维度：approval_type=cc 且 assignee=本人，仅命中抄送任务。
func TestInstanceDAO_ListUserTaskInstancesCursor_CcFilter(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	u := "u1"
	if err := q.WfHiInstance.Create(&model.WfHiInstance{ID: "h1", ProcessID: "p1", Name: "抄送单", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base}); err != nil {
		t.Fatalf("seed instance: %v", err)
	}
	tasks := []*model.WfHiTask{
		{ID: "t-cc", ProcessInstanceID: ptrStr("h1"), ProcessID: "p1", Name: "抄送", TaskType: "user_task", ApprovalType: "cc", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(time.Minute))},
		{ID: "t-normal", ProcessInstanceID: ptrStr("h1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", ApprovalType: "single", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "s", CreatedAt: base, EndedAt: ptrT(base.Add(2 * time.Minute))},
	}
	for _, tk := range tasks {
		if err := q.WfHiTask.Create(tk); err != nil {
			t.Fatalf("seed task %s: %v", tk.ID, err)
		}
	}
	req := &dto.TaskQuery{
		Assignee: u, TenantID: "t1", ApprovalType: "cc",
		PageRequest: dto.PageRequest{Status: []string{"completed"}},
	}
	list, _, _, err := d.ListUserTaskInstancesCursor(ctx, req, time.Time{}, "", 10)
	if err != nil {
		t.Fatalf("list cc: %v", err)
	}
	if len(list) != 1 || list[0].ID != "h1" {
		t.Fatalf("cc list = %v, want [h1]", list)
	}
	// 窗口只盖住普通任务时间、抄送任务在窗外 → 空
	from, to := base.Add(90*time.Second), base.Add(150*time.Second)
	req.EndedAfter, req.EndedBefore = &from, &to
	list, _, _, err = d.ListUserTaskInstancesCursor(ctx, req, time.Time{}, "", 10)
	if err != nil {
		t.Fatalf("list cc window: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("cc window list = %v, want empty", list)
	}
}

func TestUserTaskCursorCodec(t *testing.T) {
	now := time.Date(2026, 12, 28, 10, 20, 30, 123000000, time.UTC)
	c := EncodeUserTaskCursor(now, "inst-1")
	gotT, gotID, ok := DecodeUserTaskCursor(c)
	if !ok || gotID != "inst-1" || !gotT.Equal(now) {
		t.Fatalf("decode = %v %q %v, want %v inst-1 true", gotT, gotID, ok, now)
	}
	if _, _, ok := DecodeUserTaskCursor("not-base64!!"); ok {
		t.Fatal("坏游标应返回 ok=false")
	}
	if _, _, ok := DecodeUserTaskCursor(""); ok {
		t.Fatal("空游标应返回 ok=false")
	}
}
