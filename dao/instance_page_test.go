package dao

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func requireStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s = %v, want %v", label, got, want)
		}
	}
}

func TestMergeInstancePageKeys_SortDedupeSlice(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	runBranch := []instancePageKey{
		{ID: "b", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "a", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "c", CreatedAt: base.Add(3 * time.Minute)},
	}
	histBranch := []instancePageKey{
		{ID: "c", CreatedAt: base.Add(3 * time.Minute)}, // 跨分支重复 id
		{ID: "d", CreatedAt: base.Add(2 * time.Minute)}, // 与 b 同时间，按 id 倒序 d 在 b 前
	}
	requireStrings(t, "desc page", mergeInstancePageKeys([][]instancePageKey{runBranch, histBranch}, true, 3, 0), []string{"c", "d", "b"})
	requireStrings(t, "desc offset page", mergeInstancePageKeys([][]instancePageKey{runBranch, histBranch}, true, 3, 2), []string{"b", "a"})
	requireStrings(t, "asc page", mergeInstancePageKeys([][]instancePageKey{runBranch, histBranch}, false, 10, 0), []string{"a", "b", "d", "c"})
	if out := mergeInstancePageKeys([][]instancePageKey{runBranch}, true, 10, 100); len(out) != 0 {
		t.Fatalf("offset 越界应返回空页，got %v", out)
	}
}

// 联合分页：按 created_at DESC + id DESC 稳定排序，同时间戳不重不漏，跨页连续。
func TestInstanceDAO_UnionPagination_PageOrderAndStableTieBreak(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfHiInstance)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)

	seedRun := []*model.WfInstance{
		{ID: "i-a", ProcessID: "p1", Name: "a", Status: "active", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "i-b", ProcessID: "p1", Name: "b", Status: "active", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(3 * time.Minute)},
		{ID: "i-c", ProcessID: "p1", Name: "c", Status: "active", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(3 * time.Minute)},
	}
	for _, in := range seedRun {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed instance %s: %v", in.ID, err)
		}
	}
	hist := []*model.WfHiInstance{
		{ID: "h-a", ProcessID: "p1", Name: "ha", Status: "completed", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "h-b", ProcessID: "p1", Name: "hb", Status: "completed", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(4 * time.Minute)},
	}
	for _, in := range hist {
		if err := q.WfHiInstance.Create(in); err != nil {
			t.Fatalf("seed hi instance %s: %v", in.ID, err)
		}
	}

	wantAll := []string{"h-b", "i-c", "i-b", "h-a", "i-a"}
	var gotAll []string
	for page := 1; page <= 3; page++ {
		list, total, err := d.GetInstancesUnionPagination(ctx, "t1", nil, "u1", nil, "", nil, nil, 2, (page-1)*2, "", "", "")
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if total != int64(len(wantAll)) {
			t.Fatalf("page %d total = %d, want %d", page, total, len(wantAll))
		}
		for _, in := range list {
			gotAll = append(gotAll, in.ID)
			if in.Name == "" {
				t.Errorf("回表整行缺少 Name 字段: %s", in.ID)
			}
		}
	}
	requireStrings(t, "翻页结果", gotAll, wantAll)
}

// 任务维度分页：同实例多任务、跨分支（运行分支+轨迹分支）命中只计一次，
// 按实例 created_at + id 排序，分页连续。
func TestInstanceDAO_ListByTaskConditions_PageDedupAndOrder(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfTaskAssignee, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	u := "u1"

	// 运行实例：i1 两条已完成任务（同实例多任务去重）+ 一条转办轨迹（与运行分支跨分支重复）；i2 一条完成；i3 仅凭轨迹命中。
	runInsts := []*model.WfInstance{
		{ID: "i1", ProcessID: "p1", Name: "i1", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "i2", ProcessID: "p1", Name: "i2", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "i3", ProcessID: "p1", Name: "i3", Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base.Add(4 * time.Minute)},
	}
	for _, in := range runInsts {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed instance %s: %v", in.ID, err)
		}
	}
	other := "other"
	completed := "completed"
	tasks := []*model.WfTask{
		{ID: "t1", ProcessInstanceID: &[]string{"i1"}[0], TaskDefKey: "n1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "system", CreatedAt: base},
		{ID: "t1b", ProcessInstanceID: &[]string{"i1"}[0], TaskDefKey: "n2", Name: "复核", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "system", CreatedAt: base},
		{ID: "t2", ProcessInstanceID: &[]string{"i2"}[0], TaskDefKey: "n1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "system", CreatedAt: base},
		{ID: "t3", ProcessInstanceID: &[]string{"i3"}[0], TaskDefKey: "n1", Name: "审批", TaskType: "user_task", Status: "active", Assignee: &other, TenantID: "t1", CreatedBy: "system", CreatedAt: base},
	}
	for _, tk := range tasks {
		if err := q.WfTask.Create(tk); err != nil {
			t.Fatalf("seed run task %s: %v", tk.ID, err)
		}
	}
	// i1 的转办轨迹行（prev_assignee=u）让 i1 同时命中运行分支与轨迹分支；i3 仅靠轨迹命中。
	traceRows := []*model.WfHiTask{
		{ID: "ht1", ProcessInstanceID: &[]string{"i1"}[0], ProcessID: "p1", Name: "审批", TaskType: "forward", Status: "completed", EndReason: &completed, CreatedBy: "u1", PrevAssignee: &u, CreatedAt: base, EndedAt: &base, TenantID: "t1"},
		{ID: "ht3", ProcessInstanceID: &[]string{"i3"}[0], ProcessID: "p1", Name: "审批", TaskType: "forward", Status: "completed", EndReason: &completed, CreatedBy: "u1", PrevAssignee: &u, CreatedAt: base, EndedAt: &base, TenantID: "t1"},
	}
	for _, tr := range traceRows {
		if err := q.WfHiTask.Create(tr); err != nil {
			t.Fatalf("seed trace row %s: %v", tr.ID, err)
		}
	}
	// 历史实例 h1（t+3）一条已完成任务命中历史分支。
	if err := q.WfHiInstance.Create(&model.WfHiInstance{ID: "h1", ProcessID: "p1", Name: "h1", Status: "completed", TenantID: "t1", StartUserID: "s", CreatedAt: base.Add(3 * time.Minute)}); err != nil {
		t.Fatalf("seed hi instance: %v", err)
	}
	if err := q.WfHiTask.Create(&model.WfHiTask{ID: "ht-h1", ProcessInstanceID: &[]string{"h1"}[0], ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "system", CreatedAt: base, EndedAt: &base}); err != nil {
		t.Fatalf("seed hi task: %v", err)
	}

	query := func(desc bool) []string {
		t.Helper()
		var got []string
		seen := map[string]bool{}
		for page := 1; page <= 3; page++ {
			list, total, err := d.ListByTaskConditions(ctx, &dto.TaskQuery{
				Assignee: u, TraceUser: u, TenantID: "t1",
				PageRequest: dto.PageRequest{
					Status: []string{"completed", "returned"}, Page: page, PageSize: 2, OrderDesc: desc,
				},
			})
			if err != nil {
				t.Fatalf("ListByTaskConditions desc=%v page=%d: %v", desc, page, err)
			}
			if total != 4 {
				t.Fatalf("total = %d, want 4", total)
			}
			for _, in := range list {
				if seen[in.ID] {
					t.Errorf("desc=%v 跨页出现重复实例 %s", desc, in.ID)
				}
				seen[in.ID] = true
				got = append(got, in.ID)
			}
		}
		return got
	}

	requireStrings(t, "desc 结果", query(true), []string{"i3", "h1", "i2", "i1"})
	requireStrings(t, "asc 结果", query(false), []string{"i1", "i2", "h1", "i3"})
}

// 非 created_at 排序仍走整行回退实现，排序语义不变（按 name 升序）。
func TestInstanceDAO_ListByTaskConditions_LegacyOrderByFallback(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	u := "u1"
	for i, name := range []string{"c", "a", "b"} {
		id := "i-" + name
		if err := d.Create(ctx, &model.WfInstance{ID: id, ProcessID: "p1", Name: name, Status: "active", TenantID: "t1", StartUserID: "s", CreatedAt: base.Add(time.Duration(i) * time.Minute)}); err != nil {
			t.Fatalf("seed instance %s: %v", id, err)
		}
		if err := q.WfTask.Create(&model.WfTask{ID: "t-" + name, ProcessInstanceID: &[]string{id}[0], ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "completed", Assignee: &u, TenantID: "t1", CreatedBy: "system", CreatedAt: base}); err != nil {
			t.Fatalf("seed task %s: %v", name, err)
		}
	}
	list, total, err := d.ListByTaskConditions(ctx, &dto.TaskQuery{
		Assignee: u, TenantID: "t1",
		PageRequest: dto.PageRequest{Status: []string{"completed"}, OrderBy: "name", OrderDesc: false},
	})
	if err != nil {
		t.Fatalf("legacy orderBy: %v", err)
	}
	if total != 3 || len(list) != 3 {
		t.Fatalf("total=%d len=%d, want 3/3", total, len(list))
	}
	got := make([]string, 0, len(list))
	for _, in := range list {
		got = append(got, in.ID)
	}
	requireStrings(t, "name asc order", got, []string{"i-a", "i-b", "i-c"})
}
