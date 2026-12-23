package dao

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func TestEscapeLike(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"plain", "abc 123", "abc 123"},
		{"percent", "50%", "50!%"},
		{"underscore", "a_b", "a!_b"},
		{"bang", "a!b", "a!!b"},
		{"all specials", "%_!", "!%!_!!"},
		{"mixed keyword", "100%_off!sale", "100!%!_off!!sale"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := escapeLike(tt.in); got != tt.want {
				t.Errorf("escapeLike(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// 关键字里的 _ 按字面匹配：能命中含下划线的行，且不把 _ 当单字符通配符越界命中。
func TestProcessDAO_List_KeywordLiteralUnderscore(t *testing.T) {
	q := newTestQuery(t, ddlWfProcess)
	d := NewProcessDAOWithQuery(q)
	now := time.Now()
	for _, p := range []*model.WfProcess{
		{ID: "p1", ProcessKey: "k1", Name: "启用回归_prb", TenantID: "t1", Status: "active", DefinitionJSON: "{}", CreatedAt: now},
		{ID: "p2", ProcessKey: "k2", Name: "启用回归Xprb", TenantID: "t1", Status: "active", DefinitionJSON: "{}", CreatedAt: now},
	} {
		if err := d.Create(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}

	list, total, err := d.List(context.Background(), &dto.ProcessQueryRequest{PageRequest: dto.PageRequest{Page: 1, PageSize: 20, TenantID: "t1", Keyword: "回归_prb"}})
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(list) != 1 || list[0].ID != "p1" {
		t.Fatalf("keyword with underscore should hit literal row only, got total=%d list=%v", total, list)
	}

	// % 转义后不越界匹配
	if _, total, err = d.List(context.Background(), &dto.ProcessQueryRequest{PageRequest: dto.PageRequest{Page: 1, PageSize: 20, TenantID: "t1", Keyword: "%"}}); err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Fatalf("literal %% should not match any row, got total=%d", total)
	}
}

// 实例查询的三条路径（联合分页、任务维度、状态桶计数）里，关键字与终止原因前缀中的
// ! % _ 都按字面匹配。
func TestInstanceDAO_LikePatternsLiteral(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfTaskAssignee, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	now := time.Now()

	mk := func(id, name, reason string) *model.WfInstance {
		return &model.WfInstance{ID: id, ProcessID: "p1", Name: name, Status: "terminated", EndReason: &reason, TenantID: "t1", StartUserID: "u1", CreatedAt: now}
	}
	seed := []*model.WfInstance{
		mk("i-underscore", "采购_a", "审批拒绝_a"),
		mk("i-underscore-x", "采购Xa", "审批拒绝Xa"),
		mk("i-percent", "折扣50%", "超限50%"),
		mk("i-percent-x", "折扣50x", "超限50x"),
		mk("i-bang", "紧急!单", "驳回!单"),
		mk("i-bang-x", "紧急y单", "驳回y单"),
	}
	for _, in := range seed {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed instance %s: %v", in.ID, err)
		}
		instID, assignee := in.ID, "u1"
		if err := q.WfTask.Create(&model.WfTask{
			ID: "task-" + in.ID, ProcessInstanceID: &instID, TaskDefKey: "n1", Name: "审批",
			TaskType: "user_task", Status: "completed", Assignee: &assignee, TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		}); err != nil {
			t.Fatalf("seed task for %s: %v", in.ID, err)
		}
	}

	unionIDs := func(keyword, prefix string, notPrefixes ...string) string {
		t.Helper()
		list, _, err := d.GetInstancesUnionPagination(ctx, "t1", nil, "u1", nil, keyword, nil, nil, 20, 0, "", "", prefix, notPrefixes...)
		if err != nil {
			t.Fatalf("union query (keyword=%q prefix=%q): %v", keyword, prefix, err)
		}
		ids := make([]string, 0, len(list))
		for _, in := range list {
			ids = append(ids, in.ID)
		}
		sort.Strings(ids)
		return strings.Join(ids, ",")
	}
	taskIDs := func(req *dto.TaskQuery) string {
		t.Helper()
		list, _, err := d.ListByTaskConditions(ctx, req)
		if err != nil {
			t.Fatalf("task query (keyword=%q prefix=%q): %v", req.Keyword, req.EndReasonPrefix, err)
		}
		ids := make([]string, 0, len(list))
		for _, in := range list {
			ids = append(ids, in.ID)
		}
		return strings.Join(ids, ",")
	}

	cases := []struct {
		label     string
		got, want string
	}{
		{"union keyword _", unionIDs("采购_a", ""), "i-underscore"},
		{"union keyword %", unionIDs("50%", ""), "i-percent"},
		{"union keyword !", unionIDs("紧急!单", ""), "i-bang"},
		{"union keyword plain", unionIDs("采购Xa", ""), "i-underscore-x"},
		{"union prefix _", unionIDs("", "审批拒绝_a"), "i-underscore"},
		{"union prefix %", unionIDs("", "超限50%"), "i-percent"},
		{"union prefix !", unionIDs("", "驳回!单"), "i-bang"},
		{"union not prefix _", unionIDs("", "", "审批拒绝_a"), "i-bang,i-bang-x,i-percent,i-percent-x,i-underscore-x"},
		{"task keyword _", taskIDs(&dto.TaskQuery{Assignee: "u1", TenantID: "t1", Keyword: "采购_a"}), "i-underscore"},
		{"task prefix %", taskIDs(&dto.TaskQuery{Assignee: "u1", TenantID: "t1", EndReasonPrefix: "超限50%"}), "i-percent"},
		{"task not prefix !", taskIDs(&dto.TaskQuery{Assignee: "u1", TenantID: "t1", EndReasonNotPrefixes: []string{"驳回!单"}}), "i-bang-x,i-percent,i-percent-x,i-underscore,i-underscore-x"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s: got %q, want %q", c.label, c.got, c.want)
		}
	}

	counts, err := d.CountInstancesUnionByBuckets(ctx, "t1", "", "u1", "", nil, nil, []InstanceStatusBucket{
		{Name: "underscore", Statuses: []string{"terminated"}, EndReasonPrefix: "审批拒绝_a"},
		{Name: "percent", Statuses: []string{"terminated"}, EndReasonPrefix: "超限50%"},
	})
	if err != nil {
		t.Fatalf("count by buckets: %v", err)
	}
	if counts["total"] != 6 || counts["underscore"] != 1 || counts["percent"] != 1 {
		t.Errorf("bucket counts should match literally: %v", counts)
	}
}
