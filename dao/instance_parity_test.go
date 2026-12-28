package dao

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func strPtr(v string) *string { return &v }

// legacyUnionPagination 复刻改造前的合并列表 SQL（整行派生表 + UNION ALL + OFFSET），
// 仅用于对账测试：新窄列分页实现的结果集/总数必须与旧口径完全一致。
func legacyUnionPagination(t *testing.T, d *InstanceDAO, req *InstanceUnionPageRequest) ([]string, int64) {
	t.Helper()
	uq := buildInstanceUnionQueryWithEndReasonCodes(req.TenantID, req.ProcessIDs, req.StartUserID, req.Statuses, req.Keyword, req.StartTimeFrom, req.StartTimeTo, req.InstanceID, req.BusinessKey, req.EndReasonPrefix, req.EndReasonNotPrefixes, req.EndReasonCodes, req.EndReasonExcludeCodes)
	db := d.Query.WfInstance.UnderlyingDB().WithContext(context.Background())
	countSQL := fmt.Sprintf(`SELECT COUNT(*) FROM (
		SELECT * FROM wf_instance WHERE 1=1 %s
		UNION ALL
		SELECT * FROM wf_hi_instance WHERE 1=1 %s
	) combined`, uq.conditions, uq.conditions)
	countArgs := append(append([]interface{}{}, uq.args...), uq.args...)
	var total int64
	if err := db.Raw(countSQL, countArgs...).Scan(&total).Error; err != nil {
		t.Fatalf("legacy count: %v", err)
	}
	listSQL := fmt.Sprintf(`SELECT * FROM (
		SELECT * FROM wf_instance WHERE 1=1 %s
		UNION ALL
		SELECT * FROM wf_hi_instance WHERE 1=1 %s
	) combined ORDER BY created_at DESC LIMIT ? OFFSET ?`, uq.conditions, uq.conditions)
	listArgs := append(append([]interface{}{}, uq.args...), uq.args...)
	listArgs = append(listArgs, req.Limit, req.Offset)
	var rows []*model.WfInstance
	if err := db.Raw(listSQL, listArgs...).Scan(&rows).Error; err != nil {
		t.Fatalf("legacy list: %v", err)
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	return ids, total
}

// 合并实例分页改造前后对账：条件矩阵下 total 与有序 ID 列表必须逐项一致。
func TestInstanceDAO_UnionPagination_NewVsLegacyParity(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfHiInstance)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	rejected := "rejected: 金额超标"
	withdrawn := "withdrawn: 申请人撤回"
	legacyRejected := "审批拒绝：终止流程"

	for _, in := range []*model.WfInstance{
		{ID: "r-a", ProcessID: "p1", Name: "报销A", BusinessKey: strPtr("BK-A"), Status: "active", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "r-b", ProcessID: "p2", Name: "请假B", BusinessKey: strPtr("BK-B"), Status: "active", TenantID: "t1", StartUserID: "u2", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "r-c", ProcessID: "p1", Name: "已删C", BusinessKey: strPtr("BK-C"), Status: "deleted", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(3 * time.Minute)},
		{ID: "r-d", ProcessID: "p1", Name: "采购D", BusinessKey: strPtr("BK-D"), Status: "suspended", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(4 * time.Minute)},
	} {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed run instance %s: %v", in.ID, err)
		}
	}
	for _, in := range []*model.WfHiInstance{
		{ID: "h-a", ProcessID: "p1", Name: "报销HA", BusinessKey: strPtr("BK-HA"), Status: "completed", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(5 * time.Minute)},
		{ID: "h-b", ProcessID: "p1", Name: "终止HB", BusinessKey: strPtr("BK-HB"), Status: "terminated", EndReason: &rejected, TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(6 * time.Minute)},
		{ID: "h-c", ProcessID: "p2", Name: "撤回HC", BusinessKey: strPtr("BK-HC"), Status: "terminated", EndReason: &withdrawn, TenantID: "t1", StartUserID: "u2", CreatedAt: base.Add(7 * time.Minute)},
		{ID: "h-e", ProcessID: "p1", Name: "拒绝HE", BusinessKey: strPtr("BK-HE"), Status: "terminated", EndReason: &legacyRejected, TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(8 * time.Minute)},
		{ID: "h-d", ProcessID: "p1", Name: "已删HD", BusinessKey: strPtr("BK-HD"), Status: "deleted", TenantID: "t1", StartUserID: "u1", CreatedAt: base.Add(9 * time.Minute)},
	} {
		if err := q.WfHiInstance.Create(in); err != nil {
			t.Fatalf("seed hi instance %s: %v", in.ID, err)
		}
	}

	from := base.Add(2 * time.Minute)
	to := base.Add(7 * time.Minute)
	cases := []struct {
		name string
		req  *InstanceUnionPageRequest
	}{
		{"all-default", &InstanceUnionPageRequest{TenantID: "t1", Limit: 10, Offset: 0}},
		{"all-page2", &InstanceUnionPageRequest{TenantID: "t1", Limit: 3, Offset: 3}},
		{"start-user", &InstanceUnionPageRequest{TenantID: "t1", StartUserID: "u1", Limit: 10}},
		{"status-active", &InstanceUnionPageRequest{TenantID: "t1", Statuses: []string{"active"}, Limit: 10}},
		{"status-completed", &InstanceUnionPageRequest{TenantID: "t1", Statuses: []string{"completed"}, Limit: 10}},
		{"keyword-name", &InstanceUnionPageRequest{TenantID: "t1", Keyword: "报销", Limit: 10}},
		{"keyword-id", &InstanceUnionPageRequest{TenantID: "t1", Keyword: "h-b", Limit: 10}},
		{"process-ids", &InstanceUnionPageRequest{TenantID: "t1", ProcessIDs: []string{"p1"}, Limit: 10}},
		{"time-window", &InstanceUnionPageRequest{TenantID: "t1", StartTimeFrom: &from, StartTimeTo: &to, Limit: 10}},
		{"end-reason-prefix", &InstanceUnionPageRequest{TenantID: "t1", EndReasonPrefix: "审批拒绝", Limit: 10}},
		{"end-reason-code", &InstanceUnionPageRequest{TenantID: "t1", EndReasonCodes: []string{"rejected"}, Limit: 10}},
		{"end-reason-exclude", &InstanceUnionPageRequest{TenantID: "t1", Statuses: []string{"terminated"}, EndReasonExcludeCodes: []string{"rejected", "withdrawn"}, Limit: 10}},
		{"deleted-explicit", &InstanceUnionPageRequest{TenantID: "t1", Statuses: []string{"deleted"}, Limit: 10}},
		{"instance-id", &InstanceUnionPageRequest{TenantID: "t1", InstanceID: "r-a", Limit: 10}},
		{"business-key", &InstanceUnionPageRequest{TenantID: "t1", BusinessKey: "BK-HA", Limit: 10}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantIDs, wantTotal := legacyUnionPagination(t, d, tc.req)
			list, total, err := d.GetInstancesUnionPaginationWithFilter(ctx, tc.req)
			if err != nil {
				t.Fatalf("new query: %v", err)
			}
			if total != wantTotal {
				t.Fatalf("total = %d, want %d", total, wantTotal)
			}
			gotIDs := make([]string, 0, len(list))
			for _, in := range list {
				gotIDs = append(gotIDs, in.ID)
			}
			if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
				t.Fatalf("ids = %v, want %v", gotIDs, wantIDs)
			}
		})
	}
}

// 任务维度实例列表改造前后对账：待办/已办/抄送/候选池/轨迹/筛选矩阵下
// total 与有序 ID 列表必须与旧整行 SQL 实现逐项一致。
func TestInstanceDAO_ListByTaskConditions_NewVsLegacyParity(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfTaskAssignee, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	u1, u2, role := "u1", "u2", "role-1"
	rejected := "rejected: 金额超标"
	withdrawn := "withdrawn: 撤回"

	runInsts := []*model.WfInstance{
		{ID: "r1", ProcessID: "p1", Name: "报销单A", Status: "active", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "r2", ProcessID: "p1", Name: "请假单B", Status: "active", TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "r3", ProcessID: "p1", Name: "采购单C", Status: "active", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(3 * time.Minute)},
		{ID: "r4", ProcessID: "p1", Name: "报销单D", Status: "suspended", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(4 * time.Minute)},
		{ID: "r5", ProcessID: "p1", Name: "转办单E", Status: "active", TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(5 * time.Minute)},
		{ID: "r6", ProcessID: "p1", Name: "已删单F", Status: "deleted", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(6 * time.Minute)},
	}
	for _, in := range runInsts {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed run instance %s: %v", in.ID, err)
		}
	}
	completed, returned := "completed", "returned"
	instRef := func(id string) *string { v := id; return &v }
	strRef := func(v string) *string { return &v }
	for _, tk := range []*model.WfTask{
		{ID: "t1", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t1b", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "复核", TaskType: "user_task", Status: completed, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t2", ProcessInstanceID: instRef("r2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "active", Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t3", ProcessInstanceID: instRef("r3"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "pending", TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t4", ProcessInstanceID: instRef("r4"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u2), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t6", ProcessInstanceID: instRef("r6"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
	} {
		if err := q.WfTask.Create(tk); err != nil {
			t.Fatalf("seed task %s: %v", tk.ID, err)
		}
	}
	if err := q.WfTaskAssignee.Create(&model.WfTaskAssignee{ID: "ca-1", TaskID: "t3", EntityType: "role", EntityID: role, TenantID: "t1", CreatedAt: base}); err != nil {
		t.Fatalf("seed candidate: %v", err)
	}
	for _, tr := range []*model.WfHiTask{
		{ID: "ht1", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "审批", TaskType: "forward", Status: completed, EndReason: &completed, CreatedBy: u1, PrevAssignee: strRef(u1), CreatedAt: base, EndedAt: &base, TenantID: "t1"},
		{ID: "ht5", ProcessInstanceID: instRef("r5"), ProcessID: "p1", Name: "审批", TaskType: "reassign", Status: completed, EndReason: &completed, CreatedBy: "admin", PrevAssignee: strRef(u1), CreatedAt: base, EndedAt: &base, TenantID: "t1"},
	} {
		if err := q.WfHiTask.Create(tr); err != nil {
			t.Fatalf("seed trace %s: %v", tr.ID, err)
		}
	}
	if err := d.Query.WfHiInstance.Create(&model.WfHiInstance{ID: "h1", ProcessID: "p1", Name: "报销单H", Status: "completed", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(7 * time.Minute)}); err != nil {
		t.Fatalf("seed hi h1: %v", err)
	}
	if err := d.Query.WfHiInstance.Create(&model.WfHiInstance{ID: "h2", ProcessID: "p1", Name: "拒绝单H", Status: "terminated", EndReason: &rejected, TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(8 * time.Minute)}); err != nil {
		t.Fatalf("seed hi h2: %v", err)
	}
	if err := d.Query.WfHiInstance.Create(&model.WfHiInstance{ID: "h3", ProcessID: "p1", Name: "撤回单H", Status: "terminated", EndReason: &withdrawn, TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(9 * time.Minute)}); err != nil {
		t.Fatalf("seed hi h3: %v", err)
	}
	if err := d.Query.WfHiInstance.Create(&model.WfHiInstance{ID: "h4", ProcessID: "p1", Name: "转办归档H", Status: "completed", TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(10 * time.Minute)}); err != nil {
		t.Fatalf("seed hi h4: %v", err)
	}
	for _, tk := range []*model.WfHiTask{
		{ID: "hh1", ProcessInstanceID: instRef("h1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh2", ProcessInstanceID: instRef("h2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh3", ProcessInstanceID: instRef("h3"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: returned, Assignee: strRef(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh4a", ProcessInstanceID: instRef("h4"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strRef(u2), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh4b", ProcessInstanceID: instRef("h4"), ProcessID: "p1", Name: "审批", TaskType: "forward", Status: completed, EndReason: &completed, PrevAssignee: strRef(u1), TenantID: "t1", CreatedBy: u1, CreatedAt: base},
	} {
		if err := q.WfHiTask.Create(tk); err != nil {
			t.Fatalf("seed hi task %s: %v", tk.ID, err)
		}
	}

	cases := []struct {
		name string
		mk   func() *dto.TaskQuery
	}{
		{"done-desc", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"done-desc-page2", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 2, PageSize: 2, OrderDesc: true}}
		}},
		{"done-asc", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: false}}
		}},
		{"todo-with-candidate", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, CandidateUser: u1, CandidateRoleIDs: []string{role}, TenantID: "t1", InstanceStatuses: []string{"active"}, PageRequest: dto.PageRequest{Status: []string{"pending", "active"}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"todo-no-candidate", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TenantID: "t1", InstanceStatuses: []string{"active"}, PageRequest: dto.PageRequest{Status: []string{"pending", "active"}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"done-keyword", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, Keyword: "报销", TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"done-keyword-startuser", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, Keyword: "单", StartUserIDs: []string{"s1"}, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"instance-status-completed", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", InstanceStatuses: []string{"completed"}, PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"end-reason-rejected", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", EndReasonCodes: []string{"rejected"}, PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"end-reason-exclude", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", EndReasonExcludeCodes: []string{"withdrawn"}, PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}}
		}},
		{"order-by-name", func() *dto.TaskQuery {
			return &dto.TaskQuery{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, OrderBy: "name", Page: 1, PageSize: 10}}
		}},
	}
	// 两档阈值分别覆盖任务驱动（稀疏/常规）与实例驱动（重度审批人）两条分页路径。
	for _, threshold := range []int64{taskPageInstanceDrivenThreshold, 0} {
		taskPageInstanceDrivenThreshold = threshold
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s/threshold=%d", tc.name, threshold), func(t *testing.T) {
				wantReq := tc.mk()
				wantList, wantTotal, err := d.listByTaskConditionsLegacy(ctx, wantReq, buildTaskInstanceQuery(wantReq))
				if err != nil {
					t.Fatalf("legacy: %v", err)
				}
				wantIDs := make([]string, 0, len(wantList))
				for _, in := range wantList {
					wantIDs = append(wantIDs, in.ID)
				}
				newReq := tc.mk()
				gotList, gotTotal, err := d.ListByTaskConditions(ctx, newReq)
				if err != nil {
					t.Fatalf("new: %v", err)
				}
				if gotTotal != wantTotal {
					t.Fatalf("total = %d, want %d", gotTotal, wantTotal)
				}
				gotIDs := make([]string, 0, len(gotList))
				for _, in := range gotList {
					gotIDs = append(gotIDs, in.ID)
				}
				if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
					t.Fatalf("ids = %v, want %v", gotIDs, wantIDs)
				}
			})
		}
	}
	taskPageInstanceDrivenThreshold = 20000
}
