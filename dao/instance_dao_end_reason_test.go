package dao

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
)

// endReasonSeedInstances 覆盖新旧 end_reason 格式与边界自由文本。
func endReasonSeedInstances(t *testing.T, d *InstanceDAO, now time.Time) {
	t.Helper()
	ctx := context.Background()
	str := func(s string) *string { return &s }
	seed := []*model.WfInstance{
		{ID: "i-rej-old", ProcessID: "p1", Name: "rej-old", Status: "terminated", EndReason: str("审批拒绝：终止流程"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-rej-colon", ProcessID: "p1", Name: "rej-colon", Status: "terminated", EndReason: str("rejected: 驳回"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-rej-full", ProcessID: "p1", Name: "rej-full", Status: "terminated", EndReason: str("rejected：已拒绝"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-wd-old", ProcessID: "p1", Name: "wd-old", Status: "terminated", EndReason: str("申请人撤回"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-wd-new", ProcessID: "p1", Name: "wd-new", Status: "terminated", EndReason: str("withdrawn: 放弃修改"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-void-old", ProcessID: "p1", Name: "void-old", Status: "terminated", EndReason: str("审批退回作废：approved"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-void-new", ProcessID: "p1", Name: "void-new", Status: "terminated", EndReason: str("returned_void: approved"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-term", ProcessID: "p1", Name: "term", Status: "terminated", EndReason: str("流程实例被终止"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-null", ProcessID: "p1", Name: "null", Status: "terminated", EndReason: nil, TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		{ID: "i-free", ProcessID: "p1", Name: "free", Status: "terminated", EndReason: str("terminated by countersign threshold reached"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
		// 下划线通配符护栏：未转义时 returned_void:% 会误命中本行
		{ID: "i-underscore", ProcessID: "p1", Name: "underscore", Status: "completed", EndReason: str("returnedXvoid: x"), TenantID: "t1", StartUserID: "u1", CreatedAt: now},
	}
	for _, in := range seed {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed instance %s: %v", in.ID, err)
		}
	}
}

func TestInstanceDAO_EndReasonCodeBuckets(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfHiInstance)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	endReasonSeedInstances(t, d, time.Now())

	buckets := []InstanceStatusBucket{
		{Name: "completed", Statuses: []string{"completed"}},
		{Name: "rejected", Statuses: []string{"terminated"}, EndReasonCodes: []string{constants.EndReasonCodeRejected}},
		{Name: "withdrawn", Statuses: []string{"terminated"}, EndReasonCodes: []string{constants.EndReasonCodeWithdrawn}},
		{Name: "terminated", Statuses: []string{"terminated"}, EndReasonExcludeCodes: []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn}},
	}
	counts, err := d.CountInstancesUnionByBuckets(ctx, "t1", "", "u1", "", nil, nil, buckets)
	if err != nil {
		t.Fatalf("CountInstancesUnionByBuckets: %v", err)
	}
	want := map[string]int64{"total": 11, "completed": 1, "rejected": 3, "withdrawn": 2, "terminated": 5}
	for k, v := range want {
		if counts[k] != v {
			t.Errorf("counts[%s] = %d, want %d", k, counts[k], v)
		}
	}

	// 联合分页：机器码包含过滤（拒绝只命中旧/新三类，不含 returned_void）
	list, total, err := d.GetInstancesUnionPaginationWithFilter(ctx, &InstanceUnionPageRequest{
		TenantID: "t1", StartUserID: "u1", Statuses: []string{"terminated"}, Limit: 20,
		EndReasonCodes: []string{constants.EndReasonCodeRejected},
	})
	if err != nil {
		t.Fatalf("GetInstancesUnionPaginationWithFilter rejected: %v", err)
	}
	ids := instanceIDSet(list)
	if total != 3 || len(ids) != 3 || !ids["i-rej-old"] || !ids["i-rej-colon"] || !ids["i-rej-full"] {
		t.Errorf("rejected list total=%d ids=%v", total, ids)
	}

	// 排除码：NULL 行保留，拒绝/撤回新旧格式全排除，作废/终止/自由文本保留
	list, total, err = d.GetInstancesUnionPaginationWithFilter(ctx, &InstanceUnionPageRequest{
		TenantID: "t1", StartUserID: "u1", Statuses: []string{"terminated"}, Limit: 20,
		EndReasonExcludeCodes: []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn},
	})
	if err != nil {
		t.Fatalf("GetInstancesUnionPaginationWithFilter terminated: %v", err)
	}
	ids = instanceIDSet(list)
	if total != 5 || len(ids) != 5 {
		t.Errorf("terminated list total=%d ids=%v, want 5", total, ids)
	}
	for _, id := range []string{"i-void-old", "i-void-new", "i-term", "i-null", "i-free"} {
		if !ids[id] {
			t.Errorf("terminated list missing %s: %v", id, ids)
		}
	}
	for _, id := range []string{"i-rej-old", "i-rej-colon", "i-rej-full", "i-wd-old", "i-wd-new"} {
		if ids[id] {
			t.Errorf("terminated list should exclude %s: %v", id, ids)
		}
	}
}

// 机器码条件不得把 returned 的匹配扩大成 returned_void；含 _ 的码必须转义。
func TestEndReasonCodeCondition_Boundaries(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance)
	d := NewInstanceDAOWithQuery(q)
	endReasonSeedInstances(t, d, time.Now())
	db := q.WfInstance.UnderlyingDB()

	countMatching := func(code string) int64 {
		t.Helper()
		cond, args := endReasonCodeCondition("end_reason", code)
		var n int64
		if err := db.Raw("SELECT COUNT(*) FROM wf_instance WHERE "+cond, args...).Scan(&n).Error; err != nil {
			t.Fatalf("query condition for %q: %v", code, err)
		}
		return n
	}
	if got := countMatching("returned"); got != 0 {
		t.Errorf("code returned matched %d rows, want 0 (must not match returned_void)", got)
	}
	if got := countMatching(constants.EndReasonCodeReturnedVoid); got != 2 {
		t.Errorf("code returned_void matched %d rows, want 2 (underscore must be escaped)", got)
	}
	if got := countMatching(constants.EndReasonCodeRejected); got != 3 {
		t.Errorf("code rejected matched %d rows, want 3", got)
	}
	if got := countMatching(""); got != 0 {
		t.Errorf("empty code matched %d rows, want 0", got)
	}
}

// ListByTaskConditions：EndReasonCodes/EndReasonExcludeCodes 与旧字段叠加语义。
func TestInstanceDAO_ListByTaskConditions_EndReasonCodes(t *testing.T) {
	q := newTestQuery(t, ddlWfInstance, ddlWfTask, ddlWfHiInstance, ddlWfHiTask)
	d := NewInstanceDAOWithQuery(q)
	ctx := context.Background()
	endReasonSeedInstances(t, d, time.Now())
	assignee := "u1"
	seedTask := func(taskID, instID string) {
		t.Helper()
		if err := q.WfTask.Create(&model.WfTask{
			ID: taskID, ProcessInstanceID: &instID, TaskDefKey: "n1", Name: "审批",
			TaskType: "user_task", Status: "completed", Assignee: &assignee, TenantID: "t1",
		}); err != nil {
			t.Fatalf("seed task %s: %v", taskID, err)
		}
	}
	seedTask("tk-rej-old", "i-rej-old")
	seedTask("tk-rej-colon", "i-rej-colon")
	seedTask("tk-rej-full", "i-rej-full")
	seedTask("tk-wd-old", "i-wd-old")
	seedTask("tk-void-old", "i-void-old")
	seedTask("tk-void-new", "i-void-new")
	seedTask("tk-null", "i-null")

	listByCodes := func(codes, excludeCodes []string) map[string]bool {
		t.Helper()
		instances, _, err := d.ListByTaskConditions(ctx, &dto.TaskQuery{
			Assignee: "u1", TenantID: "t1",
			InstanceStatuses:      []string{"terminated"},
			EndReasonCodes:        codes,
			EndReasonExcludeCodes: excludeCodes,
			PageRequest:           dto.PageRequest{Status: []string{"completed"}},
		})
		if err != nil {
			t.Fatalf("ListByTaskConditions: %v", err)
		}
		return instanceIDSet(instances)
	}

	got := listByCodes([]string{constants.EndReasonCodeRejected}, nil)
	if len(got) != 3 || !got["i-rej-old"] || !got["i-rej-colon"] || !got["i-rej-full"] || got["i-void-old"] {
		t.Errorf("rejected codes result = %v", got)
	}
	got = listByCodes(nil, []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn})
	if len(got) != 3 || !got["i-void-old"] || !got["i-void-new"] || !got["i-null"] || got["i-rej-old"] || got["i-wd-old"] {
		t.Errorf("exclude codes result = %v, want i-void-old/i-void-new/i-null", got)
	}
}

func instanceIDSet(instances []*model.WfInstance) map[string]bool {
	out := make(map[string]bool, len(instances))
	for _, in := range instances {
		out[in.ID] = true
	}
	return out
}
