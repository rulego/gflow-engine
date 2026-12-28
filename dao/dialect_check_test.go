//go:build dialectcheck

// 三种方言真实库回归（发版前执行，会在临时库 gflow_dao_check 上自建表并在结束时删除）：
//   CHECK_DIALECT=mysql    GOWORK=off go test ./dao -tags dialectcheck -run TestDialectCheck -v
//   CHECK_DIALECT=postgres GOWORK=off go test ./dao -tags dialectcheck -run TestDialectCheck -v
//   达梦（19 服务器实例）：
//   TEST_DM_DSN=dm://user:pass@host:5236?schema=XXX GOWORK=off go test -tags dmtest -p 1 ./dao/...
// 默认连接本地 MySQL(root:root)/PG(postgres:postgres)，可用 CHECK_MYSQL_ADMIN_DSN /
// CHECK_PG_ADMIN_DSN 覆盖管理员连接串。

package dao

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const checkDBName = "gflow_dao_check"

// splitSQLStatements 剥离 -- 行注释后按分号切分（单引号字符串内的分号不切）。
func splitSQLStatements(script string) []string {
	var lines []string
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		lines = append(lines, line)
	}
	text := strings.Join(lines, "\n")
	var out []string
	var cur strings.Builder
	inStr := false
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c == '\'' {
			if inStr && i+1 < len(text) && text[i+1] == '\'' {
				cur.WriteByte(c)
				cur.WriteByte(text[i+1])
				i++
				continue
			}
			inStr = !inStr
		}
		if c == ';' && !inStr {
			if s := strings.TrimSpace(cur.String()); s != "" {
				out = append(out, s)
			}
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	if s := strings.TrimSpace(cur.String()); s != "" {
		out = append(out, s)
	}
	return out
}

func openCheckDB(t *testing.T, dialect string) *gorm.DB {
	t.Helper()
	var adminDSN, checkDSN, scriptPath string
	var adminDialector, dialector gorm.Dialector
	switch dialect {
	case "mysql":
		adminDSN = os.Getenv("CHECK_MYSQL_ADMIN_DSN")
		if adminDSN == "" {
			adminDSN = "root:root@tcp(127.0.0.1:3306)/mysql?charset=utf8mb4&parseTime=True&loc=Local"
		}
		checkDSN = strings.Replace(adminDSN, "/mysql?", "/"+checkDBName+"?", 1)
		adminDialector = mysql.Open(adminDSN)
		dialector = mysql.Open(checkDSN)
		scriptPath = "../scripts/00.init_bpm_mysql.sql"
	case "postgres":
		adminDSN = os.Getenv("CHECK_PG_ADMIN_DSN")
		if adminDSN == "" {
			adminDSN = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=postgres sslmode=disable"
		}
		checkDSN = strings.Replace(adminDSN, "dbname=postgres", "dbname="+checkDBName, 1)
		adminDialector = postgres.Open(adminDSN)
		dialector = postgres.Open(checkDSN)
		scriptPath = "../scripts/00.init_bpm_pg.sql"
	default:
		t.Fatalf("unsupported dialect %q", dialect)
	}
	cfg := &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)}
	admin, err := gorm.Open(adminDialector, cfg)
	if err != nil {
		t.Fatalf("open admin %s: %v", dialect, err)
	}
	adminSQL, _ := admin.DB()
	if _, err := adminSQL.Exec("DROP DATABASE IF EXISTS " + checkDBName); err != nil {
		t.Fatalf("drop check db: %v", err)
	}
	if _, err := adminSQL.Exec("CREATE DATABASE " + checkDBName); err != nil {
		t.Fatalf("create check db: %v", err)
	}
	t.Cleanup(func() { _, _ = adminSQL.Exec("DROP DATABASE IF EXISTS " + checkDBName) })

	db, err := gorm.Open(dialector, cfg)
	if err != nil {
		t.Fatalf("open check db: %v", err)
	}
	raw, err := os.ReadFile(scriptPath)
	if err != nil {
		t.Fatalf("read %s: %v", scriptPath, err)
	}
	for _, stmt := range splitSQLStatements(string(raw)) {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("exec ddl %q: %v", stmt[:min(len(stmt), 60)], err)
		}
	}
	return db
}

// TestDialectCheck 在真实 MySQL / PostgreSQL 上验证改造后的全部列表 SQL
// （含任务驱动与实例驱动两条分页路径、计数、桶计数）与旧整行实现结果一致。
func TestDialectCheck(t *testing.T) {
	dialect := os.Getenv("CHECK_DIALECT")
	if dialect == "" {
		t.Skip("set CHECK_DIALECT=mysql|postgres")
	}
	db := openCheckDB(t, dialect)
	d := NewInstanceDAOWithQuery(query.Use(db))
	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	u1, role := "u1", "role-1"
	rejected := "rejected: 金额超标"
	withdrawn := "withdrawn: 撤回"

	for _, in := range []*model.WfInstance{
		{ID: "r1", ProcessID: "p1", BusinessKey: strPtr("BK1"), Name: "报销单A", Status: "active", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(1 * time.Minute)},
		{ID: "r2", ProcessID: "p1", BusinessKey: strPtr("BK2"), Name: "请假单B", Status: "active", TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(2 * time.Minute)},
		{ID: "r3", ProcessID: "p1", BusinessKey: strPtr("BK3"), Name: "采购单C", Status: "active", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(3 * time.Minute)},
		{ID: "r4", ProcessID: "p1", BusinessKey: strPtr("BK4"), Name: "已删单D", Status: "deleted", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(4 * time.Minute)},
	} {
		if err := d.Create(ctx, in); err != nil {
			t.Fatalf("seed run %s: %v", in.ID, err)
		}
	}
	completed, returned := "completed", "returned"
	for _, in := range []*model.WfHiInstance{
		{ID: "h1", ProcessID: "p1", BusinessKey: strPtr("BKH1"), Name: "报销单H1", Status: "completed", TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(5 * time.Minute)},
		{ID: "h2", ProcessID: "p1", BusinessKey: strPtr("BKH2"), Name: "拒绝单H2", Status: "terminated", EndReason: &rejected, TenantID: "t1", StartUserID: "s1", CreatedAt: base.Add(6 * time.Minute)},
		{ID: "h3", ProcessID: "p1", BusinessKey: strPtr("BKH3"), Name: "撤回单H3", Status: "terminated", EndReason: &withdrawn, TenantID: "t1", StartUserID: "s2", CreatedAt: base.Add(7 * time.Minute)},
	} {
		if err := d.Query.WfHiInstance.Create(in); err != nil {
			t.Fatalf("seed hi %s: %v", in.ID, err)
		}
	}
	instRef := func(id string) *string { return &id }
	for _, tk := range []*model.WfTask{
		{ID: "t1", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t1b", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "复核", TaskType: "user_task", Status: completed, Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t2", ProcessInstanceID: instRef("r2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "active", Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "t3", ProcessInstanceID: instRef("r3"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: "pending", TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
	} {
		if err := d.Query.WfTask.Create(tk); err != nil {
			t.Fatalf("seed task %s: %v", tk.ID, err)
		}
	}
	if err := d.Query.WfTaskAssignee.Create(&model.WfTaskAssignee{ID: "ca1", TaskID: "t3", EntityType: "role", EntityID: role, TenantID: "t1", CreatedAt: base}); err != nil {
		t.Fatalf("seed candidate: %v", err)
	}
	if err := d.Query.WfHiTask.Create(&model.WfHiTask{ID: "ht1", ProcessInstanceID: instRef("r1"), ProcessID: "p1", Name: "审批", TaskType: "forward", Status: completed, EndReason: &completed, CreatedBy: u1, PrevAssignee: &u1, CreatedAt: base, EndedAt: &base, TenantID: "t1"}); err != nil {
		t.Fatalf("seed trace: %v", err)
	}
	for _, tk := range []*model.WfHiTask{
		{ID: "hh1", ProcessInstanceID: instRef("h1"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh2", ProcessInstanceID: instRef("h2"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: completed, Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
		{ID: "hh3", ProcessInstanceID: instRef("h3"), ProcessID: "p1", Name: "审批", TaskType: "user_task", Status: returned, Assignee: strPtr(u1), TenantID: "t1", CreatedBy: "sys", CreatedAt: base},
	} {
		if err := d.Query.WfHiTask.Create(tk); err != nil {
			t.Fatalf("seed hi task %s: %v", tk.ID, err)
		}
	}

	// 1) 管理端/我的申请合并分页对账
	from := base.Add(2 * time.Minute)
	to := base.Add(7 * time.Minute)
	unionCases := []*InstanceUnionPageRequest{
		{TenantID: "t1", Limit: 10},
		{TenantID: "t1", Limit: 2, Offset: 2},
		{TenantID: "t1", StartUserID: "s1", Limit: 10},
		{TenantID: "t1", Statuses: []string{"completed"}, Limit: 10},
		{TenantID: "t1", Keyword: "报销", Limit: 10},
		{TenantID: "t1", ProcessIDs: []string{"p1"}, Limit: 10},
		{TenantID: "t1", StartTimeFrom: &from, StartTimeTo: &to, Limit: 10},
		{TenantID: "t1", EndReasonCodes: []string{"rejected"}, Limit: 10},
		{TenantID: "t1", EndReasonExcludeCodes: []string{"withdrawn"}, Limit: 10},
	}
	for i, req := range unionCases {
		wantIDs, wantTotal := legacyUnionPagination(t, d, req)
		list, total, err := d.GetInstancesUnionPaginationWithFilter(ctx, req)
		if err != nil {
			t.Fatalf("[%s] union case %d: %v", dialect, i, err)
		}
		gotIDs := make([]string, 0, len(list))
		for _, in := range list {
			gotIDs = append(gotIDs, in.ID)
		}
		if total != wantTotal || fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
			t.Fatalf("[%s] union case %d mismatch: got total=%d ids=%v want total=%d ids=%v", dialect, i, total, gotIDs, wantTotal, wantIDs)
		}
	}

	// 2) 任务维度列表对账（任务驱动 + 实例驱动两条路径）
	taskCases := []*dto.TaskQuery{
		{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}},
		{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 2, PageSize: 1, OrderDesc: true}},
		{Assignee: u1, TraceUser: u1, TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10}},
		{Assignee: u1, CandidateUser: u1, CandidateRoleIDs: []string{role}, TenantID: "t1", InstanceStatuses: []string{"active"}, PageRequest: dto.PageRequest{Status: []string{"pending", "active"}, Page: 1, PageSize: 10, OrderDesc: true}},
		{Assignee: u1, TraceUser: u1, Keyword: "报销", TenantID: "t1", PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}},
		{Assignee: u1, TraceUser: u1, TenantID: "t1", InstanceStatuses: []string{"completed"}, PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}},
		{Assignee: u1, TraceUser: u1, TenantID: "t1", EndReasonCodes: []string{"rejected"}, PageRequest: dto.PageRequest{Status: []string{completed, returned}, Page: 1, PageSize: 10, OrderDesc: true}},
	}
	for i, req := range taskCases {
		legacyReq := *req
		legacyReq.PageRequest = req.PageRequest
		wantList, wantTotal, err := d.listByTaskConditionsLegacy(ctx, &legacyReq, buildTaskInstanceQuery(&legacyReq))
		if err != nil {
			t.Fatalf("[%s] task case %d legacy: %v", dialect, i, err)
		}
		wantIDs := make([]string, 0, len(wantList))
		for _, in := range wantList {
			wantIDs = append(wantIDs, in.ID)
		}
		for _, threshold := range []int64{20000, 0} {
			taskPageInstanceDrivenThreshold = threshold
			newReq := *req
			newReq.PageRequest = req.PageRequest
			gotList, gotTotal, err := d.ListByTaskConditions(ctx, &newReq)
			if err != nil {
				t.Fatalf("[%s] task case %d threshold=%d: %v", dialect, i, threshold, err)
			}
			gotIDs := make([]string, 0, len(gotList))
			for _, in := range gotList {
				gotIDs = append(gotIDs, in.ID)
			}
			if gotTotal != wantTotal || fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) {
				t.Fatalf("[%s] task case %d threshold=%d mismatch: got total=%d ids=%v want total=%d ids=%v", dialect, i, threshold, gotTotal, gotIDs, wantTotal, wantIDs)
			}
		}
	}
	taskPageInstanceDrivenThreshold = 20000

	// 3) 桶计数窄列化
	ibuckets, err := d.CountInstancesUnionByBuckets(ctx, "t1", "", "", "", nil, nil, []InstanceStatusBucket{
		{Name: "total"}, {Name: "active", Statuses: []string{"active"}}, {Name: "completed", Statuses: []string{"completed"}},
	})
	if err != nil {
		t.Fatalf("[%s] instance buckets: %v", dialect, err)
	}
	if ibuckets["total"] != 6 || ibuckets["active"] != 3 || ibuckets["completed"] != 1 {
		t.Fatalf("[%s] instance buckets = %v, want total=6 active=3 completed=1", dialect, ibuckets)
	}
	tbuckets, err := d.CountTaskInstancesByBuckets(ctx, &dto.TaskQuery{
		Assignee: u1, TraceUser: u1, TenantID: "t1",
		PageRequest: dto.PageRequest{Status: []string{completed, returned}},
	}, []InstanceStatusBucket{{Name: "total"}, {Name: "active", Statuses: []string{"active"}}, {Name: "completed", Statuses: []string{"completed"}}})
	if err != nil {
		t.Fatalf("[%s] task buckets: %v", dialect, err)
	}
	if tbuckets["total"] != 4 || tbuckets["active"] != 1 || tbuckets["completed"] != 1 {
		t.Fatalf("[%s] task buckets = %v, want total=4 active=1 completed=1", dialect, tbuckets)
	}
}
