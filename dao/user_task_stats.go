package dao

import (
	"context"
	"time"

	"github.com/rulego/gflow-engine/types/enums"
	"gorm.io/gorm"
)

// UserCompletedAggregate 个人已完成任务聚合结果（审批统计页用）。
// 口径与旧的内存聚合保持一致：duration <= 0 或 NULL 不参与时长均值/极值，
// 超时按 ended_at > due_date 判，拒绝/通过按任务层 end_reason 精确值判。
type UserCompletedAggregate struct {
	Total       int64 `gorm:"column:total"`
	DurationSum int64 `gorm:"column:duration_sum"`
	DurationCnt int64 `gorm:"column:duration_cnt"`
	DurationMin int64 `gorm:"column:duration_min"`
	DurationMax int64 `gorm:"column:duration_max"`
	Overtime    int64 `gorm:"column:overtime"`
	Rejected    int64 `gorm:"column:rejected"`
	Approved    int64 `gorm:"column:approved"`
}

// UserCompletedDayProcessRow 个人已完成任务按「完成日 + 流程定义」分组的计数行。
type UserCompletedDayProcessRow struct {
	Day       string `gorm:"column:day_bucket"`
	ProcessID string `gorm:"column:process_id"`
	Count     int64  `gorm:"column:cnt"`
}

// userCompletedWhere 拼个人已完成任务的过滤段与参数。
// excludeCC=true 时剔除抄送任务（approval_type=cc 创建即完成，不算"我办理的"）。
func userCompletedWhere(tenantID, assignee string, from, to *time.Time, excludeCC bool) (string, []interface{}) {
	cond := " WHERE tenant_id = ? AND assignee = ? AND status = ?"
	args := []interface{}{tenantID, assignee, string(enums.TaskStatusCompleted)}
	if excludeCC {
		cond += " AND approval_type <> ?"
		args = append(args, string(enums.ApprovalTypeCC))
	}
	if from != nil {
		cond += " AND ended_at >= ?"
		args = append(args, *from)
	}
	if to != nil {
		cond += " AND ended_at <= ?"
		args = append(args, *to)
	}
	return cond, args
}

// dateBucketExpr 按方言取「完成日」文本表达式（YYYY-MM-DD）。
func dateBucketExpr(db *gorm.DB, col string) string {
	switch db.Dialector.Name() {
	case "mysql":
		return "DATE_FORMAT(" + col + ", '%Y-%m-%d')"
	case "postgres", "dm", "dameng":
		return "TO_CHAR(" + col + ", 'YYYY-MM-DD')"
	default:
		// SQLite（单测）：时间列以 RFC3339 文本存储，直接截前 10 位取日期
		return "substr(" + col + ", 1, 10)"
	}
}

func aggregateUserCompleted(ctx context.Context, db *gorm.DB, table, tenantID, assignee string, from, to *time.Time, excludeCC bool) (*UserCompletedAggregate, error) {
	where, whereArgs := userCompletedWhere(tenantID, assignee, from, to, excludeCC)
	sql := "SELECT COUNT(*) AS total, " +
		"COALESCE(SUM(CASE WHEN duration > 0 THEN duration ELSE 0 END), 0) AS duration_sum, " +
		"COALESCE(SUM(CASE WHEN duration > 0 THEN 1 ELSE 0 END), 0) AS duration_cnt, " +
		"COALESCE(MIN(CASE WHEN duration > 0 THEN duration END), 0) AS duration_min, " +
		"COALESCE(MAX(CASE WHEN duration > 0 THEN duration END), 0) AS duration_max, " +
		"COALESCE(SUM(CASE WHEN due_date IS NOT NULL AND ended_at > due_date THEN 1 ELSE 0 END), 0) AS overtime, " +
		"COALESCE(SUM(CASE WHEN end_reason = ? THEN 1 ELSE 0 END), 0) AS rejected, " +
		"COALESCE(SUM(CASE WHEN end_reason = ? THEN 1 ELSE 0 END), 0) AS approved " +
		"FROM " + table + where
	args := append([]interface{}{string(enums.ApprovalResultRejected), string(enums.ApprovalResultApproved)}, whereArgs...)
	var agg UserCompletedAggregate
	if err := db.WithContext(ctx).Raw(sql, args...).Scan(&agg).Error; err != nil {
		return nil, err
	}
	return &agg, nil
}

func groupUserCompletedByDayProcess(ctx context.Context, db *gorm.DB, table, tenantID, assignee string, from, to *time.Time, excludeCC bool) ([]UserCompletedDayProcessRow, error) {
	where, whereArgs := userCompletedWhere(tenantID, assignee, from, to, excludeCC)
	dayExpr := dateBucketExpr(db, "ended_at")
	sql := "SELECT " + dayExpr + " AS day_bucket, process_id, COUNT(*) AS cnt FROM " + table + where +
		" GROUP BY " + dayExpr + ", process_id"
	var rows []UserCompletedDayProcessRow
	if err := db.WithContext(ctx).Raw(sql, whereArgs...).Scan(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}

// AggregateUserCompleted 运行时任务表个人已完成任务聚合。
func (d *TaskDAO) AggregateUserCompleted(ctx context.Context, tenantID, assignee string, from, to *time.Time, excludeCC bool) (*UserCompletedAggregate, error) {
	return aggregateUserCompleted(ctx, d.Query.WfTask.UnderlyingDB(), "wf_task", tenantID, assignee, from, to, excludeCC)
}

// GroupUserCompletedByDayProcess 运行时任务表按日+流程分组计数。
func (d *TaskDAO) GroupUserCompletedByDayProcess(ctx context.Context, tenantID, assignee string, from, to *time.Time, excludeCC bool) ([]UserCompletedDayProcessRow, error) {
	return groupUserCompletedByDayProcess(ctx, d.Query.WfTask.UnderlyingDB(), "wf_task", tenantID, assignee, from, to, excludeCC)
}

// AggregateUserCompleted 历史任务表个人已完成任务聚合。
func (d *HiTaskDAO) AggregateUserCompleted(ctx context.Context, tenantID, assignee string, from, to *time.Time, excludeCC bool) (*UserCompletedAggregate, error) {
	return aggregateUserCompleted(ctx, d.Query.WfHiTask.UnderlyingDB(), "wf_hi_task", tenantID, assignee, from, to, excludeCC)
}

// GroupUserCompletedByDayProcess 历史任务表按日+流程分组计数。
func (d *HiTaskDAO) GroupUserCompletedByDayProcess(ctx context.Context, tenantID, assignee string, from, to *time.Time, excludeCC bool) ([]UserCompletedDayProcessRow, error) {
	return groupUserCompletedByDayProcess(ctx, d.Query.WfHiTask.UnderlyingDB(), "wf_hi_task", tenantID, assignee, from, to, excludeCC)
}
