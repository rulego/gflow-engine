package dao

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
)

// 个人任务实例游标分页（已办/抄送）：同一实例可能被当前用户命中多条任务行
// （多节点审批、会签子任务），所以分页键落在实例级「我最近一次处理的时刻」：
// 先按实例取 MAX(t.ended_at)，再以 (最近处理时间, 实例ID) 倒序 keyset 翻页。
// 这样翻页不重不漏，也不需要 page/offset 从头扫描。

// userTaskCursorRow 实例级游标键：实例 ID + 该实例在本分支的最近处理时间。
type userTaskCursorRow struct {
	InstanceID string
	SortTime   time.Time
}

// parseCursorTimeString 解析聚合列 MAX(ended_at) 的扫描文本：各驱动对聚合
// 时间列的文本形态不同（RFC3339 / 带偏移的日期时间），按常见布局统一解析。
func parseCursorTimeString(s string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	} {
		if parsed, err := time.Parse(layout, s); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported cursor sort time format %q", s)
}

// EncodeUserTaskCursor 编码游标：base64(RFC3339Nano\x00实例ID)。
func EncodeUserTaskCursor(t time.Time, instanceID string) string {
	raw := t.UTC().Format(time.RFC3339Nano) + "\x00" + instanceID
	return base64.StdEncoding.EncodeToString([]byte(raw))
}

// DecodeUserTaskCursor 解码游标；空串或坏值返回 ok=false。
func DecodeUserTaskCursor(cursor string) (time.Time, string, bool) {
	if cursor == "" {
		return time.Time{}, "", false
	}
	raw, err := base64.StdEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", false
	}
	s := string(raw)
	idx := strings.IndexByte(s, 0)
	if idx <= 0 || idx >= len(s)-1 {
		return time.Time{}, "", false
	}
	t, err := time.Parse(time.RFC3339Nano, s[:idx])
	if err != nil {
		return time.Time{}, "", false
	}
	return t, s[idx+1:], true
}

// userTaskCursorBranch 一条来源分支的分页 SQL：task 子查询先按实例归并出
// 最近处理时间，外层 join 实例表套实例条件（删除/状态桶/关键字），再走游标。
type userTaskCursorBranch struct {
	instanceTable string
	sql           string
	args          []interface{}
}

// buildUserTaskCursorBranches 按任务维度查询的三个分支生成分组分页 SQL。
// 参数顺序必须与 SQL 文本一致：task 子查询条件在前，实例条件随后，游标
// 条件由调用方按实际有无游标追加。
func buildUserTaskCursorBranches(req *dto.TaskQuery, tq taskInstanceQuery) []userTaskCursorBranch {
	tenant := req.TenantID
	// task 子查询统一先带租户：让 (tenant_id, assignee, status, ended_at, ...)
	// 复合索引能直接命中，不靠外层实例join回推。
	taskBase := " AND t.tenant_id = ?"
	runTaskArgs := concatArgs([]interface{}{tenant}, tq.taskArgs, tq.timeArgs, tq.runTaskArgs)
	histTaskArgs := concatArgs([]interface{}{tenant}, tq.taskArgs, tq.timeArgs, tq.histTaskArgs)

	branches := []userTaskCursorBranch{
		{
			instanceTable: "wf_instance",
			sql: "SELECT i.id AS instance_id, g.sort_time AS sort_time FROM wf_instance i JOIN (" +
				"SELECT t.process_instance_id AS pid, MAX(t.ended_at) AS sort_time FROM wf_task t WHERE 1=1" +
				taskBase + tq.taskConditions + tq.timeConditions + tq.runTaskCond +
				" GROUP BY t.process_instance_id) g ON g.pid = i.id WHERE 1=1" + tq.instConditions,
			args: concatArgs(runTaskArgs, tq.instArgs),
		},
		{
			instanceTable: "wf_hi_instance",
			sql: "SELECT i.id AS instance_id, g.sort_time AS sort_time FROM wf_hi_instance i JOIN (" +
				"SELECT t.process_instance_id AS pid, MAX(t.ended_at) AS sort_time FROM wf_hi_task t WHERE 1=1" +
				taskBase + tq.taskConditions + tq.timeConditions + tq.histTaskCond +
				" GROUP BY t.process_instance_id) g ON g.pid = i.id WHERE 1=1" + tq.instConditions,
			args: concatArgs(histTaskArgs, tq.instArgs),
		},
	}
	if tq.traceUser != "" {
		traceArgs := concatArgs([]interface{}{tenant}, tq.timeArgs, []interface{}{
			string(constants.TaskTypeForward), string(constants.TaskTypeReassign), tq.traceUser,
		})
		branches = append(branches, userTaskCursorBranch{
			instanceTable: "wf_instance",
			sql: "SELECT i.id AS instance_id, g.sort_time AS sort_time FROM wf_instance i JOIN (" +
				"SELECT t.process_instance_id AS pid, MAX(t.ended_at) AS sort_time FROM wf_hi_task t WHERE 1=1" +
				" AND t.tenant_id = ?" + tq.timeConditions + " AND t.task_type IN (?,?) AND t.prev_assignee = ?" +
				" GROUP BY t.process_instance_id) g ON g.pid = i.id WHERE 1=1" + tq.instConditions,
			args: concatArgs(traceArgs, tq.instArgs),
		})
	}
	return branches
}

// ListUserTaskInstancesCursor 个人任务实例游标分页：按实例最近处理时间倒序，
// 返回本页实例（按页序）、下一页游标与是否还有更多。limit+1 判 hasMore。
func (d *InstanceDAO) ListUserTaskInstancesCursor(ctx context.Context, req *dto.TaskQuery, cursorTime time.Time, cursorID string, limit int) ([]*model.WfInstance, string, bool, error) {
	if req == nil {
		req = &dto.TaskQuery{}
	}
	if req.TenantID == "" {
		return nil, "", false, errors.New("tenantID required")
	}
	if limit <= 0 {
		limit = dto.DefaultPageSize
	}
	tq := buildTaskInstanceQuery(req)
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)
	rowsByID := make(map[string]time.Time)
	for _, br := range buildUserTaskCursorBranches(req, tq) {
		sql := br.sql
		args := append([]interface{}{}, br.args...)
		if cursorID != "" {
			sql += " AND (g.sort_time < ? OR (g.sort_time = ? AND i.id < ?))"
			args = append(args, cursorTime, cursorTime, cursorID)
		}
		sql += " ORDER BY g.sort_time DESC, i.id DESC LIMIT ?"
		args = append(args, limit+1)
		var rows []struct {
			InstanceID string `gorm:"column:instance_id"`
			SortTime   string `gorm:"column:sort_time"`
		}
		if err := db.Raw(sql, args...).Scan(&rows).Error; err != nil {
			return nil, "", false, fmt.Errorf("failed to scan user task cursor branch: %w", err)
		}
		for _, r := range rows {
			if r.InstanceID == "" {
				continue
			}
			sortTime, perr := parseCursorTimeString(r.SortTime)
			if perr != nil {
				return nil, "", false, perr
			}
			if prev, ok := rowsByID[r.InstanceID]; !ok || sortTime.After(prev) {
				rowsByID[r.InstanceID] = sortTime
			}
		}
	}
	merged := make([]userTaskCursorRow, 0, len(rowsByID))
	for id, t := range rowsByID {
		merged = append(merged, userTaskCursorRow{InstanceID: id, SortTime: t})
	}
	sort.Slice(merged, func(i, j int) bool {
		if !merged[i].SortTime.Equal(merged[j].SortTime) {
			return merged[i].SortTime.After(merged[j].SortTime)
		}
		return merged[i].InstanceID > merged[j].InstanceID
	})
	hasMore := len(merged) > limit
	if hasMore {
		merged = merged[:limit]
	}
	ids := make([]string, 0, len(merged))
	for _, r := range merged {
		ids = append(ids, r.InstanceID)
	}
	list, err := fetchInstancesByIDs(ctx, db, ids)
	if err != nil {
		return nil, "", false, err
	}
	nextCursor := ""
	if hasMore && len(merged) > 0 {
		last := merged[len(merged)-1]
		nextCursor = EncodeUserTaskCursor(last.SortTime, last.InstanceID)
	}
	return list, nextCursor, hasMore, nil
}
