// This file holds the platform-level query extensions on TaskServiceImpl:
// ScanOverdueTasks (cross-tenant overdue sweep for host-side schedulers) and
// GetClaimableTasks / GetClaimableInstanceIDs (claimable tasks for todo lists).

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// ScanOverdueTasks 跨租户扫描已过 dueDate 的 active/pending 任务（平台级巡检）。
// 供宿主应用跑定时逾期提醒，替代绕过引擎直接扫 wf_task 的裸 SQL。
// limit<=0 按 500 处理，防止单轮拖垮数据库。
func (s *TaskServiceImpl) ScanOverdueTasks(ctx context.Context, limit int) ([]*model.WfTask, error) {
	if limit <= 0 {
		limit = 500
	}
	now := clockOf(s.workflowEngine).Now()
	q := &dto.TaskQuery{
		// TenantID 留空：不限租户。DAO 对空 TenantID 不加过滤条件。
		DueDateBefore: &now,
		// 只巡检活跃实例：挂起实例的任务冻结在原地，超时提醒与超时自动办理
		// 都不应在其上触发。
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		// 会签父子任务的 due_date 相同，只按 due_date 排序时并列行跨页会漏，id 作第二排序键
		SecondaryOrderByID: true,
		PageRequest: dto.PageRequest{
			OrderBy: "due_date",
			Status:  []string{string(enums.TaskStatusActive), string(enums.TaskStatusPending)},
		},
	}
	// 翻页取到 limit 条为止：DAO 分页被 MaxPageSize=200 硬截断且按截断后的
	// PageSize 计算 offset，逐页改页大小会让后续 offset 与页号错位（反复取同一段、
	// 尾部任务扫不到）。页大小固定，超出的条数在末尾裁剪；扫描期间任务行在增减，
	// 翻页可能错位，仍按 ID 去重。
	var all []*model.WfTask
	seen := make(map[string]bool)
	for page := 1; len(all) < limit; page++ {
		pageQuery := *q
		pageQuery.Page = page
		pageQuery.PageSize = TaskFetchAllPageSize
		tasks, total, err := s.taskDAO.List(ctx, &pageQuery)
		if err != nil {
			return nil, fmt.Errorf("failed to scan overdue tasks: %w", err)
		}
		for _, t := range tasks {
			if !seen[t.ID] {
				seen[t.ID] = true
				all = append(all, t)
			}
		}
		if int64(len(all)) >= total || len(tasks) == 0 {
			break
		}
	}
	if len(all) > limit {
		all = all[:limit]
	}
	return filterOverdueTasks(all, now), nil
}

// ScanUpcomingDueTasks 扫描未到期、但 due 已落进到期前预警窗口的任务（跨租户
// 平台级巡检），供宿主定时驱动 RunDueReminders 派发 due_soon 预警。与
// ScanOverdueTasks 同构：只巡检活跃实例、due_date 排序 + id 第二排序键防并列
// 跨页漏行、扫描期间翻页错位按 ID 去重。limit<=0 按 500 处理。
func (s *TaskServiceImpl) ScanUpcomingDueTasks(ctx context.Context, limit int, now time.Time) ([]*model.WfTask, error) {
	if limit <= 0 {
		limit = 500
	}
	horizon := now.Add(DueRemindScanHorizon)
	q := &dto.TaskQuery{
		// TenantID 留空：不限租户。DAO 对空 TenantID 不加过滤条件。
		DueDateBefore: &horizon,
		DueDateAfter:  &now,
		// 只巡检活跃实例：挂起实例的任务冻结在原地，不提醒。
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		// 状态集与逾期巡检一致（active/pending）；due_date 升序让最先到期的优先。
		SecondaryOrderByID: true,
		PageRequest: dto.PageRequest{
			OrderBy: "due_date",
			Status:  []string{string(enums.TaskStatusActive), string(enums.TaskStatusPending)},
		},
	}
	var all []*model.WfTask
	seen := make(map[string]bool)
	for page := 1; len(all) < limit; page++ {
		pageQuery := *q
		pageQuery.Page = page
		pageQuery.PageSize = TaskFetchAllPageSize
		tasks, total, err := s.taskDAO.List(ctx, &pageQuery)
		if err != nil {
			return nil, fmt.Errorf("failed to scan upcoming due tasks: %w", err)
		}
		for _, t := range tasks {
			if !seen[t.ID] {
				seen[t.ID] = true
				all = append(all, t)
			}
		}
		if int64(len(all)) >= total || len(tasks) == 0 {
			break
		}
	}
	if len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

// GetClaimableTasks 当前用户可认领的任务行：无 assignee 且在候选人池的 pending 任务，
// instanceIDs 为空表示不限实例。不带 variables。
func (s *TaskServiceImpl) GetClaimableTasks(ctx context.Context, actor Actor, instanceIDs []string) ([]*model.WfTask, error) {
	ctx = bindActor(ctx, actor)
	userID, tenantID := actor.UserID, actor.TenantID
	if userID == "" || tenantID == "" {
		return nil, fmt.Errorf("userID and tenantID cannot be empty: %w", ErrValidation)
	}

	q := &dto.TaskQuery{
		TenantID:         tenantID,
		CandidateUser:    userID,
		CandidateRoleIDs: s.candidateRoleIDs(ctx, tenantID, userID),
		CandidateDeptIDs: s.candidateDeptIDs(ctx, tenantID, userID),
		// 挂起/失败实例的任务签收会被守卫拒绝，按实例状态过滤，
		// 避免列表标出「待认领」而签收必败
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		OmitVariables:    true,
	}
	q.Status = []string{string(enums.TaskStatusPending)}
	if len(instanceIDs) > 0 {
		q.InstanceIDs = instanceIDs
	}

	// 候选任务量不受单页上限约束，按 total 翻页取全量，漏页会漏掉可认领任务
	var out []*model.WfTask
	for fetched, page := 0, 1; ; page++ {
		q.Page = page
		q.PageSize = TaskFetchAllPageSize
		batch, total, err := s.taskDAO.List(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("failed to query claimable tasks: %w", err)
		}
		fetched += len(batch)
		for _, t := range batch {
			// 候选条件已排除有 assignee 的行，这里防脏数据
			if t != nil && (t.Assignee == nil || *t.Assignee == "") {
				out = append(out, t)
			}
		}
		if int64(fetched) >= total || len(batch) == 0 {
			break
		}
	}
	return out, nil
}

// GetClaimableInstanceIDs 返回存在"当前用户可认领"任务的实例 ID，口径见 GetClaimableTasks。
func (s *TaskServiceImpl) GetClaimableInstanceIDs(ctx context.Context, actor Actor, instanceIDs []string) ([]string, error) {
	tasks, err := s.GetClaimableTasks(ctx, actor, instanceIDs)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(tasks))
	out := make([]string, 0, len(tasks))
	for _, t := range tasks {
		if t.ProcessInstanceID == nil || *t.ProcessInstanceID == "" {
			continue
		}
		instID := *t.ProcessInstanceID
		if _, dup := seen[instID]; dup {
			continue
		}
		seen[instID] = struct{}{}
		out = append(out, instID)
	}
	return out, nil
}
