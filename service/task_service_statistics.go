// This file contains the read-only statistics / list methods on
// TaskServiceImpl: GetTaskList (frontend API list dispatcher), the two
// approval-statistics aggregators (basic counts and the detail aggregator
// with trend / category / efficiency metrics), and the process-level KPI
// aggregators (overview / trend / group) for the admin operations view.

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// GetTaskList 获取任务列表（前端API专用）
func (s *TaskServiceImpl) GetTaskList(ctx context.Context, actor Actor, query *dto.TaskQuery) ([]*model.WfTask, int64, error) {
	ctx = bindActor(ctx, actor)
	if query == nil {
		query = &dto.TaskQuery{}
	}
	// 强制以 actor 租户为查询范围：系统身份空租户＝平台级扫描，非系统空租户 fail-closed。
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	query.TenantID = actor.TenantID
	// QueryTasks 处理 nil query 与历史表路由，避免这里解引用空指针
	return s.QueryTasks(ctx, query)
}

// identityRoleIDs 取用户角色 ID 列表（候选/统计维度共用）。identity 未注入或查询失败返回 nil。
func identityRoleIDs(ctx context.Context, identity IdentityService, tenantID, userID string) []string {
	if identity == nil || userID == "" {
		return nil
	}
	roleIDs, err := identity.GetRoleIDsByUserID(ctx, tenantID, userID)
	if err != nil {
		return nil
	}
	return roleIDs
}

// identityDeptIDs 取用户部门 ID 列表（含非主部门；dept 候选组待办按 department 匹配）。
// identity 未注入或查询失败返回 nil。
func identityDeptIDs(ctx context.Context, identity IdentityService, tenantID, userID string) []string {
	if identity == nil || userID == "" {
		return nil
	}
	deptIDs, err := identity.GetDepartmentIDsByUserID(ctx, tenantID, userID)
	if err != nil {
		return nil
	}
	return deptIDs
}

// candidateRoleIDs 取用户角色 ID 列表（统计候选维度用）。
func (s *TaskServiceImpl) candidateRoleIDs(ctx context.Context, tenantID, userID string) []string {
	return identityRoleIDs(ctx, s.workflowEngine.GetIdentityService(), tenantID, userID)
}

// candidateDeptIDs 取用户部门 ID 列表（统计候选维度用）。
func (s *TaskServiceImpl) candidateDeptIDs(ctx context.Context, tenantID, userID string) []string {
	return identityDeptIDs(ctx, s.workflowEngine.GetIdentityService(), tenantID, userID)
}

// weekStartOf 返回 now 所在周的周一零点（沿用 now 的时区）：周起点取周一，
// 周日归属上一周。统计卡片与明细的「本周」共用同一口径。
func weekStartOf(now time.Time) time.Time {
	todayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	// Weekday：Sunday=0、Monday=1…Saturday=6，换算为距本周一的天数。
	return todayStart.AddDate(0, 0, -((int(now.Weekday()) + 6) % 7))
}

// statisticsDateScope 按注入的 Clock/Location 计算统计日切、周起点与月起点。
// 先把 now 换算到 loc 再取年月日：Clock.Now 返回的时刻未必是 loc 时区（如 UTC）。
func statisticsDateScope(ctx context.Context, engine WorkflowEngine) (now, todayStart, weekStart, monthStart time.Time) {
	clock := clockOf(engine)
	loc := clock.Location(ctx)
	if loc == nil {
		loc = time.Local
	}
	now = clock.Now().In(loc)
	todayStart = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	weekStart = weekStartOf(now)
	monthStart = time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, loc)
	return
}

// GetApprovalStatistics 卡片条无参聚合：覆盖待审批/已审批两页的正确语义。
func (s *TaskServiceImpl) GetApprovalStatistics(ctx context.Context, actor Actor) (map[string]interface{}, error) {
	ctx = bindActor(ctx, actor)
	userID, tenantID := actor.UserID, actor.TenantID
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	if tenantID == "" {
		return nil, fmt.Errorf("tenant ID cannot be empty")
	}

	now, todayStart, weekStart, monthStart := statisticsDateScope(ctx, s.workflowEngine)
	activeStatuses := []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)}
	completedStatus := []string{string(enums.TaskStatusCompleted)}
	roleIDs := s.candidateRoleIDs(ctx, tenantID, userID)
	deptIDs := s.candidateDeptIDs(ctx, tenantID, userID)

	// 待办（已签收 assignee + 候选组未签收）
	_, todoCount, err := s.QueryTasks(ctx, &dto.TaskQuery{
		Assignee: userID, TenantID: tenantID,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		PageRequest:      dto.PageRequest{Status: activeStatuses, PageSize: 1},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query todo tasks: %w", err)
	}
	if candCnt, cerr := s.taskAssigneeDAO.CountCandidateTasks(ctx, tenantID, userID, roleIDs, deptIDs, []string{string(enums.TaskStatusPending)}, nil, nil, string(enums.InstanceStatusActive)); cerr == nil {
		todoCount += candCnt
	}

	// 进行中（已签收 active），供任务页"待领取/进行中"两卡分化
	_, activeCount, err := s.QueryTasks(ctx, &dto.TaskQuery{
		Assignee: userID, TenantID: tenantID,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		PageRequest:      dto.PageRequest{Status: []string{string(enums.TaskStatusActive)}, PageSize: 1},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query active tasks: %w", err)
	}

	// 已办（运行时 + 历史表）
	doneCount, err := s.countTasksBothTables(ctx, userID, tenantID, &dto.TaskQuery{
		PageRequest: dto.PageRequest{Status: completedStatus, PageSize: 1},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query done tasks: %w", err)
	}

	// 抄送
	ccCount, err := s.countCcTasks(ctx, userID, tenantID)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query cc tasks, defaulting to 0")
		ccCount = 0
	}
	// doneCount 排除纯抄送（CC 创建即完成、assignee=被抄送人，不计入"我办理的"）
	doneCount = clampSub(doneCount, ccCount)

	// 我发起的申请
	var myApplicationCount int64
	_, myApplicationCount, err = s.workflowEngine.GetRuntimeService().GetMyApplicationsProcessInstanceList(ctx, actor, 1, 1, "", "", false, "")
	if err != nil {
		logrus.WithError(err).Warn("Failed to query my application count, defaulting to 0")
		myApplicationCount = 0
	}

	// 今日新增待办（今日创建且未完成，含候选）
	_, todayArrived, err := s.QueryTasks(ctx, &dto.TaskQuery{
		Assignee: userID, TenantID: tenantID, CreatedAfter: &todayStart,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		PageRequest:      dto.PageRequest{Status: activeStatuses, PageSize: 1},
	})
	if err != nil {
		logrus.WithError(err).Warn("Failed to query today arrived tasks")
		todayArrived = 0
	}
	if candCnt, cerr := s.taskAssigneeDAO.CountCandidateTasks(ctx, tenantID, userID, roleIDs, deptIDs, []string{string(enums.TaskStatusPending)}, &todayStart, nil); cerr == nil {
		todayArrived += candCnt
	}

	// 当前超时（已签收 active 且 dueDate<now + 候选未签收且逾期）
	overdueCount, err := s.countOverdueActiveTasks(ctx, userID, tenantID, now)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query overdue tasks")
		overdueCount = 0
	}
	if candCnt, cerr := s.taskAssigneeDAO.CountCandidateTasks(ctx, tenantID, userID, roleIDs, deptIDs, []string{string(enums.TaskStatusPending)}, nil, &now, string(enums.InstanceStatusActive)); cerr == nil {
		overdueCount += candCnt
	}

	// 本周处理（completed this week，运行时 + 历史表）
	weekCompleted, err := s.countTasksBothTables(ctx, userID, tenantID, &dto.TaskQuery{
		EndedAfter: &weekStart, PageRequest: dto.PageRequest{Status: completedStatus, PageSize: 1},
	})
	if err != nil {
		logrus.WithError(err).Warn("Failed to query week completed tasks")
		weekCompleted = 0
	}
	// weekCompleted 同样排除本周抄送
	weekCompleted = clampSub(weekCompleted, s.countCcTasksEndedAfter(ctx, userID, tenantID, &weekStart))

	// 本月完成切片：派生通过/拒绝/平均耗时
	monthApproved, monthRejected, _, avgDurationMonth := s.aggregateMonthCompleted(ctx, userID, tenantID, monthStart)

	statistics := map[string]interface{}{
		// 基础计数
		"todoCount":        todoCount,
		"activeCount":      activeCount,
		"doneCount":        doneCount,
		"ccCount":          ccCount,
		"applicationCount": myApplicationCount,
		"totalCount":       todoCount + doneCount + ccCount + myApplicationCount,

		// 语义对齐字段（卡片条使用）
		"overdueCount":     overdueCount,
		"todayArrived":     todayArrived,
		"weekCompleted":    weekCompleted,
		"monthApproved":    monthApproved,
		"monthRejected":    monthRejected,
		"avgDurationMonth": avgDurationMonth,
	}

	return statistics, nil
}

// countTasksBothTables 统计运行时表与历史表的合计数量（归档后任务移入历史表）。
// base 已设好除 Assignee/TenantID/QueryHistory 外的过滤条件。
func (s *TaskServiceImpl) countTasksBothTables(ctx context.Context, userID, tenantID string, base *dto.TaskQuery) (int64, error) {
	runtime := *base
	runtime.Assignee = userID
	runtime.TenantID = tenantID
	_, runtimeCount, err := s.QueryTasks(ctx, &runtime)
	if err != nil {
		return 0, err
	}
	history := runtime
	history.QueryHistory = true
	_, historyCount, err := s.QueryTasks(ctx, &history)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query history table, using runtime count only")
		return runtimeCount, nil
	}
	return runtimeCount + historyCount, nil
}

// countOverdueActiveTasks 当前未完成且已过 dueDate 的任务数。
// 直接走 COUNT 条件查询（DueDateBefore 在 SQL 里做 due_date < now 过滤），
// 不再把全部在办任务拉进内存逐行比较——在办任务多时避免整表传输。
func (s *TaskServiceImpl) countOverdueActiveTasks(ctx context.Context, userID, tenantID string, now time.Time) (int64, error) {
	_, total, err := s.QueryTasks(ctx, &dto.TaskQuery{
		Assignee:         userID,
		TenantID:         tenantID,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		DueDateBefore:    &now,
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
			PageSize: 1,
		},
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

// userStatsDAOs 个人审批统计聚合用的具体 DAO（内置实现持有 query）。
func (s *TaskServiceImpl) userStatsDAOs() (*dao.TaskDAO, *dao.HiTaskDAO) {
	return dao.NewTaskDAOWithQuery(s.taskDAO.Underlying()), dao.NewHiTaskDAOWithQuery(s.hiTaskDAO.Underlying())
}

// mergeUserCompletedAggregate 合并运行时表与历史表的聚合结果（任一为 nil 按空处理）。
func mergeUserCompletedAggregate(a, b *dao.UserCompletedAggregate) dao.UserCompletedAggregate {
	var out dao.UserCompletedAggregate
	for _, part := range []*dao.UserCompletedAggregate{a, b} {
		if part == nil {
			continue
		}
		out.Total += part.Total
		out.DurationSum += part.DurationSum
		out.DurationCnt += part.DurationCnt
		if part.DurationCnt > 0 {
			if out.DurationMin == 0 || part.DurationMin < out.DurationMin {
				out.DurationMin = part.DurationMin
			}
			if part.DurationMax > out.DurationMax {
				out.DurationMax = part.DurationMax
			}
		}
		out.Overtime += part.Overtime
		out.Rejected += part.Rejected
		out.Approved += part.Approved
	}
	return out
}

// aggregateMonthCompleted 本月已完成任务聚合，派生通过/拒绝/总数/平均耗时。
func (s *TaskServiceImpl) aggregateMonthCompleted(ctx context.Context, userID, tenantID string, monthStart time.Time) (approved, rejected, total, avgDuration int64) {
	taskDAO, hiTaskDAO := s.userStatsDAOs()
	rtAgg, err := taskDAO.AggregateUserCompleted(ctx, tenantID, userID, &monthStart, nil, false)
	if err != nil {
		logrus.WithError(err).Warn("Failed to aggregate month completed tasks")
	}
	histAgg, histErr := hiTaskDAO.AggregateUserCompleted(ctx, tenantID, userID, &monthStart, nil, false)
	if histErr != nil {
		logrus.WithError(histErr).Warn("Failed to aggregate month completed tasks from history")
	}
	agg := mergeUserCompletedAggregate(rtAgg, histAgg)
	if agg.DurationCnt > 0 {
		avgDuration = agg.DurationSum / agg.DurationCnt
	}
	return agg.Approved, agg.Rejected, agg.Total, avgDuration
}

// GetApprovalStatisticsDetail 获取明细审批统计（支持时间范围筛选、完成趋势、流程分类分布与效率指标）
func (s *TaskServiceImpl) GetApprovalStatisticsDetail(ctx context.Context, actor Actor, startDate, endDate *time.Time) (map[string]interface{}, error) {
	ctx = bindActor(ctx, actor)
	userID, tenantID := actor.UserID, actor.TenantID
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	if tenantID == "" {
		return nil, fmt.Errorf("tenant ID cannot be empty")
	}

	now, todayStart, weekStart, monthStart := statisticsDateScope(ctx, s.workflowEngine)

	// ========== 基础计数（全局/快照口径，不受日期筛选影响；区间口径见 *InRange 字段） ==========

	// 查询待办任务数量
	todoQuery := &dto.TaskQuery{
		Assignee:         userID,
		TenantID:         tenantID,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
			PageSize: 1,
		},
	}
	_, todoCount, err := s.QueryTasks(ctx, todoQuery)
	if err != nil {
		return nil, fmt.Errorf("failed to query todo tasks: %w", err)
	}
	if s.taskAssigneeDAO != nil {
		if candCnt, cerr := s.taskAssigneeDAO.CountCandidateTasks(ctx, tenantID, userID, s.candidateRoleIDs(ctx, tenantID, userID), s.candidateDeptIDs(ctx, tenantID, userID), []string{string(enums.TaskStatusPending)}, nil, nil, string(enums.InstanceStatusActive)); cerr == nil {
			todoCount += candCnt
		}
	}

	// 查询已办任务数量（运行时表 + 历史表；countTasksBothTables 统一两表口径）
	doneCount, err := s.countTasksBothTables(ctx, userID, tenantID, &dto.TaskQuery{
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusCompleted)},
			PageSize: 1,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query done tasks: %w", err)
	}

	// 抄送给我的任务数量（CC 任务创建即 completed，与 GetApprovalStatistics 同口径）
	ccCount, err := s.countCcTasks(ctx, userID, tenantID)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query cc tasks, defaulting to 0")
		ccCount = 0
	}
	// CC 属抄送而非已办：从 doneCount 中扣除 ccCount（CC 任务创建即 completed，
	// 会同时命中"已完成"过滤），否则 totalCount=todo+done+cc+app 把 CC 各算一次。
	doneCount = clampSub(doneCount, ccCount)

	// 我发起的申请数量（全局，口径与列表页一致）
	var myApplicationCount int64
	_, myApplicationCount, err = s.workflowEngine.GetRuntimeService().GetMyApplicationsProcessInstanceList(ctx, actor, 1, 1, "", "", false, "")
	if err != nil {
		logrus.WithError(err).Warn("Failed to query my application count, defaulting to 0")
		myApplicationCount = 0
	}

	// 我发起的申请数量（按 startDate/endDate 过滤 created_at，统计页"总申请数"卡片用）
	applicationInRange, err := s.workflowEngine.GetRuntimeService().CountMyApplications(ctx, actor, startDate, endDate)
	if err != nil {
		logrus.WithError(err).Warn("Failed to count my applications in range, defaulting to 0")
		applicationInRange = 0
	}

	// 当前逾期任务数（快照值，口径与基础统计一致）
	overdueCount, err := s.countOverdueActiveTasks(ctx, userID, tenantID, now)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query overdue tasks")
		overdueCount = 0
	}
	if s.taskAssigneeDAO != nil {
		if candCnt, cerr := s.taskAssigneeDAO.CountCandidateTasks(ctx, tenantID, userID, s.candidateRoleIDs(ctx, tenantID, userID), s.candidateDeptIDs(ctx, tenantID, userID), []string{string(enums.TaskStatusPending)}, nil, &now, string(enums.InstanceStatusActive)); cerr == nil {
			overdueCount += candCnt
		}
	}

	// 区间内抄送任务数（CC 创建即完成，按 ended_at 落窗）
	var ccCountInRange int64
	if startDate != nil || endDate != nil {
		if n, cerr := s.countTasksBothTables(ctx, userID, tenantID, &dto.TaskQuery{
			ApprovalType: string(enums.ApprovalTypeCC),
			EndedAfter:   startDate,
			EndedBefore:  endDate,
			PageRequest:  dto.PageRequest{Status: []string{string(enums.TaskStatusCompleted)}, PageSize: 1},
		}); cerr != nil {
			logrus.WithError(cerr).Warn("Failed to count cc tasks in range")
		} else {
			ccCountInRange = n
		}
	}

	// ========== 时间段计数（使用当前时间） ==========

	// 今日已完成
	todayQuery := &dto.TaskQuery{
		Assignee:   userID,
		TenantID:   tenantID,
		EndedAfter: &todayStart,
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusCompleted)},
			PageSize: 1,
		},
	}
	_, todayCompletedRuntime, err := s.QueryTasks(ctx, todayQuery)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query today completed tasks")
		todayCompletedRuntime = 0
	}
	todayQuery.QueryHistory = true
	_, todayCompletedHistory, terr := s.QueryTasks(ctx, todayQuery)
	if terr != nil {
		logrus.WithError(terr).Warn("Failed to query today completed tasks from history")
		todayCompletedHistory = 0
	}
	todayCompleted := todayCompletedRuntime + todayCompletedHistory
	todayCompleted = clampSub(todayCompleted, s.countCcTasksEndedAfter(ctx, userID, tenantID, &todayStart))

	// 本周已完成（运行时表 + 历史表）
	weekQuery := &dto.TaskQuery{
		Assignee:   userID,
		TenantID:   tenantID,
		EndedAfter: &weekStart,
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusCompleted)},
			PageSize: 1,
		},
	}
	_, weekCompletedRuntime, err := s.QueryTasks(ctx, weekQuery)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query week completed tasks")
		weekCompletedRuntime = 0
	}
	weekQuery.QueryHistory = true
	_, weekCompletedHistory, werr := s.QueryTasks(ctx, weekQuery)
	if werr != nil {
		logrus.WithError(werr).Warn("Failed to query week completed tasks from history")
		weekCompletedHistory = 0
	}
	weekCompleted := weekCompletedRuntime + weekCompletedHistory
	weekCompleted = clampSub(weekCompleted, s.countCcTasksEndedAfter(ctx, userID, tenantID, &weekStart))

	// 本月已完成（运行时表 + 历史表）
	monthQuery := &dto.TaskQuery{
		Assignee:   userID,
		TenantID:   tenantID,
		EndedAfter: &monthStart,
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusCompleted)},
			PageSize: 1,
		},
	}
	_, monthCompletedRuntime, err := s.QueryTasks(ctx, monthQuery)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query month completed tasks")
		monthCompletedRuntime = 0
	}
	monthQuery.QueryHistory = true
	_, monthCompletedHistory, merr := s.QueryTasks(ctx, monthQuery)
	if merr != nil {
		logrus.WithError(merr).Warn("Failed to query month completed tasks from history")
		monthCompletedHistory = 0
	}
	monthCompleted := monthCompletedRuntime + monthCompletedHistory
	monthCompleted = clampSub(monthCompleted, s.countCcTasksEndedAfter(ctx, userID, tenantID, &monthStart))

	// ========== 日期筛选的已完成任务：SQL 聚合 ==========
	// 合计与按日/流程分组各走一条 SQL，不再把区间内行逐页拉进内存。
	// CC 不计入"我办理的"分析，与 doneCount 排除口径一致。
	taskDAO, hiTaskDAO := s.userStatsDAOs()
	rtAgg, rtErr := taskDAO.AggregateUserCompleted(ctx, tenantID, userID, startDate, endDate, true)
	if rtErr != nil {
		logrus.WithError(rtErr).Warn("Failed to aggregate filtered completed tasks")
	}
	histAgg, histErr := hiTaskDAO.AggregateUserCompleted(ctx, tenantID, userID, startDate, endDate, true)
	if histErr != nil {
		logrus.WithError(histErr).Warn("Failed to aggregate filtered completed tasks from history")
	}
	agg := mergeUserCompletedAggregate(rtAgg, histAgg)

	rtGroups, rtGroupErr := taskDAO.GroupUserCompletedByDayProcess(ctx, tenantID, userID, startDate, endDate, true)
	if rtGroupErr != nil {
		logrus.WithError(rtGroupErr).Warn("Failed to group filtered completed tasks")
	}
	histGroups, histGroupErr := hiTaskDAO.GroupUserCompletedByDayProcess(ctx, tenantID, userID, startDate, endDate, true)
	if histGroupErr != nil {
		logrus.WithError(histGroupErr).Warn("Failed to group filtered completed tasks from history")
	}

	// ========== 趋势数据（按日期分组） ==========

	trendMap := make(map[string]int64)
	processIDCounts := make(map[string]int64)
	for _, row := range append(rtGroups, histGroups...) {
		if row.Day != "" {
			trendMap[row.Day] += row.Count
		}
		if row.ProcessID != "" {
			processIDCounts[row.ProcessID] += row.Count
		}
	}
	trendData := make([]map[string]interface{}, 0, len(trendMap))
	for date, count := range trendMap {
		trendData = append(trendData, map[string]interface{}{
			"date":  date,
			"count": count,
		})
	}

	// ========== 类型分布（按流程分类） ==========

	// 定义一次批量取回分类，消除逐定义 Get 全量行的 N+1
	procIDs := make([]string, 0, len(processIDCounts))
	for id := range processIDCounts {
		procIDs = append(procIDs, id)
	}
	procCategory := make(map[string]string, len(procIDs))
	if procs, perr := s.workflowEngine.GetProcessService().CategoriesByIDs(ctx, procIDs); perr != nil {
		logrus.WithError(perr).Warn("Failed to batch query process categories, using default")
	} else {
		procCategory = procs
	}

	categoryCounts := make(map[string]int64)
	for processID, count := range processIDCounts {
		category := "其他"
		if c, ok := procCategory[processID]; ok && c != "" {
			category = c
		}
		categoryCounts[category] += count
	}

	typeDistribution := make([]map[string]interface{}, 0, len(categoryCounts))
	for category, count := range categoryCounts {
		typeDistribution = append(typeDistribution, map[string]interface{}{
			"type":  category,
			"count": count,
		})
	}

	// ========== 效率指标与驳回统计（聚合结果直接取用） ==========

	var avgDuration int64
	if agg.DurationCnt > 0 {
		avgDuration = agg.DurationSum / agg.DurationCnt
	}
	minDuration := agg.DurationMin
	maxDuration := agg.DurationMax
	overtimeCount := agg.Overtime
	rejectedCount := agg.Rejected
	totalFiltered := agg.Total
	var rejectionRate float64
	if totalFiltered > 0 {
		rejectionRate = float64(rejectedCount) / float64(totalFiltered) * 100
	}

	// ========== 构建返回结果 ==========

	// 超时率在服务端算好：分母是"区间内我已办的任务数"，与分子 overtimeCount
	// 同口径（前端 totalCount 是全局口径，做分母会稀释超时率）。
	var overtimeRate float64
	if totalFiltered > 0 {
		overtimeRate = float64(overtimeCount) / float64(totalFiltered) * 100
	}

	statistics := map[string]interface{}{
		// 基础计数
		"todoCount":          todoCount,
		"doneCount":          doneCount,
		"ccCount":            ccCount,
		"myApplicationCount": myApplicationCount,
		"totalCount":         todoCount + doneCount + ccCount + myApplicationCount,

		// 日期筛选口径（仅统计页 V2 使用）
		"applicationInRange": applicationInRange,
		"filteredCount":      totalFiltered,
		"doneCountInRange":   totalFiltered,
		"ccCountInRange":     ccCountInRange,
		"overdueCount":       overdueCount,
		"rangeFrom":          startDate,
		"rangeTo":            endDate,

		// 时间段计数
		"todayCompleted": todayCompleted,
		"weekCompleted":  weekCompleted,
		"monthCompleted": monthCompleted,

		// 趋势数据
		"trendData": trendData,

		// 类型分布
		"typeDistribution": typeDistribution,

		// 效率指标
		"avgDuration":   avgDuration,
		"minDuration":   minDuration,
		"maxDuration":   maxDuration,
		"overtimeCount": overtimeCount,
		"overtimeRate":  overtimeRate,

		// 驳回统计
		"rejectedCount": rejectedCount,
		"rejectionRate": rejectionRate,
	}

	return statistics, nil
}

// countCcTasks 统计抄送给指定用户的任务数量。
//
// CC（抄送）任务在 cc_task_node.go 中"创建即完成"：status=completed、
// approval_type=cc、assignee=被抄送人。本方法与 GetCcProcessInstanceList
// 的查询条件保持一致，确保统计口径与列表页一致。
//
// 同时查运行时表和历史表并合并（归档后 CC 任务会随实例移到历史表），
// 与 done_count 的统计策略相同。
func (s *TaskServiceImpl) countCcTasks(ctx context.Context, userID, tenantID string) (int64, error) {
	ccQuery := &dto.TaskQuery{
		Assignee:     userID,
		TenantID:     tenantID,
		ApprovalType: string(enums.ApprovalTypeCC),
		PageRequest: dto.PageRequest{
			Status:   []string{string(enums.TaskStatusCompleted)},
			PageSize: 1,
		},
	}
	_, ccCountRuntime, err := s.QueryTasks(ctx, ccQuery)
	if err != nil {
		return 0, fmt.Errorf("failed to query cc tasks (runtime): %w", err)
	}
	ccQuery.QueryHistory = true
	_, ccCountHistory, err := s.QueryTasks(ctx, ccQuery)
	if err != nil {
		// 历史表查询失败不致命，仅用运行时计数
		logrus.WithError(err).Warn("Failed to query cc tasks from history, using runtime count only")
		return ccCountRuntime, nil
	}
	return ccCountRuntime + ccCountHistory, nil
}

// countCcTasksEndedAfter 抄送任务数（可选按完成时间过滤，运行时+历史表）。
func (s *TaskServiceImpl) countCcTasksEndedAfter(ctx context.Context, userID, tenantID string, after *time.Time) int64 {
	q := &dto.TaskQuery{
		Assignee: userID, TenantID: tenantID, ApprovalType: string(enums.ApprovalTypeCC), EndedAfter: after,
		PageRequest: dto.PageRequest{Status: []string{string(enums.TaskStatusCompleted)}, PageSize: 1},
	}
	_, rt, err := s.QueryTasks(ctx, q)
	if err != nil {
		logrus.WithError(err).Warn("Failed to query cc tasks (runtime)")
		return 0
	}
	hist := *q
	hist.QueryHistory = true
	_, hi, err := s.QueryTasks(ctx, &hist)
	if err != nil {
		return rt
	}
	return rt + hi
}

// clampSub 非负减法（防御并发计数错位）。
func clampSub(a, b int64) int64 {
	if a > b {
		return a - b
	}
	return 0
}

// ============================================================================
// 流程级 KPI 统计（管理员视角）：overview / trend / group 三个入口。
// 口径要点：draft 草稿与子流程实例（parent_id 非空）不进任何发起口径；拒绝只认
// 显式拒绝机器码（processStatsIsRejected）；会签任务按父聚合行口径，剥子任务防
// 重复计数。遍历管线与表单统计同构：行数分片 + keyset 批量拉取 + 内存累加。
// ============================================================================

// processStatsDAOs 统计聚合用的具体 DAO，从任务存储的底层 query 构造。统计是
// 只读分析路径，与表单统计同口径：直接持有内置 DAO，不把分析专用的扫描方法
// 加进 service 层窄接口（替换存储不受影响）。
func (s *TaskServiceImpl) processStatsDAOs() (*dao.InstanceDAO, *dao.HiInstanceDAO, *dao.TaskDAO, *dao.HiTaskDAO, *dao.ProcessDAO) {
	q := s.taskDAO.Underlying()
	return dao.NewInstanceDAOWithQuery(q), dao.NewHiInstanceDAOWithQuery(q),
		dao.NewTaskDAOWithQuery(q), dao.NewHiTaskDAOWithQuery(q), dao.NewProcessDAOWithQuery(q)
}

// processStatsScope 统计入口的公共段：actor 绑定与租户校验、按注入 Clock 取
// 统计时区与当前时刻、窗口归一化。
func (s *TaskServiceImpl) processStatsScope(ctx context.Context, actor Actor, from, to *time.Time) (context.Context, Actor, ProcessStatsWindow, time.Time, *time.Location, error) {
	ctx = bindActor(ctx, actor)
	if actor.TenantID == "" {
		return nil, actor, ProcessStatsWindow{}, time.Time{}, nil, fmt.Errorf("tenant ID cannot be empty")
	}
	clock := clockOf(s.workflowEngine)
	loc := clock.Location(ctx)
	if loc == nil {
		loc = time.Local
	}
	now := clock.Now().In(loc)
	win, err := processStatsNormalizeWindow(from, to, now)
	if err != nil {
		return nil, actor, ProcessStatsWindow{}, time.Time{}, nil, err
	}
	return ctx, actor, win, now, loc, nil
}

// processStatsInstanceAcc 实例遍历累加器：总量/办结/拒绝/均时长，加流程分布、
// 状态分布与趋势桶。趋势桶只按遍历趟的窗口列攒一边（created 攒发起、ended
// 攒办结），由 bucket 与 bucketEnded 控制。
type processStatsInstanceAcc struct {
	total       int64
	completed   int64
	rejected    int64
	durationSum int64
	durationN   int64
	byStatus    map[string]int64
	byProcess   map[string]*processStatsProcessAcc
	startedBkt  map[string]int64
	endedBkt    map[string]int64
	bucket      string
	bucketEnded bool
	// loc 趋势桶归并使用的时区（来自注入 Clock）；nil 回落进程本地时区。
	// 客户端可用任意偏移 RFC3339 传窗，实例时间与桶起点都必须换算到同一 loc，
	// 否则跨时区访问时桶键对不上会静默漏计。
	loc *time.Location
}

type processStatsProcessAcc struct {
	total       int64
	completed   int64
	rejected    int64
	durationSum int64
	durationN   int64
}

func (a *processStatsInstanceAcc) feed(inst *model.WfInstance) {
	if inst == nil || inst.Status == string(enums.InstanceStatusDraft) || inst.Status == string(enums.InstanceStatusDeleted) {
		return
	}
	a.total++
	if a.byStatus != nil {
		a.byStatus[inst.Status]++
	}
	proc := a.processAcc(inst.ProcessID)
	if proc != nil {
		proc.total++
	}
	if inst.Status == string(enums.InstanceStatusCompleted) {
		a.completed++
		if proc != nil {
			proc.completed++
		}
		if inst.Duration != nil && *inst.Duration > 0 {
			a.durationSum += *inst.Duration
			a.durationN++
			if proc != nil {
				proc.durationSum += *inst.Duration
				proc.durationN++
			}
		}
	}
	endReason := ""
	if inst.EndReason != nil {
		endReason = *inst.EndReason
	}
	if processStatsIsRejected(inst.Status, endReason) {
		a.rejected++
		if proc != nil {
			proc.rejected++
		}
	}
	if a.bucket != "" {
		loc := a.loc
		if loc == nil {
			loc = time.Local
		}
		if a.bucketEnded {
			if inst.Status == string(enums.InstanceStatusCompleted) && inst.EndedAt != nil {
				a.endedBkt[processStatsBucketKey(inst.EndedAt.In(loc), a.bucket)]++
			}
		} else {
			a.startedBkt[processStatsBucketKey(inst.CreatedAt.In(loc), a.bucket)]++
		}
	}
}

func (a *processStatsInstanceAcc) processAcc(processID string) *processStatsProcessAcc {
	if a.byProcess == nil {
		return nil
	}
	acc, ok := a.byProcess[processID]
	if !ok {
		acc = &processStatsProcessAcc{}
		a.byProcess[processID] = acc
	}
	return acc
}

// processStatsSeen 跨表去重喂入：终态行在归档竞态窗口内会同时出现在运行表与
// 历史表，同实例只计一次（分片边界共享时刻的行同理）。
func processStatsSeen(seen map[string]struct{}, inst *model.WfInstance) bool {
	if _, dup := seen[inst.ID]; dup {
		return false
	}
	seen[inst.ID] = struct{}{}
	return true
}

// statsInstWindowTime 统计游标的窗口列取值：与 scan.WindowBy 选择的扫描列一致。
func statsInstWindowTime(inst *model.WfInstance, windowBy dao.StatsWindowColumn) time.Time {
	if windowBy == dao.StatsWindowEnded && inst.EndedAt != nil {
		return *inst.EndedAt
	}
	return inst.CreatedAt
}

// statsTaskWindowTime 同 statsInstWindowTime，作用于任务行。
func statsTaskWindowTime(t *model.WfTask, windowBy dao.StatsWindowColumn) time.Time {
	if windowBy == dao.StatsWindowEnded && t.EndedAt != nil {
		return *t.EndedAt
	}
	return t.CreatedAt
}

// statsIterateInstances 分片流式遍历一张实例表：先按窗口计数递归切分片，
// 片内以（窗口列, id）为游标逐批拉取。游标跨片延续——相邻分片在切分时刻
// 是闭区间重叠的，延续游标把已处理的行精确排在后面，避免边界重计。
// history 选择历史表或运行表。
func (s *TaskServiceImpl) statsIterateInstances(ctx context.Context, scan dao.InstanceStatsScan, history bool, fn func(*model.WfInstance) error) error {
	insDAO, hiInsDAO, _, _, _ := s.processStatsDAOs()
	listFn, countFn := insDAO.ListStatsAfterID, insDAO.CountStatsInRange
	if history {
		listFn, countFn = hiInsDAO.ListStatsAfterID, hiInsDAO.CountStatsInRange
	}
	hint, err := countFn(ctx, scan, scan.From, scan.To)
	if err != nil {
		return fmt.Errorf("failed to count instances for stats: %w", err)
	}
	chunks, err := planStatsChunks(ctx, hint, scan.From, scan.To, func(ctx context.Context, lo, hi time.Time) (int64, error) {
		return countFn(ctx, scan, lo, hi)
	})
	if err != nil {
		return err
	}
	var afterTime time.Time
	afterID := ""
	for _, ch := range chunks {
		cscan := scan
		cscan.From, cscan.To = ch.lo, ch.hi
		for {
			batch, err := listFn(ctx, cscan, afterTime, afterID, formStatsBatch)
			if err != nil {
				return fmt.Errorf("failed to load instances batch after %q: %w", afterID, err)
			}
			for _, inst := range batch {
				if err := fn(inst); err != nil {
					return err
				}
			}
			if len(batch) > 0 {
				last := batch[len(batch)-1]
				afterTime = statsInstWindowTime(last, cscan.WindowBy)
				afterID = last.ID
			}
			if len(batch) < formStatsBatch {
				break
			}
		}
	}
	return nil
}

// statsIterateTasks 分片流式遍历一张任务表。带窗口的走分片规划，游标同
// statsIterateInstances 跨片延续；快照遍历（From/To 零值，如在办任务）行数
// 受活跃工作约束，直接按 id keyset 全量拉。
func (s *TaskServiceImpl) statsIterateTasks(ctx context.Context, scan dao.TaskStatsScan, history bool, fn func(*model.WfTask) error) error {
	_, _, taskDAO, hiTaskDAO, _ := s.processStatsDAOs()
	var listFn func(context.Context, dao.TaskStatsScan, time.Time, string, int) ([]*model.WfTask, error)
	var countFn func(context.Context, dao.TaskStatsScan, time.Time, time.Time) (int64, error)
	if history {
		listFn, countFn = hiTaskDAO.ListStatsAfterID, hiTaskDAO.CountStatsInRange
	} else {
		listFn, countFn = taskDAO.ListStatsAfterID, taskDAO.CountStatsInRange
	}
	var chunks []statsTimeChunk
	if !scan.From.IsZero() && !scan.To.IsZero() {
		hint, err := countFn(ctx, scan, scan.From, scan.To)
		if err != nil {
			return fmt.Errorf("failed to count tasks for stats: %w", err)
		}
		chunks, err = planStatsChunks(ctx, hint, scan.From, scan.To, func(ctx context.Context, lo, hi time.Time) (int64, error) {
			return countFn(ctx, scan, lo, hi)
		})
		if err != nil {
			return err
		}
	} else {
		chunks = []statsTimeChunk{{lo: scan.From, hi: scan.To}}
	}
	var afterTime time.Time
	afterID := ""
	for _, ch := range chunks {
		cscan := scan
		cscan.From, cscan.To = ch.lo, ch.hi
		for {
			batch, err := listFn(ctx, cscan, afterTime, afterID, formStatsBatch)
			if err != nil {
				return fmt.Errorf("failed to load tasks batch after %q: %w", afterID, err)
			}
			for _, t := range batch {
				if err := fn(t); err != nil {
					return err
				}
			}
			if len(batch) > 0 {
				last := batch[len(batch)-1]
				afterTime = statsTaskWindowTime(last, cscan.WindowBy)
				afterID = last.ID
			}
			if len(batch) < formStatsBatch {
				break
			}
		}
	}
	return nil
}

// statsTerminalSubset 返回 statuses 中属于终态集的子集（保持入参顺序）；历史表
// 只有终态行，非终态状态无需也不能用来扫历史表。
func statsTerminalSubset(statuses []string) []string {
	if len(statuses) == 0 {
		return nil
	}
	terminal := make(map[string]struct{}, len(processStatsTerminalStatuses))
	for _, s := range processStatsTerminalStatuses {
		terminal[s] = struct{}{}
	}
	out := make([]string, 0, len(statuses))
	for _, s := range statuses {
		if _, ok := terminal[s]; ok {
			out = append(out, s)
		}
	}
	return out
}

// feedInstancesInWindow 窗口内实例的双表遍历：先运行表（补归档窗口）后历史表，
// 终态行按实例 ID 去重后喂给 acc。bucket 控制趋势桶攒发起（created）还是
// 办结（ended）；不需要分布/桶的调用方传空结构即可。statuses 是本次要统计的
// 状态集合，历史表只扫其中属于终态的部分。
func (s *TaskServiceImpl) feedInstancesInWindow(ctx context.Context, tenantID, processID string, win ProcessStatsWindow, acc *processStatsInstanceAcc, statuses []string) error {
	seen := make(map[string]struct{})
	base := dao.InstanceStatsScan{
		TenantID:  tenantID,
		ProcessID: processID,
		RootOnly:  true,
		WindowBy:  dao.StatsWindowCreated,
		From:      win.From,
		To:        win.To,
	}
	if acc.bucketEnded {
		base.WindowBy = dao.StatsWindowEnded
	}
	rt := base
	rt.Statuses = statuses
	hi := base
	hi.Statuses = statsTerminalSubset(statuses)
	feed := func(inst *model.WfInstance) error {
		if !processStatsSeen(seen, inst) {
			return nil
		}
		acc.feed(inst)
		return nil
	}
	if err := s.statsIterateInstances(ctx, rt, false, feed); err != nil {
		return err
	}
	if len(hi.Statuses) == 0 {
		return nil
	}
	return s.statsIterateInstances(ctx, hi, true, feed)
}

// GetProcessStatsOverview 总览指标卡。
func (s *TaskServiceImpl) GetProcessStatsOverview(ctx context.Context, actor Actor, q *ProcessStatsQuery) (*ProcessStatsOverview, error) {
	if q == nil {
		q = &ProcessStatsQuery{}
	}
	ctx, actor, win, now, _, err := s.processStatsScope(ctx, actor, q.From, q.To)
	if err != nil {
		return nil, err
	}
	tenantID := actor.TenantID

	acc := &processStatsInstanceAcc{
		byStatus:  map[string]int64{},
		byProcess: map[string]*processStatsProcessAcc{},
	}
	if err := s.feedInstancesInWindow(ctx, tenantID, q.ProcessID, win, acc, processStatsCountedStatuses); err != nil {
		return nil, err
	}

	insDAO, _, taskDAO, _, _ := s.processStatsDAOs()
	// 在途实例 = 非终态已发起实例：运行中 + 已挂起。挂起只是冻结而非结束，
	// 仍占着单据可恢复，统计上不能从在途消失。
	inFlightScan := dao.InstanceStatsScan{
		TenantID:  tenantID,
		ProcessID: q.ProcessID,
		Statuses: []string{
			string(enums.InstanceStatusActive),
			string(enums.InstanceStatusSuspended),
		},
		RootOnly: true,
		WindowBy: dao.StatsWindowCreated,
	}
	activeCount, err := insDAO.CountStats(ctx, inFlightScan)
	if err != nil {
		return nil, fmt.Errorf("failed to count in-flight instances: %w", err)
	}

	// 逾期与到期任务按父聚合行口径（会签子任务 due_date 与父行相同，不剥会双计）。
	// 口径只看任务行本身，不联实例状态：挂起实例的票同样占着办理人。
	overdueBase := dao.TaskStatsScan{
		TenantID:  tenantID,
		ProcessID: q.ProcessID,
		TaskType:  constants.TaskTypeUserTask,
		ExcludeCC: true,
		RootOnly:  true,
		WindowBy:  dao.StatsWindowCreated,
		DueBefore: &now,
	}
	overdueScan := overdueBase
	overdueScan.Statuses = processStatsActiveTaskStatuses
	overdueCount, err := taskDAO.CountStats(ctx, overdueScan)
	if err != nil {
		return nil, fmt.Errorf("failed to count overdue tasks: %w", err)
	}
	pendingScan := overdueBase
	pendingScan.Statuses = []string{string(enums.TaskStatusPending)}
	pendingCount, err := taskDAO.CountStats(ctx, pendingScan)
	if err != nil {
		return nil, fmt.Errorf("failed to count pending overdue tasks: %w", err)
	}

	// 任务级审批耗时：窗口内创建的已完成审批任务（剥抄送与会签子任务）。
	taskDur := &processStatsDurationAcc{}
	histTaskScan := dao.TaskStatsScan{
		TenantID:  tenantID,
		ProcessID: q.ProcessID,
		Statuses:  []string{string(enums.TaskStatusCompleted)},
		TaskType:  constants.TaskTypeUserTask,
		ExcludeCC: true,
		RootOnly:  true,
		WindowBy:  dao.StatsWindowCreated,
		From:      win.From,
		To:        win.To,
	}
	if err := s.statsIterateTasks(ctx, histTaskScan, true, func(t *model.WfTask) error {
		taskDur.feed(t)
		return nil
	}); err != nil {
		return nil, err
	}

	return &ProcessStatsOverview{
		Window:              win,
		TotalInstances:      acc.total,
		CompletedInstances:  acc.completed,
		RejectedInstances:   acc.rejected,
		RejectionRate:       rejectionRateOf(acc.rejected, acc.completed),
		AvgDurationMs:       durationMeanOf(acc.durationSum, acc.durationN),
		ActiveInstances:     activeCount,
		OverdueTasks:        overdueCount,
		PendingOverdueTasks: pendingCount,
		AvgTaskDurationMs:   taskDur.mean(),
		AvgSingleTaskMs:     taskDur.singleMean(),
		AvgCountersignMs:    taskDur.countersignMean(),
	}, nil
}

// processStatsDurationAcc 任务耗时累加器：全量均值外加单人/会签族两个分桶
// （会签按父聚合行口径，遍历侧已剥子任务）。
type processStatsDurationAcc struct {
	sum, n        int64
	singleSum, sn int64
	csSum, csn    int64
}

func (a *processStatsDurationAcc) feed(t *model.WfTask) {
	if t == nil || t.Duration == nil || *t.Duration <= 0 {
		return
	}
	a.sum += *t.Duration
	a.n++
	if t.ApprovalType == string(enums.ApprovalTypeSingle) {
		a.singleSum += *t.Duration
		a.sn++
	} else {
		a.csSum += *t.Duration
		a.csn++
	}
}

func (a *processStatsDurationAcc) mean() int64            { return durationMeanOf(a.sum, a.n) }
func (a *processStatsDurationAcc) singleMean() int64      { return durationMeanOf(a.singleSum, a.sn) }
func (a *processStatsDurationAcc) countersignMean() int64 { return durationMeanOf(a.csSum, a.csn) }

// rejectionRateOf 拒绝率（百分数两位小数）：分母只含拒绝与办结。
func rejectionRateOf(rejected, completed int64) float64 {
	if rejected+completed <= 0 {
		return 0
	}
	return round2(float64(rejected) / float64(rejected+completed) * 100)
}

// GetProcessStatsTrend 发起/办结双序列趋势：发起按实例创建落桶，办结按状态为
// completed 的实例终态时间落桶（含窗口开启前发起、窗口内办结的单；与总览/
// 分组的「办结」同口径，拒绝、撤回、终止、失败不计入办结）。空桶补零，行序按
// 时间升序。
func (s *TaskServiceImpl) GetProcessStatsTrend(ctx context.Context, actor Actor, q *ProcessStatsTrendQuery) (*ProcessStatsTrend, error) {
	if q == nil {
		q = &ProcessStatsTrendQuery{}
	}
	bucket, err := processStatsValidBucket(q.Bucket)
	if err != nil {
		return nil, err
	}
	ctx, actor, win, _, loc, err := s.processStatsScope(ctx, actor, q.From, q.To)
	if err != nil {
		return nil, err
	}

	startedAcc := &processStatsInstanceAcc{startedBkt: map[string]int64{}, bucket: bucket, loc: loc}
	if err := s.feedInstancesInWindow(ctx, actor.TenantID, q.ProcessID, win, startedAcc, processStatsCountedStatuses); err != nil {
		return nil, err
	}
	endedAcc := &processStatsInstanceAcc{endedBkt: map[string]int64{}, bucket: bucket, bucketEnded: true, loc: loc}
	if err := s.feedInstancesInWindow(ctx, actor.TenantID, q.ProcessID, win, endedAcc, []string{string(enums.InstanceStatusCompleted)}); err != nil {
		return nil, err
	}

	var rows []ProcessStatsTrendRow
	fromLoc, toLoc := win.From.In(loc), win.To.In(loc)
	for t := processStatsFloorBucket(fromLoc, bucket); !t.After(toLoc); t = processStatsNextBucket(t, bucket) {
		key := processStatsBucketKey(t, bucket)
		rows = append(rows, ProcessStatsTrendRow{
			Time:      key,
			Started:   startedAcc.startedBkt[key],
			Completed: endedAcc.endedBkt[key],
		})
	}
	return &ProcessStatsTrend{Window: win, Bucket: bucket, Rows: rows}, nil
}

// GetProcessStatsGroup 分组下钻：行按主计数降序、键升序排序后按游标截页。
func (s *TaskServiceImpl) GetProcessStatsGroup(ctx context.Context, actor Actor, q *ProcessStatsGroupQuery) (*ProcessStatsGroup, error) {
	if q == nil {
		q = &ProcessStatsGroupQuery{}
	}
	if err := processStatsValidGroupKey(q.GroupKey); err != nil {
		return nil, err
	}
	ctx, actor, win, now, _, err := s.processStatsScope(ctx, actor, q.From, q.To)
	if err != nil {
		return nil, err
	}
	tenantID := actor.TenantID
	limit := q.Limit
	if limit <= 0 {
		limit = ProcessStatsGroupLimitDefault
	}
	if limit > ProcessStatsGroupLimitMax {
		limit = ProcessStatsGroupLimitMax
	}

	var rows []ProcessStatsGroupRow
	switch q.GroupKey {
	case ProcessStatsGroupProcess, ProcessStatsGroupStatus:
		rows, err = s.processStatsInstanceGroups(ctx, tenantID, q.ProcessID, win, q.GroupKey)
	case ProcessStatsGroupApprover:
		rows, err = s.processStatsApproverRows(ctx, tenantID, q.ProcessID, win)
	case ProcessStatsGroupStuckNode:
		rows, err = s.processStatsStuckNodeRows(ctx, tenantID, q.ProcessID, now)
	}
	if err != nil {
		return nil, err
	}

	page, nextCursor := processStatsPageRows(rows, processStatsGroupSortCount(q.GroupKey), limit, q.Cursor)
	return &ProcessStatsGroup{Window: win, GroupKey: q.GroupKey, Rows: page, NextCursor: nextCursor}, nil
}

// processStatsGroupSortCount 各维度的主计数（排序与游标的基准）。
func processStatsGroupSortCount(groupKey string) func(ProcessStatsGroupRow) int64 {
	switch groupKey {
	case ProcessStatsGroupApprover:
		return func(r ProcessStatsGroupRow) int64 { return r.HandledCount }
	case ProcessStatsGroupStuckNode:
		return func(r ProcessStatsGroupRow) int64 { return r.Count }
	case ProcessStatsGroupStatus:
		return func(r ProcessStatsGroupRow) int64 { return r.Count }
	default:
		return func(r ProcessStatsGroupRow) int64 { return r.Total }
	}
}

// processStatsInstanceGroups process/status 两个维度的行：共用一次实例遍历
// 的口径，各自从累加器出组。
func (s *TaskServiceImpl) processStatsInstanceGroups(ctx context.Context, tenantID, processID string, win ProcessStatsWindow, groupKey string) ([]ProcessStatsGroupRow, error) {
	acc := &processStatsInstanceAcc{
		byStatus:  map[string]int64{},
		byProcess: map[string]*processStatsProcessAcc{},
	}
	if err := s.feedInstancesInWindow(ctx, tenantID, processID, win, acc, processStatsCountedStatuses); err != nil {
		return nil, err
	}
	if groupKey == ProcessStatsGroupStatus {
		rows := make([]ProcessStatsGroupRow, 0, len(acc.byStatus))
		for status, count := range acc.byStatus {
			rows = append(rows, ProcessStatsGroupRow{Key: status, Count: count})
		}
		return rows, nil
	}

	_, _, _, _, procDAO := s.processStatsDAOs()
	rows := make([]ProcessStatsGroupRow, 0, len(acc.byProcess))
	for id, p := range acc.byProcess {
		rows = append(rows, ProcessStatsGroupRow{
			Key:           id,
			Total:         p.total,
			Completed:     p.completed,
			Rejected:      p.rejected,
			RejectionRate: rejectionRateOf(p.rejected, p.completed),
			AvgDurationMs: durationMeanOf(p.durationSum, p.durationN),
		})
	}
	// 流程名批量回填：定义被删的流程按原 ID 出行，Name 留空由前端兜底
	if procs, err := procDAO.GetByIDs(ctx, processGroupIDs(rows)); err == nil && len(procs) > 0 {
		byID := make(map[string]string, len(procs))
		for _, p := range procs {
			if p != nil {
				byID[p.ID] = p.Name
			}
		}
		for i := range rows {
			rows[i].Name = byID[rows[i].Key]
		}
	}
	return rows, nil
}

// processGroupIDs 收集流程分组的键列表。
func processGroupIDs(rows []ProcessStatsGroupRow) []string {
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.Key != "" {
			ids = append(ids, r.Key)
		}
	}
	return ids
}

// processStatsApproverRows 审批人维度：经手（历史表已完成任务，窗口内创建）
// 与在办（运行表快照）两趟遍历合并。候选池不展开：只认 assignee 落定值。
func (s *TaskServiceImpl) processStatsApproverRows(ctx context.Context, tenantID, processID string, win ProcessStatsWindow) ([]ProcessStatsGroupRow, error) {
	type approverAcc struct {
		handled     int64
		durationSum int64
		durationN   int64
		active      int64
	}
	accs := map[string]*approverAcc{}
	accOf := func(id string) *approverAcc {
		acc, ok := accs[id]
		if !ok {
			acc = &approverAcc{}
			accs[id] = acc
		}
		return acc
	}
	histScan := dao.TaskStatsScan{
		TenantID:     tenantID,
		ProcessID:    processID,
		Statuses:     []string{string(enums.TaskStatusCompleted)},
		TaskType:     constants.TaskTypeUserTask,
		ExcludeCC:    true,
		RootOnly:     true,
		AssigneeOnly: true,
		WindowBy:     dao.StatsWindowCreated,
		From:         win.From,
		To:           win.To,
	}
	if err := s.statsIterateTasks(ctx, histScan, true, func(t *model.WfTask) error {
		if t == nil || t.Assignee == nil || *t.Assignee == "" {
			return nil
		}
		acc := accOf(*t.Assignee)
		acc.handled++
		if t.Duration != nil && *t.Duration > 0 {
			acc.durationSum += *t.Duration
			acc.durationN++
		}
		return nil
	}); err != nil {
		return nil, err
	}
	activeScan := dao.TaskStatsScan{
		TenantID:     tenantID,
		ProcessID:    processID,
		Statuses:     processStatsActiveTaskStatuses,
		TaskType:     constants.TaskTypeUserTask,
		ExcludeCC:    true,
		RootOnly:     true,
		AssigneeOnly: true,
		WindowBy:     dao.StatsWindowCreated,
	}
	if err := s.statsIterateTasks(ctx, activeScan, false, func(t *model.WfTask) error {
		if t == nil || t.Assignee == nil || *t.Assignee == "" {
			return nil
		}
		accOf(*t.Assignee).active++
		return nil
	}); err != nil {
		return nil, err
	}

	rows := make([]ProcessStatsGroupRow, 0, len(accs))
	for id, acc := range accs {
		rows = append(rows, ProcessStatsGroupRow{
			Key:           id,
			HandledCount:  acc.handled,
			AvgDurationMs: durationMeanOf(acc.durationSum, acc.durationN),
			ActiveCount:   acc.active,
		})
	}
	return rows, nil
}

// processStatsStuckNodeRows 卡点节点维度：运行表在办任务按节点分组，均停留
// 时长按 now-created_at。轨迹行不落运行表在办态，TaskType 过滤即可。
func (s *TaskServiceImpl) processStatsStuckNodeRows(ctx context.Context, tenantID, processID string, now time.Time) ([]ProcessStatsGroupRow, error) {
	type stuckAcc struct {
		count    int64
		dwellSum time.Duration
		name     string
	}
	accs := map[string]*stuckAcc{}
	scan := dao.TaskStatsScan{
		TenantID:  tenantID,
		ProcessID: processID,
		Statuses:  processStatsStuckTaskStatuses,
		TaskType:  constants.TaskTypeUserTask,
		RootOnly:  true,
		WindowBy:  dao.StatsWindowCreated,
	}
	if err := s.statsIterateTasks(ctx, scan, false, func(t *model.WfTask) error {
		if t == nil || t.TaskDefKey == "" {
			return nil
		}
		acc, ok := accs[t.TaskDefKey]
		if !ok {
			acc = &stuckAcc{name: t.Name}
			accs[t.TaskDefKey] = acc
		}
		acc.count++
		if dwell := now.Sub(t.CreatedAt); dwell > 0 {
			acc.dwellSum += dwell
		}
		return nil
	}); err != nil {
		return nil, err
	}
	rows := make([]ProcessStatsGroupRow, 0, len(accs))
	for key, acc := range accs {
		rows = append(rows, ProcessStatsGroupRow{
			Key:        key,
			Name:       acc.name,
			Count:      acc.count,
			AvgDwellMs: acc.dwellSum.Milliseconds() / max64(acc.count, 1),
		})
	}
	return rows, nil
}

// max64 整型非零兜底。
func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
