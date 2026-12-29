// This file groups all countersign (会签) machinery on TaskServiceImpl: the
// sub-task family (create / activate-next / check-completion keyed by
// parentTaskID) and the small private helpers (parseCountersignRule,
// getCompletedTasksByDefKey).

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// parseCountersignRule 解析会签规则
func (s *TaskServiceImpl) parseCountersignRule(approvalRule string) (*dto.CountersignRule, error) {
	if approvalRule == "" {
		return &dto.CountersignRule{Type: string(enums.CountersignTypeAll), Value: 0}, nil
	}
	var rule dto.CountersignRule
	err := json.Unmarshal([]byte(approvalRule), &rule)
	if err != nil {
		return nil, fmt.Errorf("%w: parse countersign rule: %v", ErrCountersignRule, err)
	}

	return &rule, nil
}

// CreateCountersignSubTasks 创建会签子任务
//
// 创建会签子任务走 WithInstanceTx：与同实例的 Complete / Add / Activate 并发时，
// 新插入的子任务必须出现在持锁事务的快照中，否则会签完成判定可能漏掉这些行。
func (s *TaskServiceImpl) CreateCountersignSubTasks(ctx context.Context, parentTaskID string, assignees []string, approvalRule string) error {
	if parentTaskID == "" {
		return fmt.Errorf("parentTaskID cannot be empty")
	}
	if len(assignees) == 0 {
		return fmt.Errorf("assignees cannot be empty")
	}

	// 廉价读：解析 instanceID
	parentTask, err := s.taskDAO.Get(ctx, parentTaskID)
	if err != nil {
		return fmt.Errorf("failed to get parent task: %w", err)
	}
	if parentTask == nil {
		return fmt.Errorf("%w: parent task=%s", ErrNotFound, parentTaskID)
	}

	instanceID := ""
	if parentTask.ProcessInstanceID != nil {
		instanceID = *parentTask.ProcessInstanceID
	}
	if instanceID == "" {
		return s.createCountersignSubTasksInternal(ctx, bareScope(s.taskDAO.Underlying()), parentTaskID, assignees, approvalRule)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.createCountersignSubTasksInternal(ctx, scope, parentTaskID, assignees, approvalRule)
	})
}

// createCountersignSubTasksInternal 在已持有实例行锁的事务内创建会签子任务。
// 重新读取父任务以获取持锁后的最新快照。持锁路径可直接调用此变体。
func (s *TaskServiceImpl) createCountersignSubTasksInternal(ctx context.Context, scope *InstanceScope, parentTaskID string, assignees []string, approvalRule string) error {
	taskDAO := scope.Tasks()

	parentTask, err := taskDAO.Get(ctx, parentTaskID)
	if err != nil {
		return fmt.Errorf("failed to get parent task: %w", err)
	}
	if parentTask == nil {
		return fmt.Errorf("%w: parent task=%s", ErrNotFound, parentTaskID)
	}
	return s.createParallelSubTasks(ctx, scope, parentTask, assignees, approvalRule)
}

// dedupeStrings 去重保序（建票名单防同人双票）。
func dedupeStrings(ids []string) []string {
	out := make([]string, 0, len(ids))
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		if set[id] {
			continue
		}
		set[id] = true
		out = append(out, id)
	}
	return out
}

// createParallelSubTasks 创建并行会签子任务
func (s *TaskServiceImpl) createParallelSubTasks(ctx context.Context, scope *InstanceScope, parentTask *model.WfTask, assignees []string, approvalRule string) error {
	// 建票前统一去重（保序）：同一人重复出现在名单里会产生两张票，虚增票签分母
	// 且同人双票可改变阈值结论；与部署期 voteRule 校验的去重口径同源。
	assignees = dedupeStrings(assignees)
	taskDAO := scope.Tasks()
	instanceID := ""
	if parentTask.ProcessInstanceID != nil {
		instanceID = *parentTask.ProcessInstanceID
	}
	listener := s.workflowEngine.GetTaskEventListener()
	// 事件携带的实例上下文对全部子任务相同，循环外一次读取
	var evtProcessName, evtStartUser, evtInstStatus string
	if listener != nil && instanceID != "" {
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
	}
	for i, assignee := range assignees {
		// 子任务与父任务同名，办理人靠 assignee 区分；旧数据 _用户ID 后缀由详情展示时还原
		subTask := &model.WfTask{
			ID:                s.idGenerator.GenerateID(),
			ProcessInstanceID: parentTask.ProcessInstanceID,
			ParentID:          &parentTask.ID,
			TaskDefKey:        parentTask.TaskDefKey,
			TaskType:          parentTask.TaskType,
			ProcessID:         parentTask.ProcessID,
			Variables:         parentTask.Variables,
			Name:              parentTask.Name,
			SequenceOrder:     int32(i + 1),
			Status:            string(enums.TaskStatusActive), // 并行会签：所有子任务立即激活
			Assignee:          &assignee,
			ApprovalType:      parentTask.ApprovalType,
			ApprovalRule:      &approvalRule,
			// 超时口径随子任务：逾期扫描与超时动作作用在子任务上，
			// 子任务缺 due_date 会让 all/vote 节点的 timeout 配置整体落空。
			DueDate:   parentTask.DueDate,
			TenantID:  parentTask.TenantID,
			CreatedBy: constants.UserSystem,
			CreatedAt: time.Now(),
		}

		if err := taskDAO.Create(ctx, subTask); err != nil {
			return fmt.Errorf("failed to create parallel sub task for %s: %w", assignee, err)
		}

		// 并行会签：每个子任务立即激活，触发 assigned 事件通知审批人
		if listener != nil {
			evt := TaskEvent{
				Type:                TaskEventAssigned,
				TaskID:              subTask.ID,
				TaskDefKey:          subTask.TaskDefKey,
				ParentTaskID:        parentTask.ID,
				InstanceID:          instanceID,
				ProcessID:           parentTask.ProcessID,
				TenantID:            parentTask.TenantID,
				ProcessName:         evtProcessName,
				StartUserID:         evtStartUser,
				InstanceStatusAfter: evtInstStatus,
				TaskName:            subTask.Name,
				ToUsers:             []string{assignee},
				FromUser:            countersignOperator(ctx),
				Timestamp:           time.Now(),
			}
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckCountersignSubTaskCompletion 检查会签子任务完成状态
func (s *TaskServiceImpl) CheckCountersignSubTaskCompletion(ctx context.Context, parentTaskID, approvalRule string) (bool, bool, error) {
	if parentTaskID == "" {
		return false, false, fmt.Errorf("parentTaskID cannot be empty")
	}
	return s.checkCountersignSubTaskCompletionInternal(ctx, bareScope(s.taskDAO.Underlying()), parentTaskID, approvalRule)
}

// checkCountersignSubTaskCompletionInternal 在指定 scope 上执行会签完成判定。
// 已持锁路径（如 completeWithApprovalInternal）必须传 tx-bound scope，否则会绕过行锁。
func (s *TaskServiceImpl) checkCountersignSubTaskCompletionInternal(ctx context.Context, scope *InstanceScope, parentTaskID, approvalRule string) (bool, bool, error) {
	if parentTaskID == "" {
		return false, false, fmt.Errorf("parentTaskID cannot be empty")
	}
	taskDAO := scope.Tasks()

	// 获取所有子任务
	subTasks, err := taskDAO.GetByParentID(ctx, parentTaskID)
	if err != nil {
		return false, false, fmt.Errorf("failed to get sub tasks: %w", err)
	}

	if len(subTasks) == 0 {
		return false, false, fmt.Errorf("%w: no sub tasks found for parent task %s", ErrNoSubTasks, parentTaskID)
	}

	// 解析审批规则
	rule, err := s.parseCountersignRule(approvalRule)
	if err != nil {
		return false, false, fmt.Errorf("%w: parse approval rule: %v", ErrCountersignRule, err)
	}

	// 被取消的子任务（Terminated）不再是有效票，从分母剔除，否则节点重新驱动时永远凑不齐阈值
	voters := make([]*model.WfTask, 0, len(subTasks))
	for _, st := range subTasks {
		if st.Status == string(enums.TaskStatusTerminated) {
			continue
		}
		voters = append(voters, st)
	}

	// 有效票全被剔除（全部子任务已终止）按无子任务处理：继续往下判会把空票集
	// 算成节点完成；调用方（减签重评）对 ErrNoSubTasks 有专门的终止实例分支
	if len(voters) == 0 {
		return false, false, fmt.Errorf("%w: no valid sub tasks left for parent task %s", ErrNoSubTasks, parentTaskID)
	}

	// 统计完成情况
	totalCount := len(voters)
	completedCount := 0
	approvedCount := 0
	for _, subTask := range voters {
		if subTask.Status == string(enums.TaskStatusCompleted) {
			completedCount++
			if subTask.EndReason != nil && *subTask.EndReason == string(enums.ApprovalResultApproved) {
				approvedCount++
			}
		}
	}

	// 根据完成条件判断是否完成
	var isCompleted, isApproved bool
	switch enums.CountersignType(rule.Type) {
	case enums.CountersignTypeAll:
		isCompleted = completedCount == totalCount
		isApproved = approvedCount == completedCount
	case enums.CountersignTypeAny:
		// 任意一人同意即通过：首人 reject 不定局（其余人仍可能投同意），
		// 全部投完仍无同意票才判拒绝。completedCount>0 即完成会把首票 reject
		// 定局成拒绝并终止其余投票人，一票否决被误用到了 any 规则。
		isApproved = approvedCount > 0
		isCompleted = isApproved || completedCount == totalCount
	case enums.CountersignTypeMajority:
		// 严格过半(>50%)：N=4 需 3 票，N=3 需 2 票。(N+1)/2 对偶数 N 会差一(N=4 得 2)。
		required := totalCount/2 + 1
		isApproved = approvedCount >= required
		// 阈值类注定才判：已通过 或 剩余全同意仍不足（避免未投能逆转时提前错误 reject）
		isCompleted = isApproved || approvedCount+(totalCount-completedCount) < required
	case enums.CountersignTypePercent:
		// 向上取整：3 人 60% → ceil(1.8)=2，避免阈值过低
		required := max(1, int(math.Ceil(float64(totalCount)*rule.Value/100)))
		isApproved = approvedCount >= required
		isCompleted = isApproved || approvedCount+(totalCount-completedCount) < required
	case enums.CountersignTypeCount:
		// 要求票数超过总票数时不可能有人投够，按全员通过处理，避免首票即判注定不足拒绝
		required := min(max(1, int(rule.Value)), totalCount)
		isApproved = approvedCount >= required
		isCompleted = isApproved || approvedCount+(totalCount-completedCount) < required
	default:
		// 默认为全部完成
		isCompleted = completedCount == totalCount
		isApproved = approvedCount == completedCount
	}

	// Note: Parent task completion is handled by the caller (CompleteWithApproval),
	// so we do not call s.Approve here to avoid double-completing the parent task.

	return isCompleted, isApproved, nil
}

// getCompletedTasksByDefKey 获取同一流程实例和任务定义Key的已完成任务
func (s *TaskServiceImpl) getCompletedTasksByDefKey(ctx context.Context, processInstanceID, taskDefKey string) ([]*model.WfTask, error) {
	query := &dto.TaskQuery{
		InstanceID: &processInstanceID,
		TaskDefKey: taskDefKey,
		PageRequest: dto.PageRequest{
			Status: []string{string(enums.TaskStatusCompleted)},
		},
	}

	// 全量语义查询：单页硬编码会在大会签节点截断已审批名单
	return listAllTasks(ctx, s.taskDAO, query)
}

func countersignOperator(ctx context.Context) string {
	if u := GetUserFromCtx(ctx); u != nil {
		return u.UserID
	}
	return ""
}
