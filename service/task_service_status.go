// This file contains task status / property mutation methods on TaskServiceImpl:
// SetPriority, SetDueDate, SuspendTask, and ActivateTask (each with its
// WithInstanceTx-routed Internal variant).

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/types/enums"
)

// SetPriority 设置任务优先级
func (s *TaskServiceImpl) SetPriority(ctx context.Context, actor Actor, taskID string, priority int) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 租户校验：防止跨租户修改任务属性
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setPriorityInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, priority)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setPriorityInternal(ctx, scope, taskID, priority)
	})
}

func (s *TaskServiceImpl) setPriorityInternal(ctx context.Context, scope *InstanceScope, taskID string, priority int) error {
	// 优先级语义为 0~100（数值越大越优先，见 constants.Priority*），越界值入库
	// 后排序/筛选失真，入库前拒绝
	if priority < 0 || priority > 100 {
		return fmt.Errorf("priority %d out of range [0, 100]: %w", priority, ErrValidation)
	}
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态任务是既成事实的审批记录，不再改写展示属性
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set priority: %w", task.Status, ErrConflict)
	}
	// 归属校验：仅任务归属人/管理员/系统可改优先级（fail-closed），
	// 对齐 Suspend/Activate 的 assignee 校验，防止同租户横向越权改写他人任务。
	if err := requireTaskOperatorAuthorized(ctx, task); err != nil {
		return err
	}
	if task.Priority == int32(priority) {
		return nil
	}
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	// 0 是合法下限，gorm Updates(struct) 跳过零值字段会把它静默丢弃，
	// 降值到 0 必须走 map 落库
	q := scope.Tx().WfTask
	result, err := q.WithContext(ctx).Where(q.ID.Eq(taskID)).Updates(map[string]interface{}{
		q.Priority.ColumnName().String():  int32(priority),
		q.UpdatedBy.ColumnName().String(): username,
		q.UpdatedAt.ColumnName().String(): &now,
	})
	if err != nil {
		return fmt.Errorf("failed to set priority: %w", err)
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	return nil
}

// SetDueDate 设置任务到期时间
func (s *TaskServiceImpl) SetDueDate(ctx context.Context, actor Actor, taskID string, dueDate time.Time) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	// 租户校验：防止跨租户修改任务属性
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setDueDateInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, dueDate)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setDueDateInternal(ctx, scope, taskID, dueDate)
	})
}

func (s *TaskServiceImpl) setDueDateInternal(ctx context.Context, scope *InstanceScope, taskID string, dueDate time.Time) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态任务是既成事实的审批记录，不再改写展示属性
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set due date: %w", task.Status, ErrConflict)
	}
	// 归属校验：仅任务归属人/管理员/系统可改到期时间（fail-closed），同 setPriorityInternal。
	if err := requireTaskOperatorAuthorized(ctx, task); err != nil {
		return err
	}
	task.DueDate = &dueDate
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now
	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to set due date: %w", err)
	}
	return nil
}

// SuspendTask 挂起任务
func (s *TaskServiceImpl) SuspendTask(ctx context.Context, actor Actor, taskID string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 租户校验：无 assignee 的任务（如会签父任务）不允许跨租户操作
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.suspendTaskInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.suspendTaskInternal(ctx, scope, taskID)
	})
}

func (s *TaskServiceImpl) suspendTaskInternal(ctx context.Context, scope *InstanceScope, taskID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 归属校验收口到统一口径：办理人可挂起自己的任务，未指派任务仅管理员/系统可操作
	// （只比对 assignee 会让任意同租户用户冻结未指派任务）。先于幂等判定，
	// 避免越权调用也拿到成功响应。
	if err := requireTaskOperatorAuthorized(ctx, task); err != nil {
		return err
	}
	if task.Status == string(enums.TaskStatusSuspended) {
		return nil
	}
	// 终态任务是既成事实的审批记录：挂起再激活可把已办任务翻回可操作集合，二次推进下游节点
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot suspend: %w", task.Status, ErrConflict)
	}
	task.Status = string(enums.TaskStatusSuspended)
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now
	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to suspend task: %w", err)
	}
	return nil
}

// ActivateTask 激活任务
func (s *TaskServiceImpl) ActivateTask(ctx context.Context, actor Actor, taskID string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 租户校验：无 assignee 的任务（如会签父任务）不允许跨租户操作
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 设计器动作开关：节点显式 awaken=false 时拒绝唤醒（解析失败 fail-closed）
	if err := s.requireActionEnabled(ctx, task, "awaken"); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.activateTaskInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.activateTaskInternal(ctx, scope, taskID)
	})
}

func (s *TaskServiceImpl) activateTaskInternal(ctx context.Context, scope *InstanceScope, taskID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 归属校验收口到统一口径：办理人可唤醒自己名下的任务，未指派任务仅管理员/系统
	// 可操作（只比对 assignee 会让任意同租户用户唤醒未指派任务）。先于幂等判定，
	// 避免越权调用也拿到成功响应。
	if err := requireTaskOperatorAuthorized(ctx, task); err != nil {
		return err
	}

	// 幂等
	if task.Status == string(enums.TaskStatusActive) || task.Status == string(enums.TaskStatusPending) {
		return nil
	}

	// 激活只用于唤醒挂起任务；终态任务翻回 active 会二次推进已流转的节点
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot activate: %w", task.Status, ErrConflict)
	}

	// 挂起/失败实例不得单独唤醒任务，恢复走实例级 activate；
	// 实例 active 下的任务级唤醒（单任务微操）不受影响。实例不存在或查询失败
	// 同样拒绝：锁内读不到实例说明实例已被清扫，唤醒会复活孤儿任务。
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		inst, iErr := scope.Instances().Get(ctx, *task.ProcessInstanceID)
		if iErr != nil || inst == nil {
			return fmt.Errorf("instance %s unavailable, cannot activate task: %w", *task.ProcessInstanceID, ErrConflict)
		}
		switch inst.Status {
		case string(enums.InstanceStatusSuspended), string(enums.InstanceStatusFailed):
			return fmt.Errorf("instance is %s, resume it before waking tasks: %w", inst.Status, ErrConflict)
		}
	}

	if task.Assignee != nil && *task.Assignee != "" {
		task.Status = string(enums.TaskStatusActive)
	} else {
		task.Status = string(enums.TaskStatusPending)
	}
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now
	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to activate task: %w", err)
	}
	return nil
}

// isTerminalTaskStatus 终态任务：completed/terminated/returned/withdrawn，状态不可再变更。
func isTerminalTaskStatus(status string) bool {
	switch enums.TaskStatus(status) {
	case enums.TaskStatusCompleted, enums.TaskStatusTerminated,
		enums.TaskStatusReturned, enums.TaskStatusWithdrawn:
		return true
	}
	return false
}
