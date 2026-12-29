// This file contains assignment-related methods on TaskServiceImpl:
// SetAssignee, SetOwner, Delegate, Resolve, and Transfer (each with its
// WithInstanceTx-routed Internal variant).

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	utils2 "github.com/rulego/gflow-engine/utils"
)

// SetAssignee 设置任务分配人。
// 强制改派任意任务的办理人，与 Reassign 同属管理操作：必须管理员（WorkflowAdmin）
// 或系统身份，普通用户无权调用（否则可劫持他人任务或解除分配使任务回池）。
func (s *TaskServiceImpl) SetAssignee(ctx context.Context, actor Actor, taskID, userID string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}
	if err := requireAdminIdentity(&actor); err != nil {
		return err
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	// 租户校验：防止跨租户直接改派他人任务
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态任务的 assignee/owner 是审计事实，改写会污染归属口径
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set assignee: %w", task.Status, ErrConflict)
	}
	// 目标用户租户归属校验（与 Reassign/Transfer/Delegate 同口径，防止改派给
	// 其他租户用户）；空 userID 是解除分配语义，无目标可校验
	if userID != "" {
		if err := s.ensureTargetUserInTenant(ctx, task, userID, "setAssignee"); err != nil {
			return err
		}
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setAssigneeInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setAssigneeInternal(ctx, scope, taskID, userID)
	})
}

func (s *TaskServiceImpl) setAssigneeInternal(ctx context.Context, scope *InstanceScope, taskID, userID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态守卫在锁内复校：外层廉价读与拿锁之间存在窗口，并发的 Complete
	// 落进窗口时这里重读到的已是终态行，改写会污染归属审计事实。
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set assignee: %w", task.Status, ErrConflict)
	}
	// 会签/票签聚合行没有直接办理人：改写 assignee 会让 complete 侧的加签/聚合
	// 判定漂移，解除分配把聚合行置 Pending 还会暴露进候选池，必须指回子任务。
	if err := rejectAggregateTaskTarget(ctx, taskDAO, task); err != nil {
		return err
	}

	// 幂等：同一办理人且无协办关系/签收痕迹时才跳过，否则仍须清理旧状态。
	if task.Assignee != nil && *task.Assignee == userID &&
		(task.Owner == nil || *task.Owner == "") && task.DelegateFrom == nil && task.ClaimedAt == nil {
		return nil
	}

	task.Assignee = &userID
	// 只在 pending/active 之间翻转：挂起任务解除分配仍保持挂起，别被顺手解冻。
	switch {
	case userID != "" && task.Status == string(enums.TaskStatusPending):
		task.Status = string(enums.TaskStatusActive)
	case userID == "" && task.Status == string(enums.TaskStatusActive):
		task.Status = string(enums.TaskStatusPending)
	}
	// 改派语义是全新的直接派单：协办上下文与签收痕迹都失效。Owner 残留会让
	// 新办理人提交时走协办归还路径（不完成流转），ClaimedAt 残留会放开取消签收
	// （把直派任务退进候选池）。
	task.Owner = nil
	task.DelegateFrom = nil
	task.DelegateReason = nil
	task.DelegateTime = nil
	task.ClaimedAt = nil
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	// 清空可空列必须显式 Select：Updates(struct) 跳过 nil 字段，残留会留在库里
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
		Select(qa.Assignee, qa.Status, qa.Owner, qa.DelegateFrom, qa.DelegateReason, qa.DelegateTime,
			qa.ClaimedAt, qa.UpdatedBy, qa.UpdatedAt).
		Updates(task); err != nil {
		return fmt.Errorf("failed to set assignee: %w", err)
	}
	return nil
}

// SetOwner 设置任务所有者。
// Owner 驱动协办归还路径，篡改即改写审批走向，属管理操作：必须管理员（WorkflowAdmin）
// 或系统身份。
func (s *TaskServiceImpl) SetOwner(ctx context.Context, actor Actor, taskID, userID string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}
	if err := requireAdminIdentity(&actor); err != nil {
		return err
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	// 租户校验：防止跨租户直接改派他人任务
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态任务的 assignee/owner 是审计事实，改写会污染归属口径
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set owner: %w", task.Status, ErrConflict)
	}
	// 目标用户租户归属/启用校验：Owner 驱动协办归还路径，跨租户或停用用户
	// 接手会让任务无法归还也无法完成。空 userID 是清除 Owner 语义，无目标可校验。
	if userID != "" {
		if err := s.ensureTargetUserInTenant(ctx, task, userID, "setOwner"); err != nil {
			return err
		}
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setOwnerInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setOwnerInternal(ctx, scope, taskID, userID)
	})
}

func (s *TaskServiceImpl) setOwnerInternal(ctx context.Context, scope *InstanceScope, taskID, userID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 终态守卫在锁内复校，理由同 setAssigneeInternal
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, cannot set owner: %w", task.Status, ErrConflict)
	}

	if task.Owner != nil && *task.Owner == userID {
		return nil
	}

	task.Owner = &userID
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to set owner: %w", err)
	}
	return nil
}

// Delegate 把任务交给其他用户协办：办理人变为协办人，Owner 保留原审批人
func (s *TaskServiceImpl) Delegate(ctx context.Context, actor Actor, taskID, userID, reason string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" || userID == "" {
		return fmt.Errorf("task ID and user ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{
		Action: TaskActionDelegate, Task: task, Actor: actor,
		Reason: reason, TargetUserIDs: []string{userID},
	}); err != nil {
		return err
	}

	// 租户隔离：与 SetAssignee/Resolve 同口径（操作人租户非空时任务必须同租户）
	if err := ensureTenantAccess(ctx, "task", task.TenantID); err != nil {
		return err
	}

	// 目标用户租户归属校验（IdentityService 实现 TenantMembershipChecker 时生效），
	// 与 Transfer/Reassign 同口径，防止把任务交给其他租户用户协办。
	if err := s.ensureTargetUserInTenant(ctx, task, userID, "delegate"); err != nil {
		return err
	}

	// 设计器显式禁用 delegate → 拒绝（actionPermissions 解析失败同样 fail-closed 拒绝）
	if err := s.requireActionEnabled(ctx, task, "delegate"); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.delegateInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userID, reason)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.delegateInternal(ctx, scope, taskID, userID, reason)
	})
}

func (s *TaskServiceImpl) delegateInternal(ctx context.Context, scope *InstanceScope, taskID, userID, reason string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 幂等：原审批人重复协办给同一协办人（网络重试/重复点击）。此时 Owner
	// 已在位，须先于"协办中不能再发起协办"判定，否则重试永远拿不到幂等出口。
	if u := GetUserFromCtx(ctx); u != nil && u.UserID != "" &&
		task.Owner != nil && *task.Owner == u.UserID &&
		task.Assignee != nil && *task.Assignee == userID && task.DelegateFrom != nil {
		return nil
	}
	if task.Owner != nil && *task.Owner != "" {
		return fmt.Errorf("%w: 任务协办中，不能再发起协办", ErrValidation)
	}
	if IsStarterResubmitTask(task) {
		return fmt.Errorf("%w: 该任务是退回给发起人的待修改任务，请使用重新提交或放弃", ErrValidation)
	}

	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("only active tasks can be delegated, current status: %s: %w", task.Status, ErrValidation)
	}

	u := GetUserFromCtx(ctx)
	if u == nil || u.UserID == "" {
		return ErrAuthenticationRequired
	}
	// fail-closed：仅当前 assignee 可发起协办；未分配（pending）任务无从协办，直接拒绝。
	if task.Assignee == nil || *task.Assignee == "" {
		return fmt.Errorf("task is not assigned, cannot delegate: %w", ErrPermissionDenied)
	}
	if *task.Assignee != u.UserID {
		return fmt.Errorf("task assigned to %s, current user %s: %w", *task.Assignee, u.UserID, ErrPermissionDenied)
	}
	// 禁止协办给自己：Owner、Assignee、DelegateFrom 同为一人时，approve 会被当成
	// 归还给自己，任务不完成也不流转。
	if u.UserID == userID {
		return fmt.Errorf("cannot delegate task to yourself: %w", ErrValidation)
	}

	originalAssignee := task.Assignee
	if originalAssignee != nil && *originalAssignee != "" {
		task.DelegateFrom = originalAssignee
	} else {
		currentUser := GetUserFromCtx(ctx)
		if currentUser != nil {
			task.DelegateFrom = &currentUser.UserID
		}
	}
	// 记录原办理人为 Owner，协办人提交意见或归还时回到这里；协办中不允许再次协办。
	if (task.Owner == nil || *task.Owner == "") && task.Assignee != nil && *task.Assignee != "" {
		task.Owner = task.Assignee
	}

	task.Assignee = &userID
	task.Status = string(enums.TaskStatusActive)
	// 协办人没有签收过这张票，旧办理人的 claimed_at 不得继承。
	task.ClaimedAt = nil

	if reason != "" {
		task.DelegateReason = &reason
	}

	now := time.Now()
	task.DelegateTime = &now

	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	task.UpdatedBy = &username
	task.UpdatedAt = &now
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
		Select(qa.Assignee, qa.Status, qa.Owner, qa.DelegateFrom, qa.DelegateReason,
			qa.DelegateTime, qa.ClaimedAt, qa.UpdatedBy, qa.UpdatedAt).
		Updates(task); err != nil {
		return fmt.Errorf("failed to delegate task: %w", err)
	}
	// 协办轨迹行：任务上的 delegate_from/delegate_time 列只保留最近一次协办，
	// 多次协办与归还的过程留痕靠归档轨迹行
	if err := s.writeActionTraceRow(ctx, scope, task, constants.TaskTypeDelegate, string(enums.EndReasonDelegated),
		u.UserID, derefStr(originalAssignee), reason, now, map[string]interface{}{
			constants.VarsTraceOperator: u.UserID,
			constants.VarsTraceTarget:   userID,
		}); err != nil {
		return err
	}
	// 触发委托事件（AfterCommit：回滚不产生幽灵事件）
	if s.workflowEngine.GetTaskEventListener() != nil {
		instanceID := ""
		if task.ProcessInstanceID != nil {
			instanceID = *task.ProcessInstanceID
		}
		fromUser := ""
		if u := GetUserFromCtx(ctx); u != nil {
			fromUser = u.UserID
		}
		evtProcessName, evtStartUser, evtInstStatus := "", "", ""
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
		evt := TaskEvent{
			Type:                TaskEventDelegated,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          instanceID,
			ProcessID:           task.ProcessID,
			TenantID:            task.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             []string{userID},
			FromUser:            fromUser,
			Reason:              reason,
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}
	return nil
}

// Resolve 归还协办任务：协办人退回或原审批人收回，任务回到原审批人名下，不完成不流转
func (s *TaskServiceImpl) Resolve(ctx context.Context, actor Actor, taskID string) error {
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
	if _, err := s.interceptTaskAction(ctx, &ActionInput{Action: TaskActionResolve, Task: task, Actor: actor}); err != nil {
		return err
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
		return s.resolveInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.resolveInternal(ctx, scope, taskID)
	})
}

// authorizeResolveOperator 校验归还（Resolve）的操作人：须为任务当前办理人
// （协办人 assignee）、原审批人（owner）或管理员/系统身份。由 resolveInternal 在
// 实例行锁内读的最新任务快照上执行，避免锁外读被并发改派绕过的 TOCTOU 窗口。
func (s *TaskServiceImpl) authorizeResolveOperator(ctx context.Context, task *model.WfTask) error {
	u := GetUserFromCtx(ctx)
	if u == nil || u.UserID == "" {
		return ErrAuthenticationRequired
	}
	if isAdminOrSystem(u) {
		return nil
	}
	if task.Assignee != nil && *task.Assignee == u.UserID {
		return nil
	}
	if task.Owner != nil && *task.Owner == u.UserID {
		return nil
	}
	return fmt.Errorf("user %s is neither delegatee nor owner of task %s: %w", u.UserID, task.ID, ErrPermissionDenied)
}

func (s *TaskServiceImpl) resolveInternal(ctx context.Context, scope *InstanceScope, taskID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 鉴权：仅协办人（assignee）、原审批人（owner）或管理员/系统身份可归还。
	if err := s.authorizeResolveOperator(ctx, task); err != nil {
		return err
	}

	// 幂等：已经没有 Owner（说明已 resolve 过）
	if task.Owner == nil || *task.Owner == "" {
		return nil
	}

	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("task is not in active status: %w", ErrValidation)
	}

	// 归还：assignee 恢复为 owner 并清空 owner（空串指针强制清空，gorm 忽略 nil）。
	// 归还前的 assignee（归还人或被收回的协办人）先取快照，轨迹行 prev_assignee 据此落库
	prevAssignee := derefStr(task.Assignee)
	username, operator := "", ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
		operator = u.UserID
	}
	// 原审批人本人收回：操作人就是 Owner，被收回的是当前办理人
	ownerRecalled := task.Owner != nil && *task.Owner == operator
	task.Assignee = task.Owner
	emptyOwner := ""
	task.Owner = &emptyOwner
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to resolve task: %w", err)
	}
	// 协办归还后清空协办留痕字段，避免归档任务继续显示协办中。
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).Updates(map[string]interface{}{
		"delegate_from": nil, "delegate_reason": nil, "delegate_time": nil,
	}); err != nil {
		return fmt.Errorf("failed to clear delegate fields: %w", err)
	}
	// 主动归还的轨迹行：原审批人收回、协办人退回或管理员代收，与协办行成对呈现过程留痕。
	// 收回行记下被收回的协办人，时间线据此区分「收回」与「归还」
	traceVars := map[string]interface{}{
		constants.VarsTraceOperator: operator,
	}
	if ownerRecalled {
		traceVars[constants.VarsTraceTarget] = prevAssignee
	}
	if err := s.writeActionTraceRow(ctx, scope, task, constants.TaskTypeDelegate, string(enums.EndReasonResolved),
		operator, prevAssignee, "", now, traceVars); err != nil {
		return err
	}

	// 归还事件：协办人退回时通知原审批人任务已回到名下；原审批人收回时通知被收回的协办人
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil && task.Assignee != nil && *task.Assignee != "" {
		instanceID := ""
		if task.ProcessInstanceID != nil {
			instanceID = *task.ProcessInstanceID
		}
		toUsers := []string{*task.Assignee}
		if ownerRecalled {
			toUsers = []string{}
			if prevAssignee != "" {
				toUsers = []string{prevAssignee}
			}
		}
		evtProcessName, evtStartUser, evtInstStatus := "", "", ""
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
		evt := TaskEvent{
			Type:                TaskEventResolved,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          instanceID,
			ProcessID:           task.ProcessID,
			TenantID:            task.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             toUsers,
			FromUser:            operator,
			OwnerRecalled:       ownerRecalled,
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}
	return nil
}

// Transfer 转办（将任务转给其他人处理）
func (s *TaskServiceImpl) Transfer(ctx context.Context, actor Actor, taskID, toUserID, reason string) error {
	ctx = bindActor(ctx, actor)
	fromUserID := actor.UserID
	if taskID == "" || fromUserID == "" || toUserID == "" {
		return fmt.Errorf("task ID, from user ID and to user ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{
		Action: TaskActionTransfer, Task: task, Actor: actor,
		Reason: reason, TargetUserIDs: []string{toUserID},
	}); err != nil {
		return err
	}
	if err := s.ensureTargetUserInTenant(ctx, task, toUserID, "transfer"); err != nil {
		return err
	}

	// 设计器显式禁用 transfer → 拒绝（actionPermissions 解析失败同样 fail-closed 拒绝）
	if err := s.requireActionEnabled(ctx, task, "transfer"); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.transferInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, fromUserID, toUserID, reason)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.transferInternal(ctx, scope, taskID, fromUserID, toUserID, reason)
	})
}

func (s *TaskServiceImpl) transferInternal(ctx context.Context, scope *InstanceScope, taskID, fromUserID, toUserID, reason string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if task.Owner != nil && *task.Owner != "" {
		return fmt.Errorf("%w: 任务协办中，不能转办", ErrValidation)
	}
	if IsStarterResubmitTask(task) {
		return fmt.Errorf("%w: 该任务是退回给发起人的待修改任务，请使用重新提交或放弃", ErrValidation)
	}

	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("only active tasks can be transferred, current status: %s: %w", task.Status, ErrValidation)
	}
	// 租户校验：ctx 带身份时任务必须同租户（防跨租户转办）
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 操作人以显式参数 fromUserID 为准：只有任务当前 assignee 能转办；
	// 未分配任务（assignee 为空/nil）无从转办，fail-closed 拒绝。
	if task.Assignee == nil || *task.Assignee != fromUserID {
		return fmt.Errorf("only assigned user can transfer task: %w", ErrPermissionDenied)
	}
	// 幂等：已经转给目标用户。必须放在身份/状态校验之后，否则非办理人
	// 或已办结任务只要把目标填成当前 assignee 就能拿到成功。
	if *task.Assignee == toUserID {
		return nil
	}

	task.Assignee = &toUserID
	// 转办后新办理人没有签收过这张票：ClaimedAt 残留会让 Unclaim 把直派任务
	// 退回候选池（与取消签收的 claimed_at 门槛同口径）。
	task.ClaimedAt = nil
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	// 损坏 JSON 按错误拒绝（与 SetTaskVariables 同口径）：静默清空会把任务变量里的
	// 业务快照与引擎运行时状态整体冲掉，下游推进丢数据。
	vars, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	vars[constants.VarsTransferReason] = reason
	vars[constants.VarsTransferFrom] = fromUserID
	vars[constants.VarsTransferTime] = now.Format(constants.TimeFormatLayout)
	varsJSON, err := utils2.ToJSON(vars)
	if err != nil {
		return fmt.Errorf("failed to serialize task variables: %w", err)
	}
	task.Variables = &varsJSON

	// ClaimedAt 置空须显式 Select：Updates(struct) 会跳过 nil 字段
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
		Select(qa.Assignee, qa.ClaimedAt, qa.Variables, qa.UpdatedBy, qa.UpdatedAt).
		Updates(task); err != nil {
		return fmt.Errorf("failed to transfer task: %w", err)
	}
	if err := s.writeForwardTraceRow(ctx, scope, task, fromUserID, toUserID, reason, now); err != nil {
		return err
	}
	// 触发转办事件（AfterCommit：回滚不产生幽灵事件）
	if s.workflowEngine.GetTaskEventListener() != nil {
		instanceID := ""
		if task.ProcessInstanceID != nil {
			instanceID = *task.ProcessInstanceID
		}
		evtProcessName, evtStartUser, evtInstStatus := "", "", ""
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
		evt := TaskEvent{
			Type:                TaskEventForwarded,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          instanceID,
			ProcessID:           task.ProcessID,
			TenantID:            task.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             []string{toUserID},
			FromUser:            fromUserID,
			Reason:              reason,
			PrevAssignee:        fromUserID,
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}
	return nil
}

// writeForwardTraceRow 转办轨迹记录行：任务本体原地换受理人，时间轴与打印据
// 这条归档行把转办前处理人渲染成独立节点（对标主流 IM 审批的「已转审」形态）。
// 不设办理人——已办列表与审批统计都按 assignee+completed 口径计数，带办理人
// 会虚增转办人的已办数字；转办前处理人进 forward_by 变量、原因进意见。
// 与换受理人同事务：轨迹缺失的转办是不完整审计。
// CreatedAt 锚在转办真实时刻（与 recall 轨迹行同口径）：时间线按创建时间升序，
// 活任务创建时间之前的锚点无法按发生顺序安放多次转办——每条轨迹行落库时
// 看不到后续转办，可用的偏移总量不可预知。不设 TaskDefKey（同 recall 轨迹
// 行）：轨迹行不是节点实例，认领节点身份会被按 taskDefKey 聚合节点状态的
// 时间线消费方误当成已完成的节点本体。
func (s *TaskServiceImpl) writeForwardTraceRow(ctx context.Context, scope *InstanceScope, task *model.WfTask, fromUserID, toUserID, reason string, transferredAt time.Time) error {
	return s.writeActionTraceRow(ctx, scope, task, constants.TaskTypeForward, string(enums.EndReasonForwarded),
		fromUserID, fromUserID, reason, transferredAt, map[string]interface{}{
			constants.VarsForwardBy: fromUserID,
			constants.VarsForwardTo: toUserID,
		})
}

// writeActionTraceRow 流转动作轨迹行的通用写入器（协办/归还/改派与转办共用）。
// 行形态与转办轨迹行同构，消费方约束一致：不设 assignee（统计按 assignee+
// completed 计数，带了会虚增操作人已办数）、不设 TaskDefKey（轨迹行不是节点
// 实例）、CreatedAt 锚动作真实时刻（时间线按创建时间升序）。会签子票的动作
// 轨迹行挂父任务（ParentID），时间线嵌在子票列表渲染；标题取节点名。
// 与动作本体同事务：轨迹缺失的流转动作是不完整审计。操作人进 created_by，
// prevAssignee 记动作生效前刚持有该任务的人（换手前快照，空串归 NULL）——
// 已办列表第三分支与详情可见性据此让原受理人可达；协办/改派的目标人进
// trace_target 变量（转办专用 forward_by/forward_to）。
// 约定：forward_by/forward_to/trace_operator/trace_target 只落本函数写入的
// hi_task 轨迹行，永不写活任务行——活任务行变量会随任务归档进比对链与时间
// 线渲染，混入轨迹键会把任务行误渲染成转办/协办动作，也会被加签子任务的
// 快照继承带偏。换手后的活任务行只挂 transfer_*/reassign_* 留痕。
func (s *TaskServiceImpl) writeActionTraceRow(ctx context.Context, scope *InstanceScope, task *model.WfTask,
	taskType, endReason, operatorID, prevAssignee, reason string, at time.Time, vars map[string]interface{}) error {
	if task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return nil
	}
	instanceID := *task.ProcessInstanceID
	traceVars, err := utils2.ToJSON(vars)
	if err != nil {
		return fmt.Errorf("failed to serialize %s trace variables: %w", taskType, err)
	}
	traceParentID := task.ParentID
	traceName := task.Name
	if traceParentID != nil && *traceParentID != "" {
		if parent, perr := scope.Tasks().Get(ctx, *traceParentID); perr == nil && parent != nil && parent.Name != "" {
			traceName = parent.Name
		}
	}
	marker := &model.WfHiTask{
		ID:                s.idGenerator.GenerateTaskID(),
		ProcessInstanceID: &instanceID,
		ProcessID:         task.ProcessID,
		ParentID:          traceParentID,
		Name:              traceName,
		TaskType:          taskType,
		Status:            string(enums.TaskStatusCompleted),
		EndReason:         &endReason,
		Variables:         &traceVars,
		Comment:           &reason,
		CreatedBy:         operatorID,
		PrevAssignee:      nilIfEmpty(prevAssignee),
		CreatedAt:         at,
		EndedAt:           &at,
		TenantID:          task.TenantID,
	}
	if err := scope.HiTasks().Create(ctx, marker); err != nil {
		return fmt.Errorf("failed to persist %s trace row: %w", taskType, err)
	}
	return nil
}

// nilIfEmpty 空串归 nil：未签收被强制改派等场景前一任不存在，prev_assignee
// 落 NULL 而非空串，查询谓词 prev_assignee = ? 对两者都不命中，语义一致
func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// derefStr 指针安全取值，nil 归空串
func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
