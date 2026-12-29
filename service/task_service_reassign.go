// This file contains the admin Reassign method on TaskServiceImpl.
// reassign 是管理员强制改派：跳过 assignee/候选人校验，仅保留 active 状态校验
// 与 requireActionEnabled("reassign")，落库方式对标 Transfer（写 task.Variables + 发 TaskEvent，
// 不写 history 表）。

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

// Reassign 管理员强制改派任务给 newAssignee。
// newAssignee - 新办理人ID, reason - 改派原因。
//
// 走 WithInstanceTx：与并发 Complete 串行化，避免整结构 Update
// 覆盖已完成的任务行（复活已办任务）。
func (s *TaskServiceImpl) Reassign(ctx context.Context, actor Actor, taskID, newAssignee, reason string) (string, error) {
	ctx = bindActor(ctx, actor)
	operatorID := actor.UserID
	if taskID == "" {
		return "", fmt.Errorf("task ID cannot be empty")
	}
	if newAssignee == "" {
		return "", fmt.Errorf("new assignee cannot be empty: %w", ErrValidation)
	}

	// 管理操作鉴权：Reassign 跳过 assignee/候选人校验，必须管理员（WorkflowAdmin）或系统身份，
	// 否则任意同租户用户可强改派任意任务（任务劫持）。
	if err := requireAdminIdentity(&actor); err != nil {
		return "", err
	}

	// 廉价读：解析 instanceID 并做租户校验，无锁
	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return "", fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return "", s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{
		Action: TaskActionReassign, Task: task, Actor: actor,
		Reason: reason, TargetUserIDs: []string{newAssignee},
	}); err != nil {
		return "", err
	}
	// 操作者租户校验：管理员只能改派本租户任务（防跨租户改派）
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return "", fmt.Errorf("%w: task", ErrNotFound)
	}
	// 目标用户租户归属校验（IdentityService 实现 TenantMembershipChecker 时生效）
	if err := s.ensureTargetUserInTenant(ctx, task, newAssignee, "reassign"); err != nil {
		return "", err
	}
	// 设计器动作开关校验放在锁外：actionPermissions 是定义版本上的静态配置，
	// 无 TOCTOU 问题；而解析要查实例/定义，放事务内会拉长行锁持有时间。
	// 系统级自动改投（离岗代理/停用兜底）不受节点开关约束，否则任务滞留在
	// 离岗用户名下；真实用户不豁免。
	if !systemInitiatedCall(ctx) {
		if err := s.requireActionEnabled(ctx, task, "reassign"); err != nil {
			return "", err
		}
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}

	var oldAssignee string
	var reassignedTask *model.WfTask
	var evtProcessName, evtStartUser, evtInstStatus string
	reassignFn := func(scope *InstanceScope) error {
		t, old, err := s.reassignInternal(ctx, scope, taskID, operatorID, newAssignee, reason)
		if err != nil {
			return err
		}
		oldAssignee = old
		reassignedTask = t
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
		return nil
	}

	if instanceID == "" {
		// orphan/draft 任务：没有实例行可以锁定，直接走 Internal
		if err := reassignFn(bareScope(s.taskDAO.Underlying())); err != nil {
			return "", err
		}
	} else if err := s.withInstanceTx(ctx, instanceID, reassignFn); err != nil {
		return "", err
	}

	// 事务提交后发转办事件（沿用 TaskEventForwarded，避免新增事件类型）
	if reassignedTask != nil && s.workflowEngine.GetTaskEventListener() != nil {
		DispatchTaskEvent(s.workflowEngine.GetTaskEventListener(), TaskEvent{
			Type:                TaskEventForwarded,
			TaskID:              reassignedTask.ID,
			InstanceID:          instanceID,
			ProcessID:           reassignedTask.ProcessID,
			TenantID:            reassignedTask.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            reassignedTask.Name,
			ToUsers:             []string{newAssignee},
			FromUser:            operatorID,
			Reason:              reason,
			Reassigned:          true,
			PrevAssignee:        oldAssignee,
			Timestamp:           time.Now(),
		}, ctx)
	}

	return oldAssignee, nil
}

// reassignInternal 在已持有实例行锁的事务内执行改派：
// 重新读任务（锁外读可能过期）→ 重校状态与动作开关 → 落库。
func (s *TaskServiceImpl) reassignInternal(ctx context.Context, scope *InstanceScope, taskID, operatorID, newAssignee, reason string) (*model.WfTask, string, error) {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return nil, "", fmt.Errorf("%w: task", ErrNotFound)
	}

	// 设计器动作开关已在锁外校验（requireActionEnabled），这里只重校状态
	if task.Status != string(enums.TaskStatusActive) {
		return nil, "", fmt.Errorf("only active tasks can be reassigned, current status: %s: %w", task.Status, ErrValidation)
	}
	// 会签/票签聚合行没有直接办理人，改派会破坏计票语义（complete 侧以父任务
	// assignee 区分加签/聚合判定），必须指回子任务。
	if err := rejectAggregateTaskTarget(ctx, taskDAO, task); err != nil {
		return nil, "", err
	}

	oldAssignee := ""
	if task.Assignee != nil {
		oldAssignee = *task.Assignee
	}
	// 协办中的任务：改派默认终止协办关系，新受理人即最终办理人；系统改投（离岗
	// 代理、停用兜底、交接）保留协办关系，接手人以协办人身份办理，提交意见后仍归还原审批人。
	// 改投回原审批人本人时协办关系随之结束，不能留下办理人与 Owner 同为一人的票。
	owner := ""
	if task.Owner != nil {
		owner = *task.Owner
	}
	keepDelegation := systemInitiatedCall(ctx) && owner != "" && owner != newAssignee

	// 幂等：并发或重复改派到同一办理人不重复写轨迹、评论和事件；
	// 终止协办关系的改派即使办理人不变也要清 Owner，否则其审批会被当成归还旧 owner。
	if oldAssignee == newAssignee {
		if keepDelegation || owner == "" {
			return nil, oldAssignee, nil
		}
		now := time.Now()
		empty := ""
		task.Owner = &empty
		task.DelegateFrom = nil
		task.DelegateReason = nil
		task.DelegateTime = nil
		task.ClaimedAt = nil
		task.UpdatedBy = &operatorID
		task.UpdatedAt = &now
		qa := taskDAO.Underlying().WfTask
		if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
			Select(qa.Owner, qa.DelegateFrom, qa.DelegateReason, qa.DelegateTime, qa.ClaimedAt, qa.UpdatedBy, qa.UpdatedAt).
			Updates(task); err != nil {
			return nil, "", fmt.Errorf("failed to clear delegated owner: %w", err)
		}
		return nil, oldAssignee, nil
	}

	now := time.Now()
	if err := s.applyReassign(task, operatorID, newAssignee, reason, now, keepDelegation); err != nil {
		return nil, "", err
	}

	// ClaimedAt 与协办字段须显式 Select：Updates(struct) 会跳过 nil 字段。
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
		Select(qa.Assignee, qa.Status, qa.Variables, qa.Owner, qa.DelegateFrom, qa.DelegateReason,
			qa.DelegateTime, qa.ClaimedAt, qa.UpdatedBy, qa.UpdatedAt).
		Updates(task); err != nil {
		return nil, "", fmt.Errorf("failed to persist reassign: %w", err)
	}
	// 改派轨迹行（生成独立 ID，不与任务本体归档行冲突）：任务变量里的
	// reassign_* 只保留最近一次改派，交接/代理的连续改投过程留痕靠轨迹行；
	// prev_assignee 记换手前的原受理人快照（未签收改派为 NULL）
	if err := s.writeActionTraceRow(ctx, scope, task, constants.TaskTypeReassign, string(enums.EndReasonReassigned),
		operatorID, oldAssignee, reason, now, map[string]interface{}{
			constants.VarsTraceOperator: operatorID,
			constants.VarsTraceTarget:   newAssignee,
			constants.VarsReassignFrom:  oldAssignee,
		}); err != nil {
		return nil, "", err
	}
	// 强制改派以系统评论留痕，随审批记录天然可见（操作人=改派管理员）。与改派同
	// 事务原子落库。不写任务本体行进 hi_task：任务此刻仍 active，本体行须等实例
	// 归档时迁移，提前插入会在归档时产生重复行/主键冲突（上方轨迹行是独立生成
	// ID 的动作留痕，不受此限）。
	comment := fmt.Sprintf("强制改派：原办理人 %s → 新办理人 %s",
		s.displayUserName(ctx, task.TenantID, oldAssignee), s.displayUserName(ctx, task.TenantID, newAssignee))
	if reason != "" {
		comment += "；原因：" + reason
	}
	if cErr := s.recordApprovalComment(ctx, scope, task, operatorID, comment, nil); cErr != nil {
		return nil, "", fmt.Errorf("failed to record reassign comment: %w", cErr)
	}
	return task, oldAssignee, nil
}

// applyReassign 把 reassign 元数据写入 task.Variables 并更新内存中的 assignee/审计字段。
// 纯逻辑、可单测；不触 DAO。校验已由调用方完成。keepDelegation 为 true 时保留协办
// 关系（Owner 不清空），接手人以协办人身份办理。
func (s *TaskServiceImpl) applyReassign(task *model.WfTask, operatorID, newAssignee, reason string, now time.Time, keepDelegation bool) error {
	if task == nil {
		return fmt.Errorf("task cannot be nil")
	}
	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("only active tasks can be reassigned, current status: %s: %w", task.Status, ErrValidation)
	}

	oldAssignee := ""
	if task.Assignee != nil {
		oldAssignee = *task.Assignee
	}

	// 损坏 JSON 按错误拒绝（与 SetTaskVariables 同口径）：改派会整体改写任务变量，
	// 静默清空会把业务快照与引擎运行时状态冲掉。
	vars, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	vars[constants.VarsReassignOperator] = operatorID
	vars[constants.VarsReassignFrom] = oldAssignee
	vars[constants.VarsReassignTo] = newAssignee
	vars[constants.VarsReassignReason] = reason
	vars[constants.VarsReassignTime] = now
	varsJSON, err := utils2.ToJSON(vars)
	if err != nil {
		return fmt.Errorf("failed to serialize task variables: %w", err)
	}

	task.Assignee = &newAssignee
	task.Status = string(enums.TaskStatusActive)
	task.Variables = &varsJSON
	// 新办理人没有签收过这张票，签收时间必须清空，否则可直接取消签收退回候选池。
	task.ClaimedAt = nil
	// 终止协办关系的改派，新受理人即最终办理人；Owner 不清会让 completeWithApproval
	// 把新受理人的 approve 当成"归还旧 owner"而不流转。gorm struct Updates 忽略 nil 字段,
	// 用空串指针强制写入(owner=="" 语义等同无 owner)。
	if !keepDelegation {
		emptyStr := ""
		task.Owner = &emptyStr
		task.DelegateFrom = nil
		task.DelegateReason = nil
		task.DelegateTime = nil
	}
	task.UpdatedBy = &operatorID
	task.UpdatedAt = &now
	return nil
}
