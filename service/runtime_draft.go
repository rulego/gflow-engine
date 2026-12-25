// 草稿相关运行时能力：编辑保存草稿与「发起人撤回且无人经手」单据的删除判定。

package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// UpdateDraftVariables 更新草稿变量（仅 draft 态、仅创建者本人，系统身份除外）。
// 整体替换原草稿变量，避免编辑时清空的字段残留旧值；准备口径复用草稿创建
// （prepareStartVariables：剥保留键、数值归一、剔除仅审批人字段）。定义已删的
// 孤儿草稿无从准备变量，按定义不存在拒绝。
func (s *RuntimeServiceImpl) UpdateDraftVariables(ctx context.Context, actor Actor, processInstanceID string, variables map[string]interface{}) error {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	if variables == nil {
		variables = map[string]interface{}{}
	}
	return WithInstanceTx(ctx, s.instanceDAO.Underlying(), processInstanceID, func(scope *InstanceScope) error {
		instance, err := scope.Instances().Get(ctx, processInstanceID)
		if err != nil {
			return fmt.Errorf("failed to get process instance: %w", err)
		}
		if instance == nil {
			return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
		}
		if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
			return err
		}
		if instance.Status != string(enums.InstanceStatusDraft) {
			return fmt.Errorf("only draft instances can be updated, current status: %s: %w", instance.Status, ErrValidation)
		}
		if currentUser := GetUserFromCtx(ctx); currentUser != nil && !IsSystemActor(currentUser) &&
			instance.StartUserID != "" && currentUser.UserID != instance.StartUserID {
			return fmt.Errorf("only the creator can update draft instance %s: %w", processInstanceID, ErrPermissionDenied)
		}
		processDef, err := scope.Processes().Get(ctx, instance.ProcessID)
		if err != nil {
			return fmt.Errorf("failed to get process definition for draft update: %w", err)
		}
		if processDef == nil {
			return fmt.Errorf("%w: %s (draft instance %s)", ErrProcessDefinitionNotFound, instance.ProcessID, processInstanceID)
		}
		initiator := Actor{UserID: instance.StartUserID, TenantID: instance.TenantID}
		prepared, err := s.prepareStartVariables(ctx, processDef, initiator, variables, true, "")
		if err != nil {
			return err
		}
		return s.setProcessInstanceVariablesInTx(ctx, scope.Tx(), processInstanceID, prepared)
	})
}

// withdrawnInstanceUntouched 判断终态单是否为「发起人撤回且无人经手」：
// end_reason 带撤回前缀，且没有 userTask 被办结（completed/returned；发起人的
// 「待修改」任务与开始节点标记不算）。有人投过票的不开放删除，避免发起人抹掉
// 审批人的已办记录。
func withdrawnInstanceUntouched(instance *model.WfInstance, tasks []*model.WfTask) bool {
	if instance == nil || instance.Status != string(enums.InstanceStatusTerminated) || instance.EndReason == nil ||
		!strings.HasPrefix(*instance.EndReason, constants.EndReasonPrefixWithdrawn) {
		return false
	}
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeUserTask || IsStarterResubmitTask(t) {
			continue
		}
		if t.Status == string(enums.TaskStatusCompleted) || t.Status == string(enums.TaskStatusReturned) {
			return false
		}
	}
	return true
}
