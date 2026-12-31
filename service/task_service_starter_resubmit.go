/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// IsStarterResubmitTask 判断任务行是否为流程被退回发起人时建的「待修改」任务。
// 这类任务挂在开始节点上，不带审批语义：不计入已通过的票、不参与收回资格，
// 只能经 ResubmitReturned / AbandonReturned 办结。
func IsStarterResubmitTask(task *model.WfTask) bool {
	return task != nil && isStarterResubmitRow(task.TaskType, task.Variables)
}

// isStarterResubmitRow 按任务类型与变量快照识别「待修改」任务行（运行表与归档表通用）。
func isStarterResubmitRow(taskType string, variables *string) bool {
	if taskType != constants.TaskTypeUserTask || variables == nil {
		return false
	}
	m, err := ParseVariablesJSON(variables)
	if err != nil {
		return false
	}
	_, ok := m[constants.VarsStarterResubmit]
	return ok
}

// starterResubmitReason 「待修改」任务上记的退回原因；非此类任务或未记原因返回空串。
func starterResubmitReason(task *model.WfTask) string {
	if !IsStarterResubmitTask(task) {
		return ""
	}
	m, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return ""
	}
	reason, _ := m[constants.VarsStarterResubmit].(string)
	return reason
}

// hasOpenStarterResubmitTask 实例上是否已有未办结的「待修改」任务（在办或挂起）。
// 退回发起人按实例唯一，CreateTask 在实例行锁内据此拦下并发的第二张。
func hasOpenStarterResubmitTask(ctx context.Context, taskDAO TaskStore, instanceID string) (bool, error) {
	tasks, err := listAllInstanceTasksTx(ctx, taskDAO, instanceID)
	if err != nil {
		return false, err
	}
	for _, t := range tasks {
		if IsStarterResubmitTask(t) && !isTerminalTaskStatus(t.Status) {
			return true, nil
		}
	}
	return false, nil
}

// ResubmitReturned 发起人修改被退回的申请后重新提交。
// 提交的表单值合并进任务快照，任务按「已重新提交」完结，事务提交后流程从开始节点
// 继续往下走。仅该任务的办理人（发起人本人，或离岗代理改投后的代理人）可提交。
func (s *TaskServiceImpl) ResubmitReturned(ctx context.Context, actor Actor, taskID, comment string, variables map[string]interface{}) error {
	ctx = bindActorAPI(ctx, actor)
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
	instanceID := instanceIDOfTask(task)
	if instanceID == "" {
		return fmt.Errorf("%w: task has no associated process instance", ErrValidation)
	}
	ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, instanceID)
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.resubmitReturnedInternal(ctx, scope, taskID, comment, variables)
	})
}

// resubmitReturnedInternal 在持有实例行锁的事务内执行重新提交，续流经 AfterCommit
// 推迟到事务提交后。
func (s *TaskServiceImpl) resubmitReturnedInternal(ctx context.Context, scope *InstanceScope, taskID, comment string, variables map[string]interface{}) error {
	task, instance, err := s.requirePendingStarterResubmit(ctx, scope, taskID)
	if err != nil {
		return err
	}

	// 发起人可改整张表单，但发起人节点表 r/h 字段不可写（剔除入参键，
	// merge 时保留审批人此前已填的值）；引擎保留键与顺序签推进缓存不得夹带
	reqVars := make(map[string]interface{}, len(variables))
	for k, v := range variables {
		reqVars[k] = v
	}
	stripClientReservedVars(reqVars)
	// 重新提交与首次发起同一口径做数值归一（见 normalizeNumericFormVars）：
	// 外部表单/API 送来的字符串数值不转，续流数值条件会静默落默认分支。
	// 定义读取走 scope 连接（本函数运行在 WithInstanceTx 内），流程定义解析失败
	// 不阻断——与发起入口的归一降级口径一致。spi 模式下归一/剔除由宿主 FormPolicy 接管。
	var procDef *model.WfProcess
	var procRC *types.RuleChain
	actor := ActorFromCtx(ctx)
	tenantID := instance.TenantID
	if instance.ProcessID != "" {
		if def, gerr := scope.Processes().Get(ctx, instance.ProcessID); gerr == nil && def != nil {
			procDef = def
			procRC, _ = def.ToRuleChain()
			if tenantID == "" {
				tenantID = def.TenantID
			}
			prepared, _, herr := prepareStartVariablesWithPolicy(ctx, s.workflowEngine, procDef, procRC,
				tenantID, actor, "resubmit", reqVars, true, task.TaskDefKey)
			if herr != nil {
				return fmt.Errorf("form policy: %w", herr)
			}
			reqVars = prepared
		}
	}
	merged, err := s.mergeVariables(task.Variables, reqVars)
	if err != nil {
		return fmt.Errorf("failed to merge variables: %w", err)
	}

	now := time.Now()
	operatorID, username := "", ""
	if u := GetUserFromCtx(ctx); u != nil {
		operatorID, username = u.UserID, u.UserName
	}
	done := *task
	done.Status = string(enums.TaskStatusCompleted)
	done.Variables = merged
	done.EndedAt = &now
	done.UpdatedAt = &now
	done.UpdatedBy = &username
	done.EndReason = ptrOf(string(enums.EndReasonResubmitted))
	done.Duration = durationSince(task.CreatedAt, now)
	if comment != "" {
		done.Comment = &comment
	}
	// 完结的行随即归档：链首就是审批节点时续流会重入该节点，留在运行表的完结行
	// 会被当成该节点的既有任务，节点据其结果直接定局，不会建出新的待办
	if err := scope.Tasks().Update(ctx, &done); err != nil {
		return fmt.Errorf("failed to complete resubmit task: %w", err)
	}
	if err := scope.HiTasks().Create(ctx, taskToHiTask(&done)); err != nil {
		return fmt.Errorf("failed to archive resubmit task: %w", err)
	}
	if err := scope.Tasks().Delete(ctx, done.ID); err != nil {
		return fmt.Errorf("failed to remove resubmit task from runtime table: %w", err)
	}
	if err := s.recordApprovalCommentAt(ctx, scope, task, operatorID, comment, nil, now); err != nil {
		return fmt.Errorf("failed to record approval comment: %w", err)
	}

	// 续流变量取合并后的快照；退回标记只留在任务行上，不下传
	flowVars, err := ParseVariablesJSON(merged)
	if err != nil {
		return fmt.Errorf("failed to parse merged variables: %w", err)
	}
	flowVars = stripReservedTaskVars(flowVars)
	// 合并快照里还可能有上次提交遗留的字符串数值（存量实例发起早于归一），续流前
	// 按同一 schema 再归一一次；已归一过的键幂等不命中。spi 模式下由
	// FormPolicy.NormalizeStartVariables 接管。
	flowVars, err = normalizeFlowVariablesWithPolicy(ctx, s.workflowEngine, procDef, procRC, tenantID, actor, "resubmit", flowVars)
	if err != nil {
		return fmt.Errorf("form policy: %w", err)
	}
	instanceID, startNodeID := instance.ID, task.TaskDefKey
	scope.AfterCommit(func() error {
		s.driveAfterCommit(ctx, instanceID, startNodeID, flowVars)
		return nil
	})
	return nil
}

// AbandonReturned 发起人放弃修改被退回的申请：任务按放弃完结，实例按撤回口径终止
// （结束原因「申请人撤回：放弃修改」），之后可从该单重新发起。
func (s *TaskServiceImpl) AbandonReturned(ctx context.Context, actor Actor, taskID, reason string) error {
	ctx = bindActorAPI(ctx, actor)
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
	instanceID := instanceIDOfTask(task)
	if instanceID == "" {
		return fmt.Errorf("%w: task has no associated process instance", ErrValidation)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		pending, inst, err := s.requirePendingStarterResubmit(ctx, scope, taskID)
		if err != nil {
			return err
		}
		now := time.Now()
		operatorID, username := "", ""
		if u := GetUserFromCtx(ctx); u != nil {
			operatorID, username = u.UserID, u.UserName
		}
		endReason := string(enums.EndReasonAbandoned)
		updated := &model.WfTask{
			ID:        pending.ID,
			Status:    string(enums.TaskStatusWithdrawn),
			EndedAt:   &now,
			UpdatedAt: &now,
			UpdatedBy: &username,
			EndReason: &endReason,
			Duration:  durationSince(pending.CreatedAt, now),
		}
		if reason != "" {
			updated.Comment = &reason
		}
		// 先把这张任务结掉：终止只收在途任务，已完结的行原样归档
		if err := scope.Tasks().Update(ctx, updated); err != nil {
			return fmt.Errorf("failed to abandon resubmit task: %w", err)
		}
		if err := s.recordApprovalCommentAt(ctx, scope, pending, operatorID, reason, nil, now); err != nil {
			return fmt.Errorf("failed to record approval comment: %w", err)
		}
		terminatedEvts, err := terminateProcessInstanceInTx(ctx, s.workflowEngine.GetRuntimeService(), scope.Tx(), inst.ID, constants.EndReasonPrefixWithdrawn+"：放弃修改")
		if err != nil {
			return fmt.Errorf("failed to terminate process instance after abandon: %w", err)
		}
		for _, evt := range terminatedEvts {
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, *evt); err != nil {
				return err
			}
		}
		return nil
	})
}

// requirePendingStarterResubmit 锁内重读并校验：是「待修改」任务、仍在办理中、
// 实例运行中、操作人就是办理人且同租户。
func (s *TaskServiceImpl) requirePendingStarterResubmit(ctx context.Context, scope *InstanceScope, taskID string) (*model.WfTask, *model.WfInstance, error) {
	task, err := scope.Tasks().Get(ctx, taskID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return nil, nil, fmt.Errorf("%w: task", ErrNotFound)
	}
	if !IsStarterResubmitTask(task) {
		return nil, nil, fmt.Errorf("%w: 该任务不是退回给发起人的待修改任务", ErrValidation)
	}
	switch task.Status {
	case string(enums.TaskStatusCompleted):
		return nil, nil, fmt.Errorf("task already completed: %w", ErrTaskAlreadyCompleted)
	case string(enums.TaskStatusActive):
	default:
		return nil, nil, fmt.Errorf("task is %s, only the pending resubmit task can be handled: %w", task.Status, ErrConflict)
	}
	if task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return nil, nil, fmt.Errorf("%w: task has no associated process instance", ErrValidation)
	}
	instance, err := scope.Instances().Get(ctx, *task.ProcessInstanceID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return nil, nil, fmt.Errorf("%w: process instance", ErrNotFound)
	}
	switch instance.Status {
	case string(enums.InstanceStatusActive):
	case string(enums.InstanceStatusSuspended):
		return nil, nil, fmt.Errorf("process instance is suspended, please resume it first: %w", ErrConflict)
	default:
		return nil, nil, fmt.Errorf("process instance is already %s, cannot handle the resubmit task: %w", instance.Status, ErrConflict)
	}
	operatorID := ""
	if u := GetUserFromCtx(ctx); u != nil {
		operatorID = u.UserID
	}
	if operatorID == "" {
		return nil, nil, ErrAuthenticationRequired
	}
	if task.Assignee == nil || *task.Assignee != operatorID {
		return nil, nil, fmt.Errorf("%w: only the assignee of the resubmit task can do this", ErrPermissionDenied)
	}
	if err := ensureTenantAccess(ctx, "task", task.TenantID); err != nil {
		return nil, nil, err
	}
	return task, instance, nil
}

func instanceIDOfTask(task *model.WfTask) string {
	if task.ProcessInstanceID == nil {
		return ""
	}
	return *task.ProcessInstanceID
}

// durationSince 任务办理时长（毫秒），起点缺失或时钟回拨时为空。
func durationSince(start time.Time, end time.Time) *int64 {
	if start.IsZero() || end.Before(start) {
		return nil
	}
	d := end.Sub(start).Milliseconds()
	return &d
}

func ptrOf[T any](v T) *T { return &v }
