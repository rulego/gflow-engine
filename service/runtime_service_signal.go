// 信号唤醒：RuntimeService.Signal 与等待节点超时放行，按信号名完成等待行并续跑。

package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// waitTaskEndReasonSignalled 信号唤醒写入等待任务行的 end_reason：与审批结果的
// approved/rejected 区分开，等待行不是审批票。
const waitTaskEndReasonSignalled = "signalled"

// waitTaskEndReasonTimeoutApproved 等待节点超时放行写入的 end_reason，与信号唤醒
// 区分唤醒来源。
const waitTaskEndReasonTimeoutApproved = "timeout_auto_approved"

// waitTaskRowSignal 读取等待任务行变量里的信号名（引擎建行时写入）。行变量缺失、
// 损坏或信号名不是字符串时返回空串，调用方按无法放行处理。
func waitTaskRowSignal(task *model.WfTask) string {
	if task == nil || task.Variables == nil {
		return ""
	}
	parsed, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return ""
	}
	name, _ := parsed[constants.VarsWaitTaskSignal].(string)
	return trimSignalName(name)
}

// Signal 按信号名唤醒流程实例上等待中的 waitTask 任务，实现见 RuntimeService.Signal。
func (s *RuntimeServiceImpl) Signal(ctx context.Context, actor Actor, processInstanceID, signal string, vars map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty: %w", ErrValidation)
	}
	signal = trimSignalName(signal)
	if signal == "" {
		return fmt.Errorf("signal cannot be empty: %w", ErrValidation)
	}
	// 信号携带的业务变量与实例变量写接口同口径：设计器标记"仅审批人填写"
	// 的字段不得经信号写入。校验在进锁前做（流程定义读取不走事务连接）。
	if len(vars) > 0 {
		inst, err := s.instanceDAO.Get(ctx, processInstanceID)
		if err != nil {
			return fmt.Errorf("failed to get process instance: %w", err)
		}
		if inst == nil {
			return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
		}
		if err := ensureTenantAccess(ctx, "process instance", inst.TenantID); err != nil {
			return err
		}
		keys := make([]string, 0, len(vars))
		for k := range vars {
			if !isReservedInstanceVariableKey(k) {
				keys = append(keys, k)
			}
		}
		if err := s.rejectApproverOnlyInstanceVarWrites(ctx, inst, keys...); err != nil {
			return err
		}
	}
	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		resumeFrom, err := s.signalWaitTasksInTx(ctx, scope, processInstanceID, signal, "", vars, waitTaskEndReasonSignalled, "")
		if err != nil {
			return err
		}
		if resumeFrom != "" {
			s.resumeWaitTasksAfterCommit(ctx, scope, processInstanceID, resumeFrom)
		}
		return nil
	})
}

// SignalWaitTaskTimeout 等待节点超时放行，实现见 RuntimeServiceInternal.SignalWaitTaskTimeout。
func (s *RuntimeServiceImpl) SignalWaitTaskTimeout(ctx context.Context, processInstanceID, nodeID, signal string) error {
	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		resumeFrom, err := s.signalWaitTasksInTx(ctx, scope, processInstanceID, signal, nodeID, nil, waitTaskEndReasonTimeoutApproved, OverdueAutoApproveComment)
		if err != nil {
			return err
		}
		if resumeFrom != "" {
			s.resumeWaitTasksAfterCommit(ctx, scope, processInstanceID, resumeFrom)
		}
		return nil
	})
}

// trimSignalName 去除信号名首尾空白；空白信号名与空串同义。
func trimSignalName(signal string) string {
	return strings.TrimSpace(signal)
}

// signalWaitTasksInTx 在实例行锁事务内完成信号匹配并置等待行为完成，返回续跑起始
// 节点 ID（无匹配行时为空串），Signal 与超时放行共用。nodeID 非空时只在该节点的
// 行里匹配，超时放行用它限定到自己这一个节点，不碰别的节点上同名信号的行。
//
// 调用方必须经 WithInstanceTx 进入，并负责提交后从返回节点注册续跑。
func (s *RuntimeServiceImpl) signalWaitTasksInTx(
	ctx context.Context, scope *InstanceScope, processInstanceID, signal, nodeID string,
	vars map[string]interface{}, endReason, comment string,
) (string, error) {
	instance, err := scope.Instances().Get(ctx, processInstanceID)
	if err != nil {
		return "", fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return "", fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	}
	// 鉴权与实例级变更同口径：发起人/管理员/系统；内部调用模式豁免属主校验。
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return "", err
	}
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return "", err
	}
	if instance.Status == string(enums.InstanceStatusSuspended) {
		return "", fmt.Errorf("process instance is suspended, resume it before signalling: %w", ErrConflict)
	}

	rows, err := s.waitTaskRowsInTx(ctx, scope, processInstanceID, nodeID)
	if err != nil {
		return "", err
	}
	matched := matchWaitTaskRows(rows, signal)
	if len(matched.completed) > 0 && len(matched.waiting) == 0 {
		return "", fmt.Errorf("signal %q already delivered, wait task completed: %w", signal, ErrConflict)
	}
	if len(matched.waiting) == 0 {
		return "", fmt.Errorf("no waiting task for signal %q on instance %s: %w", signal, processInstanceID, ErrNotFound)
	}

	if err := s.mergeSignalVarsInTx(ctx, scope, instance, vars); err != nil {
		return "", err
	}

	// 匹配到的等待行全部完成，续跑只从第一行的节点发起一次：同名信号落在并行块的
	// 多条分支上时各分支同时了结，由 ExecuteNext 判定后走合流恢复一并重入其余分支
	// （见 fork_aware_resume.go）。
	resumeFrom := ""
	for _, row := range matched.waiting {
		if err := completeWaitTaskRow(ctx, scope, row, endReason, comment); err != nil {
			return "", err
		}
		if resumeFrom == "" {
			resumeFrom = row.TaskDefKey
		}
	}
	return resumeFrom, nil
}

// waitTaskSignalMatches 行变量里的信号名是否与目标一致。行变量由引擎建行时写入，
// 解析失败或信号名不是字符串都按不匹配处理，损坏行留给超时/人工介入，不误唤醒。
func waitTaskSignalMatches(row *model.WfTask, signal string) bool {
	if signal == "" {
		return false
	}
	return waitTaskRowSignal(row) == signal
}

// waitTaskRowsInTx 读取实例名下全部 waitTask 行（含终态行，重复唤醒判定要读它）。
// nodeID 非空时只读该节点的行。
func (s *RuntimeServiceImpl) waitTaskRowsInTx(ctx context.Context, scope *InstanceScope, processInstanceID, nodeID string) ([]*model.WfTask, error) {
	return listAllTasks(ctx, scope.Tasks(), &dto.TaskQuery{
		InstanceID: &processInstanceID,
		TaskDefKey: nodeID,
		TaskTypes:  []string{constants.TaskTypeWaitTask},
	})
}

// waitTaskMatch 实例上按信号名匹配到的等待行与已完成行。
type waitTaskMatch struct {
	waiting   []*model.WfTask
	completed []*model.WfTask
}

// matchWaitTaskRows 把实例名下的 waitTask 行按信号名与状态分类。等待中＝
// active/pending；suspended 是实例级联冻结的产物，不参与分类，挂起实例在入口已拒绝。
func matchWaitTaskRows(rows []*model.WfTask, signal string) waitTaskMatch {
	var m waitTaskMatch
	for _, row := range rows {
		if row == nil || !waitTaskSignalMatches(row, signal) {
			continue
		}
		switch row.Status {
		case string(enums.TaskStatusActive), string(enums.TaskStatusPending):
			m.waiting = append(m.waiting, row)
		case string(enums.TaskStatusCompleted):
			m.completed = append(m.completed, row)
		}
	}
	return m
}

// mergeSignalVarsInTx 把唤醒变量并入实例变量。引擎保留键剥除，与审批提交的变量
// 合并同口径，保留键由各自专用路径维护。
func (s *RuntimeServiceImpl) mergeSignalVarsInTx(ctx context.Context, scope *InstanceScope, instance *model.WfInstance, vars map[string]interface{}) error {
	if len(vars) == 0 {
		return nil
	}
	existing, err := ParseVariablesJSON(instance.Variables)
	if err != nil {
		return fmt.Errorf("failed to parse instance variables: %w", err)
	}
	if existing == nil {
		existing = map[string]interface{}{}
	}
	for k, v := range vars {
		if isReservedInstanceVariableKey(k) {
			continue
		}
		existing[k] = v
	}
	return s.setProcessInstanceVariablesInTx(ctx, scope.Tx(), instance.ID, existing)
}

// completeWaitTaskRow 在行锁事务内把等待行置为完成。end_reason 标记唤醒来源
// （signal / 超时放行），供时间线与归档审计区分。
func completeWaitTaskRow(ctx context.Context, scope *InstanceScope, task *model.WfTask, endReason, comment string) error {
	now := time.Now()
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	updated := &model.WfTask{
		ID:        task.ID,
		Status:    string(enums.TaskStatusCompleted),
		EndedAt:   &now,
		EndReason: &endReason,
		UpdatedAt: &now,
		UpdatedBy: &username,
	}
	if comment != "" {
		updated.Comment = &comment
	}
	durMs := int64(0)
	if !task.CreatedAt.IsZero() {
		durMs = now.Sub(task.CreatedAt).Milliseconds()
		if durMs < 0 {
			durMs = 0
		}
	}
	updated.Duration = &durMs
	if err := scope.Tasks().Update(ctx, updated); err != nil {
		return fmt.Errorf("failed to complete wait task %s: %w", task.ID, err)
	}
	return nil
}

// resumeWaitTasksAfterCommit 事务提交后从 waitTask 节点续跑。状态已提交，驱动失败
// 只告警，实例交由卡死巡检补救，与任务完成路径的 driveAfterCommit 同口径。ctx 经
// WithoutCancel 脱离入口取消，客户端断连不中断已提交状态的续流。
func (s *RuntimeServiceImpl) resumeWaitTasksAfterCommit(ctx context.Context, scope *InstanceScope, instanceID, nodeID string) {
	scope.AfterCommit(func() error {
		driveCtx := context.WithoutCancel(ctx)
		if err := s.ExecuteNext(driveCtx, instanceID, nodeID, nil); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instanceId": instanceID,
				"node":       nodeID,
			}).Error("post-signal drive failed; committed state stands, instance awaits stuck-instance rescue")
		}
		return nil
	})
}
