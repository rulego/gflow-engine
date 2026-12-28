package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// DiagnosticsProvider 实例诊断快照可选接口（不扩展 RuntimeService 主接口，
// 宿主可对 engine.GetRuntimeService() 做类型断言后调用）。
type DiagnosticsProvider interface {
	GetInstanceDiagnostics(ctx context.Context, actor Actor, instanceID string) (*dto.InstanceDiagnostics, error)
}

var _ DiagnosticsProvider = (*RuntimeServiceImpl)(nil)

// GetInstanceDiagnostics 返回实例诊断快照：租户/可见性校验与详情同源，跨租户按
// ErrNotFound 伪装；任务计数取运行表（active/pending/suspended）；stuck 口径与
// GetStuckProcessInstances 一致（active 且无任何在途任务）；不返回变量内容。
func (s *RuntimeServiceImpl) GetInstanceDiagnostics(ctx context.Context, actor Actor, instanceID string) (*dto.InstanceDiagnostics, error) {
	ctx = bindActor(ctx, actor)
	if instanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty: %w", ErrValidation)
	}
	instance, err := s.instanceDAO.Get(ctx, instanceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil && s.hiInstanceDAO != nil {
		instance, err = s.hiInstanceDAO.Get(ctx, instanceID)
		if err != nil {
			return nil, fmt.Errorf("failed to get process instance: %w", err)
		}
	}
	if instance == nil {
		return nil, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		if errors.Is(err, ErrPermissionDenied) {
			return nil, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
		}
		return nil, err
	}

	counts := map[string]int{}
	if s.taskDAO != nil {
		wt := s.taskDAO.Underlying().WfTask
		rows, cerr := wt.WithContext(ctx).
			Where(wt.ProcessInstanceID.Eq(instanceID)).
			Where(wt.Status.In(string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended))).
			Find()
		if cerr != nil {
			return nil, fmt.Errorf("failed to count instance tasks: %w", cerr)
		}
		for _, t := range rows {
			counts[t.Status]++
		}
	}

	d := &dto.InstanceDiagnostics{
		InstanceID:     instance.ID,
		TenantID:       instance.TenantID,
		ProcessID:      instance.ProcessID,
		Status:         instance.Status,
		ActiveTasks:    counts[string(enums.TaskStatusActive)],
		PendingTasks:   counts[string(enums.TaskStatusPending)],
		SuspendedTasks: counts[string(enums.TaskStatusSuspended)],
		CreatedAt:      instance.CreatedAt,
		EndedAt:        instance.EndedAt,
		LastUpdatedAt:  instance.UpdatedAt,
	}
	if instance.CurrentActivity != nil {
		d.CurrentActivity = *instance.CurrentActivity
	}
	if instance.Variables != nil {
		d.VariablesBytes = len(*instance.Variables)
	}
	if instance.EndReason != nil {
		d.EndReasonCode = constants.EndReasonCodeOf(*instance.EndReason)
	}
	inFlight := d.ActiveTasks + d.PendingTasks + d.SuspendedTasks
	d.Stuck = instance.Status == string(enums.InstanceStatusActive) && inFlight == 0
	return d, nil
}
