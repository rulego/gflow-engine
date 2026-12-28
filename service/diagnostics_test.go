package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
)

func seedDiagInstance(t *testing.T, q *query.Query, id, status, endReason, vars string) {
	t.Helper()
	now := time.Now().Add(-time.Hour)
	inst := &model.WfInstance{
		ID: id, ProcessID: "proc-diag", Name: id, Status: status,
		TenantID: "t1", CreatedBy: "starter", StartUserID: "starter", CreatedAt: now,
		UpdatedAt: &now,
	}
	if endReason != "" {
		inst.EndReason = &endReason
		inst.EndedAt = &now
	}
	if vars != "" {
		inst.Variables = &vars
	}
	require.NoError(t, q.WfInstance.Create(inst))
}

func seedDiagTask(t *testing.T, q *query.Query, id, instID, status string) {
	t.Helper()
	instIDCopy := instID
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: id, ProcessInstanceID: &instIDCopy, ProcessID: "proc-diag",
		TaskDefKey: "a", Name: "a", TaskType: "userTask", Status: status,
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
}

func diagRS(q *query.Query) *RuntimeServiceImpl {
	return &RuntimeServiceImpl{
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:       dao.NewTaskDAOWithQuery(q),
	}
}

func TestGetInstanceDiagnostics(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	rs := diagRS(q)
	actor := Actor{UserID: "u1", TenantID: "t1"}

	// active + active/pending/suspended 任务计数，stuck=false
	seedDiagInstance(t, q, "diag-active", string(enums.InstanceStatusActive), "", `{"amount":123,"name":"sensitive"}`)
	seedDiagTask(t, q, "dt-a", "diag-active", string(enums.TaskStatusActive))
	seedDiagTask(t, q, "dt-p", "diag-active", string(enums.TaskStatusPending))
	seedDiagTask(t, q, "dt-s", "diag-active", string(enums.TaskStatusSuspended))
	d, err := rs.GetInstanceDiagnostics(ctx, actor, "diag-active")
	require.NoError(t, err)
	require.Equal(t, "diag-active", d.InstanceID)
	require.Equal(t, "t1", d.TenantID)
	require.Equal(t, "proc-diag", d.ProcessID)
	require.Equal(t, string(enums.InstanceStatusActive), d.Status)
	require.Equal(t, 1, d.ActiveTasks)
	require.Equal(t, 1, d.PendingTasks)
	require.Equal(t, 1, d.SuspendedTasks)
	require.False(t, d.Stuck)
	require.Equal(t, len(`{"amount":123,"name":"sensitive"}`), d.VariablesBytes)
	require.NotNil(t, d.LastUpdatedAt)
	require.NotNil(t, d.CreatedAt)
	// 不泄露变量内容
	raw, err := json.Marshal(d)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "sensitive")
	require.NotContains(t, string(raw), "amount")

	// active 无任务：stuck=true
	seedDiagInstance(t, q, "diag-stuck", string(enums.InstanceStatusActive), "", "")
	d, err = rs.GetInstanceDiagnostics(ctx, actor, "diag-stuck")
	require.NoError(t, err)
	require.True(t, d.Stuck)
	require.LessOrEqual(t, d.VariablesBytes, len("{}"), "空变量按存储默认 {} 计体积")

	// suspended 无任务：stuck=false（仅 active 判卡死）
	seedDiagInstance(t, q, "diag-susp", string(enums.InstanceStatusSuspended), "", "")
	d, err = rs.GetInstanceDiagnostics(ctx, actor, "diag-susp")
	require.NoError(t, err)
	require.False(t, d.Stuck)

	// 终态实例：stuck=false，endReasonCode 派生
	seedDiagInstance(t, q, "diag-done", string(enums.InstanceStatusTerminated), "审批拒绝：材料不全", "")
	seedDiagTask(t, q, "dt-done", "diag-done", string(enums.TaskStatusCompleted))
	d, err = rs.GetInstanceDiagnostics(ctx, actor, "diag-done")
	require.NoError(t, err)
	require.False(t, d.Stuck)
	require.Zero(t, d.ActiveTasks)
	require.NotEmpty(t, d.EndReasonCode)
	require.NotNil(t, d.EndedAt)

	// 跨租户按 NotFound 伪装；不存在同样 NotFound
	_, err = rs.GetInstanceDiagnostics(ctx, Actor{UserID: "u2", TenantID: "t2"}, "diag-active")
	require.ErrorIs(t, err, ErrInstanceNotFound)
	_, err = rs.GetInstanceDiagnostics(ctx, actor, "diag-missing")
	require.ErrorIs(t, err, ErrInstanceNotFound)
	_, err = rs.GetInstanceDiagnostics(ctx, actor, "")
	require.ErrorIs(t, err, ErrValidation)

	// 断言接口可被宿主类型断言
	var provider DiagnosticsProvider = rs
	_, err = provider.GetInstanceDiagnostics(ctx, actor, "diag-active")
	require.NoError(t, err)
}
