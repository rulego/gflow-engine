package service

// Tests for runtime_service_signal.go: waitTask row matching by signal name.

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

func signalTestRow(id, status, signal string) *model.WfTask {
	vars := ""
	if signal != "" {
		vars = `{"` + constants.VarsWaitTaskSignal + `":"` + signal + `"}`
	}
	return &model.WfTask{ID: id, Status: status, Variables: &vars}
}

func signalRowVars(s string) *string { return &s }

func TestTrimSignalName(t *testing.T) {
	assert.Equal(t, "go_live", trimSignalName("  go_live\t"))
	assert.Equal(t, "", trimSignalName("   "))
}

func TestWaitTaskSignalMatches(t *testing.T) {
	row := signalTestRow("t1", string(enums.TaskStatusActive), "go_live")
	assert.True(t, waitTaskSignalMatches(row, "go_live"))
	assert.False(t, waitTaskSignalMatches(row, "other"))
	// 非字符串的信号名不匹配；引擎写入的行变量恒为字符串
	row.Variables = signalRowVars(`{"` + constants.VarsWaitTaskSignal + `":123}`)
	assert.False(t, waitTaskSignalMatches(row, "123"))
	// 行变量损坏按不匹配处理：不误唤醒
	row.Variables = signalRowVars(`{broken`)
	assert.False(t, waitTaskSignalMatches(row, "go_live"))
	// 空变量行不匹配任何信号
	row.Variables = nil
	assert.False(t, waitTaskSignalMatches(row, "go_live"))
}

func TestMatchWaitTaskRows(t *testing.T) {
	rows := []*model.WfTask{
		signalTestRow("waiting-1", string(enums.TaskStatusActive), "s1"),
		signalTestRow("waiting-2", string(enums.TaskStatusPending), "s1"),
		signalTestRow("frozen", string(enums.TaskStatusSuspended), "s1"),
		signalTestRow("done", string(enums.TaskStatusCompleted), "s1"),
		signalTestRow("killed", string(enums.TaskStatusTerminated), "s1"),
		signalTestRow("other-signal", string(enums.TaskStatusActive), "s2"),
		signalTestRow("no-vars", string(enums.TaskStatusActive), ""),
	}

	m := matchWaitTaskRows(rows, "s1")
	assert.Len(t, m.waiting, 2, "active/pending 算等待中，suspended 是级联冻结不算")
	assert.Len(t, m.completed, 1)
	for _, r := range m.waiting {
		assert.NotEqual(t, "frozen", r.ID)
	}

	m = matchWaitTaskRows(rows, "s2")
	assert.Len(t, m.waiting, 1)
	assert.Empty(t, m.completed)

	m = matchWaitTaskRows(rows, "s3")
	assert.Empty(t, m.waiting)
	assert.Empty(t, m.completed)
}

// TestSignal_EmptyInstanceIDIsValidationError 空实例 ID 属调用方输入错误，
// 按校验错误返回，宿主映射 4xx 而不是 500。
func TestSignal_EmptyInstanceIDIsValidationError(t *testing.T) {
	eng, err := NewWorkflowEngineBuilder().SetName("signal-empty-id-test").Build()
	require.NoError(t, err)
	rs := &RuntimeServiceImpl{workflowEngine: eng}

	err = rs.Signal(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, "", "go_live", nil)

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrValidation), "%v", err)
	assert.True(t, IsUserError(err))
}
