package service

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCodedErrorSentinelAndCode(t *testing.T) {
	err := NewCodedError(ErrValidation, "form.field_readonly", "字段只读", map[string]any{"field": "amount"})
	require.ErrorIs(t, err, ErrValidation)

	code, params, ok := ErrorCodeOf(err)
	require.True(t, ok)
	require.Equal(t, "form.field_readonly", code)
	require.Equal(t, map[string]any{"field": "amount"}, params)

	wrapped := fmt.Errorf("wrap: %w", err)
	require.ErrorIs(t, wrapped, ErrValidation)
	code, params, ok = ErrorCodeOf(wrapped)
	require.True(t, ok)
	require.Equal(t, "form.field_readonly", code)
	require.Equal(t, map[string]any{"field": "amount"}, params)
}

func TestErrorCodeOfNonCodedAndEmpty(t *testing.T) {
	_, _, ok := ErrorCodeOf(errors.New("plain"))
	require.False(t, ok)
	_, _, ok = ErrorCodeOf(nil)
	require.False(t, ok)
	_, _, ok = ErrorCodeOf(NewCodedError(ErrConflict, "", "空码", nil))
	require.False(t, ok)
}

func TestCodedErrorMessageFallback(t *testing.T) {
	coded := &CodedError{Sentinel: ErrConflict, Code: "task.state_conflict"}
	require.Equal(t, ErrConflict.Error(), coded.Error(), "Message 缺省时回落 Sentinel 文本")
	require.Equal(t, ErrConflict.Error(), errors.Unwrap(&CodedError{Sentinel: ErrConflict}).Error())

	onlyCode := &CodedError{Code: "task.state_conflict"}
	require.Equal(t, "task.state_conflict", onlyCode.Error(), "无 Message 无 Sentinel 时回落 Code")
	require.Nil(t, errors.Unwrap(onlyCode))

	var nilCoded *CodedError
	require.Equal(t, "", nilCoded.Error())
	require.Nil(t, nilCoded.Unwrap())
}
