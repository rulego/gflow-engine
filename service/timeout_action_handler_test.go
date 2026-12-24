package service

import (
	"context"
	"errors"
	"testing"

	"github.com/rulego/gflow-engine/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingHandler struct{ tasks []string }

func (h *recordingHandler) HandleTimeout(_ context.Context, task *model.WfTask) error {
	h.tasks = append(h.tasks, task.ID)
	return nil
}

// resetTimeoutActionHandlersForTest 清空进程级注册表。注册表没有注销接口，测试
// 收尾时复位，重复跑（-count=2）才注册得进去。
func resetTimeoutActionHandlersForTest() {
	timeoutActionMu.Lock()
	timeoutActionHandlers = map[string]TimeoutActionHandler{}
	timeoutActionMu.Unlock()
}

func TestRegisterTimeoutActionHandler(t *testing.T) {
	resetTimeoutActionHandlersForTest()
	t.Cleanup(resetTimeoutActionHandlersForTest)

	h := &recordingHandler{}
	require.NoError(t, RegisterTimeoutActionHandler("testEscalate", h))
	assert.True(t, IsTimeoutActionRegistered("testEscalate"))

	// 内置动作名与已注册名都拒绝，哨兵可识别
	err := RegisterTimeoutActionHandler("testEscalate", &recordingHandler{})
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrTimeoutActionAlreadyRegistered))
	for _, builtin := range []string{"", TimeoutActionRemind, TimeoutActionAutoApprove, TimeoutActionAutoReject} {
		assert.Error(t, RegisterTimeoutActionHandler(builtin, &recordingHandler{}), "内置动作名 %q", builtin)
	}
	assert.Error(t, RegisterTimeoutActionHandler("testNil", nil))

	assert.Same(t, h, LookupTimeoutActionHandler("testEscalate"))
	assert.Nil(t, LookupTimeoutActionHandler("neverRegistered"))
}
