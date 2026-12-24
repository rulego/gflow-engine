package e2e

// 等待节点的恢复与列表口径用例：等待中的实例不是卡死实例；等待任务行不进
// 待办/已办/签收任何口径；签收被拒。等待中重启恢复的行为由 wait_task_test.go
// 的 TestE2E_WaitTask_RestoreThenSignal 覆盖，本文件不再重复。

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// TestE2E_WaitTask_NotStuckWhileWaiting 等待中的实例有 active 任务行，卡死巡检
// （active 但无未决任务）不把它判为卡死。
func TestE2E_WaitTask_NotStuckWhileWaiting(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_scope_stuck", "等待不卡死", "go_live", nil)
	instID := env.startInstance("wt_scope_stuck", "starter")
	env.waitingTaskOf(instID)

	stuck, err := env.engine.GetRuntimeService().GetStuckProcessInstances(
		env.userCtx("admin"), adminActor())
	require.NoError(t, err)
	for _, inst := range stuck {
		require.NotEqual(t, instID, inst.ID, "等待中的实例不应被判为卡死")
	}
}

// TestE2E_WaitTask_ExcludedFromTodoDoneSign 待办/已办/签收列表不出现等待任务行：
// 待办与已办按办理人匹配，等待行无办理人、无候选池；签收被类型守卫拒绝。
func TestE2E_WaitTask_ExcludedFromTodoDoneSign(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_scope_lists", "等待列表口径", "go_live", nil)
	instID := env.startInstance("wt_scope_lists", "starter")
	row := env.waitingTaskOf(instID)
	starter := service.Actor{UserID: "starter", TenantID: e2eTenantID}

	// 待办：等待行无办理人，不构成待办入口
	require.Eventually(t, func() bool {
		todo, total, err := env.engine.GetRuntimeService().GetTodoProcessInstanceList(
			env.userCtx("starter"), starter, 1, 10, "", nil, "created_at", false)
		require.NoError(t, err)
		_ = todo
		return total == 0
	}, 2*time.Second, 20*time.Millisecond, "等待中的实例不应出现在发起人待办")

	// 已办：等待行未办理，不进已办
	done, total, err := env.engine.GetRuntimeService().GetDoneProcessInstanceList(
		env.userCtx("starter"), starter, 1, 10, "", nil, "created_at", false, "")
	require.NoError(t, err)
	assert.Zero(t, total, "等待中的实例不应出现在发起人已办")
	assert.Empty(t, done)

	// 签收：类型守卫拒绝；否则签收人会拿到一张无法推进的行
	err = env.engine.GetTaskService().Claim(env.userCtxAs("starter"), starter, row.ID)
	require.Error(t, err)
	assert.ErrorIs(t, err, service.ErrTaskNotClaimable)
}

// TestE2E_WaitTask_RegisteredAsSuspendType 等待节点经注册表登记为挂起类型：
// 重启恢复按挂起语义重入节点等待（不报"无可恢复任务"），恢复后行保持等待。
func TestE2E_WaitTask_RegisteredAsSuspendType(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_scope_suspend", "等待挂起类型", "go_live", nil)
	instID := env.startInstance("wt_scope_suspend", "starter")
	env.waitingTaskOf(instID)

	// RestoreProcessInstance 对无 active 任务的实例报错；等待行 active，
	// 恢复成功即证明等待节点被按挂起语义识别
	env.restoreInstance(instID)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))
	assert.Equal(t, 1, env.allTaskCountByDefKey(instID, "wait_node"), "恢复不产生重复行")
}

// TestE2E_WaitTask_DetailVariablesExcludeSignal 实例停在等待节点时详情变量取等待行
// 的快照：表单数据照常带出，匹配信号用的引擎键不外露。
func TestE2E_WaitTask_DetailVariablesExcludeSignal(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_scope_detail", "等待详情变量", "go_live", nil)
	instID := env.startInstanceWithVars("wt_scope_detail", "starter", map[string]interface{}{"amount": 500})
	env.waitingTaskOf(instID)

	detail, err := env.detailAs("starter", instID)
	require.NoError(t, err)
	require.NotNil(t, detail.Variables)
	assert.Equal(t, float64(500), detail.Variables["amount"], "表单变量照常带出")
	for _, key := range []string{"waitSignal", "_waitSignal", constants.VarsWaitTaskSignal} {
		assert.NotContains(t, detail.Variables, key, "信号名是引擎内部键，不进详情变量")
	}
}
