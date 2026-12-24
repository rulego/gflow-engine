package e2e

// 等待节点的唤醒范围：同名信号配在多个节点上时一次唤醒全部放行，超时放行只放到期
// 的那一行，同一个节点被唤醒后不再等第二次。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// deployForkTwoWaitProcess 部署 fork → [wait_a, wait_b] → join → end，两条等待分支
// 配同一个信号名。waitATimeout 非空时只给 wait_a 配超时策略。
func (e *e2eTestEnv) deployForkTwoWaitProcess(processKey, signal string, waitATimeout map[string]interface{}) {
	e.t.Helper()
	waitA := map[string]interface{}{"signal": signal}
	for k, v := range waitATimeout {
		waitA[k] = v
	}
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": processKey, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "fork1", "type": "fork", "name": "Fork"},
				{"id": "wait_a", "type": "waitTask", "name": "等待 A", "configuration": waitA},
				{"id": "wait_b", "type": "waitTask", "name": "等待 B", "configuration": map[string]interface{}{"signal": signal}},
				{"id": "join1", "type": "join", "name": "Join", "configuration": map[string]interface{}{"timeout": 5}},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "fork1", "toId": "wait_a", "type": "Success"},
				{"fromId": "fork1", "toId": "wait_b", "type": "Success"},
				{"fromId": "wait_a", "toId": "join1", "type": "Success"},
				{"fromId": "wait_b", "toId": "join1", "type": "Success"},
				{"fromId": "join1", "toId": "end", "type": "Success"},
			},
		},
	}
	e.deployRawProcessDef(processKey, def)
}

func startForkTwoWaitInstance(t *testing.T, env *e2eTestEnv, processKey string) (instanceID, waitAID, waitBID string) {
	t.Helper()
	instanceID = env.startInstance(processKey, "starter")
	require.Eventually(t, func() bool {
		return env.activeTaskCountByDefKey(instanceID, "wait_a") == 1 &&
			env.activeTaskCountByDefKey(instanceID, "wait_b") == 1
	}, 3*time.Second, 20*time.Millisecond, "两条等待分支的行应同时就绪")
	return instanceID, env.firstActiveTaskIDByDefKey(instanceID, "wait_a"), env.firstActiveTaskIDByDefKey(instanceID, "wait_b")
}

// 一次唤醒放行两条分支上同名信号的等待行，两条分支都续跑到 join，合流后实例完成。
func TestE2E_WaitTask_SignalWakesEveryNodeWithTheName(t *testing.T) {
	env := newE2EEnv(t)
	env.deployForkTwoWaitProcess("wt_fork_same_signal", "both_ready", nil)
	instID, _, _ := startForkTwoWaitInstance(t, env, "wt_fork_same_signal")

	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "both_ready", nil))

	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 5*time.Second, 20*time.Millisecond, "两条等待分支都应续跑到 join 并合流完成")
}

// 超时放行只放行到期的那一行：同名信号的另一条等待分支不受影响，仍等它的唤醒。
func TestE2E_WaitTask_TimeoutApproveOnlyReleasesItsOwnNode(t *testing.T) {
	env := newE2EEnv(t)
	env.deployForkTwoWaitProcess("wt_fork_timeout_one", "both_ready",
		map[string]interface{}{"timeout": map[string]interface{}{"dueInMinutes": 60, "action": "autoApprove"}})
	instID, waitAID, _ := startForkTwoWaitInstance(t, env, "wt_fork_timeout_one")
	expireTask(t, env, waitAID)

	stats, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, service.OverdueRunStats{AutoHandled: 1}, stats)

	require.Eventually(t, func() bool {
		return env.activeTaskCountByDefKey(instID, "wait_a") == 0
	}, 3*time.Second, 20*time.Millisecond, "到期的等待行应已放行")
	require.Never(t, func() bool { return env.activeTaskCountByDefKey(instID, "wait_b") == 0 },
		settleWindow, 20*time.Millisecond, "未到期的同名等待行应继续等待")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "一条分支放行后实例仍在途")

	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "both_ready", nil))
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 5*time.Second, 20*time.Millisecond, "另一条分支唤醒后合流完成")
}

// 同一个节点只等一次：唤醒后流程再流转到它，节点见到已完成的等待行直接放行，不建
// 新行。要再等一次得换一个节点，或经驳回/退回重走（重走会作废上一轮的行）。
func TestE2E_WaitTask_SecondArrivalDoesNotWaitAgain(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWaitProcess("wt_wait_twice", "等待", "go", nil)
	instID := env.startInstance("wt_wait_twice", "starter")
	require.Eventually(t, func() bool { return env.activeTaskCountByDefKey(instID, "wait_node") == 1 },
		3*time.Second, 20*time.Millisecond, "等待行应已创建")
	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instID, "go", nil))
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 5*time.Second, 20*time.Millisecond)

	// 从等待节点再驱动一次，等价于流程经条件分支绕回它
	require.NoError(t, env.engine.GetRuntimeServiceInternal().ExecuteNext(context.Background(), instID, "wait_node", nil))
	require.Never(t, func() bool { return env.activeTaskCountByDefKey(instID, "wait_node") > 0 },
		settleWindow, 20*time.Millisecond, "节点不应重新进入等待")
	assert.Equal(t, string(enums.InstanceStatusCompleted), env.instanceStatus(instID))
}
