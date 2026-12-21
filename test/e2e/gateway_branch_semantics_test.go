// Package e2e — 并行/包容网关的分支语义用例。
//
// 固定的性质：
//   - 挂起节点（审批/子流程/延时）阻塞 join 的排空兜底，未送达的分支不能被当作
//     "条件未执行"放行；
//   - 分支了结只看任务行，恢复入口沿已执行路径选、越过已执行节点续流，不重跑
//     副作用节点；
//   - 起始节点自身有事要推进（下一张顺序票、驳回、下游没走到）时只重入本节点。
//
// 用例全部走设计器产物形态的 DSL：部署 → 发起 → TaskService 审批。
package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// ---------------------------------------------------------------------------
// 混用分支：审批 + 不含审批的分支
// ---------------------------------------------------------------------------

// fork → [task_a(审批), cc_b(抄送)] → join → end
//
// 抄送分支启动即送达 join，fork 随审批分支挂起而排空。审批没通过前实例必须在途，
// 启动驱动彻底落定（join 等满超时）之后也不能完结。
func TestE2E_ParallelGateway_MixedApprovalAndSyncBranch_WaitsForApproval(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_mixed", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwCcTask("cc_b", "user_x"),
	}, []string{"task_a", "cc_b"}, []string{"task_a", "cc_b"})

	instID := env.startInstance("gw_par_mixed", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitDriveIdle(instID)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"instance must stay active once the start drive has fully settled")
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_a")), "the approval branch must stay pending")

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Equal(t, []string{"completed(approved)"}, env.gwTaskStates(instID)["task_a"])
	assert.Len(t, env.gwRows(instID, "cc_b"), 1, "the sync branch must not run a second time on resume")
}

// 设计器允许并行容器留空分支：空分支首节点直接连 join（fork → join）。
func TestE2E_ParallelGateway_EmptyBranch_WaitsForApprovalBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployGatewayProcess("gw_par_empty_branch", "fork",
		[]gatewayNode{gwFork, gwUserTask("task_a", "single", "user_a"), gwJoin("join", 2)},
		gwEdge("fork", "task_a", "Success"), gwEdge("fork", "join", "Success"),
		gwEdge("task_a", "join", "Success"), gwEdge("join", "end", "Success"))

	instID := env.startInstance("gw_par_empty_branch", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitDriveIdle(instID)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"instance must stay active once the start drive has fully settled")

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// fork → [task_a(审批), d(延时)] → join → end
//
// 延时到期是延时节点在自己的驱动里续流，没有审批动作来触发合流：延时先到时实例
// 必须继续等审批；审批先通过时延时到期后要有人把 join 收齐。
func TestE2E_ParallelGateway_MixedApprovalAndDelayBranch(t *testing.T) {
	const key = "gw_par_mixed_delay"
	deploy := func(env *e2eTestEnv, delayMs int) {
		env.deployParallelGateway(key, []gatewayNode{
			gwUserTask("task_a", "single", "user_a"), gwDelay("d", delayMs),
		}, []string{"task_a", "d"}, []string{"task_a", "d"})
	}

	t.Run("delay fires first, approval still pending", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env, 400)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwWaitRowStatus(instID, "d", string(enums.TaskStatusCompleted))
		env.gwWaitDriveIdle(instID)
		assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
			"a finished delay branch must not complete the instance while the approval is pending")
		assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_a")))

		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
		assert.Len(t, env.gwRows(instID, "d"), 1, "the finished delay must not be re-entered on resume")
	})

	t.Run("approval first, completes when the delay fires", func(t *testing.T) {
		env := newE2EEnv(t)
		// 延时留足余量，保证审批一定落在延时到期之前
		deploy(env, 1500)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		require.Len(t, env.gwWaitRowStatus(instID, "d", string(enums.TaskStatusPending)), 1)
		env.gwApprove(instID, "task_a")
		assert.NotEqual(t, string(enums.InstanceStatusCompleted), env.instanceStatus(instID),
			"the instance must wait for the delay branch")

		assert.Equal(t, int64(1), env.gwWaitCompleted(instID),
			"the delay firing must itself trigger the join")
		assert.Len(t, env.gwRows(instID, "d"), 1)
	})
}

// ---------------------------------------------------------------------------
// 审批之后的分支尾部：立即推进，且恢复时不重跑
// ---------------------------------------------------------------------------

// fork → [task_a → d(延时) → cc(2 人), task_b] → join → end
//
// task_a 通过后分支应当立刻推进到延时，不必等兄弟分支；延时走完、抄送发出之后，
// 恢复只能越过这些已执行的节点续流——重跑会重复抄送、让延时重新计时。
func TestE2E_ParallelGateway_ApprovalThenDelayThenCcInBranch(t *testing.T) {
	const key = "gw_par_a_delay_cc"
	deploy := func(env *e2eTestEnv) {
		env.deployParallelGateway(key, []gatewayNode{
			gwUserTask("task_a", "single", "user_a"), gwDelay("d", 1200),
			gwCcTask("cc", "user_x", "user_y"), gwUserTask("task_b", "single", "user_b"),
		}, []string{"task_a", "task_b"}, []string{"cc", "task_b"},
			gwEdge("task_a", "d", "Success"), gwEdge("d", "cc", "Success"))
	}
	finish := func(env *e2eTestEnv, instID string) {
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
		assert.Len(t, env.gwRows(instID, "cc"), 2, "cc must be sent exactly once per recipient")
		assert.Len(t, env.gwRows(instID, "d"), 1, "the delay must run exactly once")
	}

	t.Run("branch advances as soon as its own approval is done", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwWaitActive(instID, "task_b")

		// 只批 task_a：延时立即开始，兄弟分支还在途
		env.gwApprove(instID, "task_a")
		require.Len(t, env.gwWaitRowStatus(instID, "d", string(enums.TaskStatusPending)), 1,
			"the delay must start right after task_a, without waiting for task_b")
		assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")))
		assert.Empty(t, env.gwRows(instID, "cc"), "cc must wait for the delay")

		// 延时还在计时时批 task_b：延时到期、抄送发出后要自动合流
		env.gwApprove(instID, "task_b")
		finish(env, instID)
	})

	t.Run("sibling approved first", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwWaitActive(instID, "task_b")

		env.gwApprove(instID, "task_b")
		env.gwApprove(instID, "task_a")
		finish(env, instID)
	})
}

// fork → [d(延时) → cc, task_a] → join → end
//
// 延时是分支的第一个节点：到期后抄送跑完，join 在启动驱动里等不到审批分支。
func TestE2E_ParallelGateway_DelayAsBranchNode_ResumeAfterItFires(t *testing.T) {
	const key = "gw_par_delay_first"
	deploy := func(env *e2eTestEnv, delayMs int) {
		env.deployParallelGateway(key, []gatewayNode{
			gwDelay("d", delayMs), gwCcTask("cc", "user_x"), gwUserTask("task_a", "single", "user_a"),
		}, []string{"d", "task_a"}, []string{"cc", "task_a"}, gwEdge("d", "cc", "Success"))
	}

	t.Run("delay branch finishes while approval pending", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env, 400)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwWaitRowStatus(instID, "cc", string(enums.TaskStatusCompleted))
		env.gwWaitDriveIdle(instID)
		assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
			"a finished delay+cc branch must not complete the instance")
		assert.Len(t, env.gwRows(instID, "cc"), 1)

		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
		assert.Len(t, env.gwRows(instID, "cc"), 1, "cc must not be sent again on resume")
		assert.Len(t, env.gwRows(instID, "d"), 1)
	})

	t.Run("approval first, completes when the delay fires", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env, 1500)
		instID := env.startInstance(key, "starter")
		env.gwWaitActive(instID, "task_a")
		require.Len(t, env.gwWaitRowStatus(instID, "d", string(enums.TaskStatusPending)), 1)
		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID),
			"the delay branch finishing must itself trigger the join")
		assert.Len(t, env.gwRows(instID, "cc"), 1)
	})
}

// fork → [task_a → task_x, task_b] → join → end
//
// task_a 通过后 task_x 的票应当立即生成，不必等 task_b 审批——否则并行分支退化成串行。
func TestE2E_ParallelGateway_ApprovalThenNextApprovalInBranch_NextTicketStartsImmediately(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_chain", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_x", "single", "user_x"),
		gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_x", "task_b"}, gwEdge("task_a", "task_x", "Success"))

	instID := env.startInstance("gw_par_chain", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwWaitActive(instID, "task_x")
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")), "the sibling branch is still pending")

	env.gwApprove(instID, "task_b")
	env.gwAssertStaysActive(instID)
	env.gwApprove(instID, "task_x")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支内顺序审批：每一位通过后应立即生成下一张票，兄弟分支未审时实例保持 active。
// ---------------------------------------------------------------------------

func deploySequentialInBranch(env *e2eTestEnv) {
	env.deployParallelGateway("gw_par_sequential", []gatewayNode{
		gwUserTask("task_a", "sequential", "user_1", "user_2"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})
}

func TestE2E_ParallelGateway_SequentialApprovalInBranch_AdvancesAllApprovers(t *testing.T) {
	env := newE2EEnv(t)
	deploySequentialInBranch(env)

	instID := env.startInstance("gw_par_sequential", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")    // user_1
	env.gwWaitActive(instID, "task_a") // user_2 的票应随即生成
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "task_b")
	env.gwAssertStaysActive(instID)
	env.gwApprove(instID, "task_a") // user_2
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "task_a"), 2, "both sequential approvers must have approved")
}

// 兄弟分支先审完时，顺序审批剩下的审批人不能被跳过。
func TestE2E_ParallelGateway_SequentialApprovalInBranch_SiblingApprovedFirst(t *testing.T) {
	env := newE2EEnv(t)
	deploySequentialInBranch(env)

	instID := env.startInstance("gw_par_sequential", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_b")
	env.gwApprove(instID, "task_a") // user_1
	env.gwWaitActive(instID, "task_a")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"the second sequential approver must not be skipped")

	env.gwApprove(instID, "task_a") // user_2
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "task_a"), 2)
}

// ---------------------------------------------------------------------------
// 分支内驳回：驳回策略必须立即执行，不能等兄弟分支审批之后。
// ---------------------------------------------------------------------------

// fork → [task_a, task_b] → join → end
func TestE2E_ParallelGateway_RejectInBranch_TerminatesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_reject", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_reject", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwReject(instID, "task_a")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.gwActiveRows(instID, ""),
		"the sibling branch's in-flight task must be voided once the instance is rejected: %s", gwDescribe(env.gwTaskStates(instID)))
}

func TestE2E_ParallelGateway_SequentialRejectInBranch_TerminatesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	deploySequentialInBranch(env)

	instID := env.startInstance("gw_par_sequential", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwReject(instID, "task_a") // 第一位顺序审批人拒绝
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusTerminated))
	assert.Len(t, env.gwRows(instID, "task_a"), 1, "no further sequential ticket after a rejection")
	assert.Empty(t, env.gwActiveRows(instID, ""))
}

func TestE2E_ParallelGateway_CountersignRejectInBranch_TerminatesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_countersign_reject", []gatewayNode{
		gwUserTask("task_c", "all", "user_1", "user_2", "user_3"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_c", "task_b"}, []string{"task_c", "task_b"})

	instID := env.startInstance("gw_par_countersign_reject", "starter")
	env.gwWaitActive(instID, "task_c") // 会签子任务（父聚合行没有受理人）
	env.gwWaitActive(instID, "task_b")

	// 会签一票否决
	env.gwReject(instID, "task_c")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.gwActiveRows(instID, ""))
}

// 审批人收回自己在分支里的那一票：分支回到未了结，兄弟分支随后审批不能带它合流；
// 重新审批后才合流。
func TestE2E_ParallelGateway_RecallInBranch_BranchReopens(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_recall", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_recall", "starter")
	taskA := env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")
	env.gwWaitDriveIdle(instID)

	env.approveAs(taskA, "user_a", "ok")
	require.NoError(t, env.engine.GetTaskService().Recall(env.userCtxAs("user_a"),
		service.Actor{UserID: "user_a", TenantID: e2eTenantID}, instID, "reconsider"), "recall the approval")
	env.gwWaitActive(instID, "task_a")

	env.gwApprove(instID, "task_b")
	env.gwAssertStaysActive(instID)
	assert.Len(t, env.gwActiveRows(instID, "task_a"), 1, "the recalled branch is pending again and must not be merged")

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "task_a"), 2, "the recalled ticket and the re-approval are both archived")
}

// ---------------------------------------------------------------------------
// 分支内条件路由：命中分支的审批 + 兄弟分支审批都完成后实例应完结；未命中的分支
// 没有任务行，不算未完成。
// ---------------------------------------------------------------------------

func deploySwitchInBranch(env *e2eTestEnv) {
	switchNode := gatewayNode{"id": "sw", "type": "switch", "name": "条件路由", "configuration": gatewayNode{
		"cases": []map[string]interface{}{gwCase("msg.days > 3", "a1")},
	}}
	env.deployGatewayProcess("gw_par_switch_in_branch", "fork",
		[]gatewayNode{gwFork, switchNode, gwUserTask("a1", "single", "user_a1"), gwUserTask("a2", "single", "user_a2"),
			gwUserTask("task_b", "single", "user_b"), gwJoin("join", 2)},
		gwEdge("fork", "sw", "Success"), gwEdge("fork", "task_b", "Success"),
		gwEdge("sw", "a1", "a1"), gwEdge("sw", "a2", "Default"),
		gwEdge("a1", "join", "Success"), gwEdge("a2", "join", "Success"), gwEdge("task_b", "join", "Success"), gwEdge("join", "end", "Success"))
}

func TestE2E_ParallelGateway_ConditionBranchInsideParallel_CaseBranchTaken(t *testing.T) {
	env := newE2EEnv(t)
	deploySwitchInBranch(env)

	instID := env.startInstanceWithVars("gw_par_switch_in_branch", "starter", map[string]interface{}{"days": 5})
	env.gwWaitActive(instID, "a1")
	env.gwWaitActive(instID, "task_b")
	assert.Empty(t, env.gwTaskStates(instID)["a2"], "the untaken conditional branch must not create a task")

	env.gwApprove(instID, "a1")
	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "a1"), 1)
	assert.Empty(t, env.gwRows(instID, "a2"), "the untaken branch must not be executed by the resume")
}

func TestE2E_ParallelGateway_ConditionBranchInsideParallel_DefaultBranchTaken(t *testing.T) {
	env := newE2EEnv(t)
	deploySwitchInBranch(env)

	instID := env.startInstanceWithVars("gw_par_switch_in_branch", "starter", map[string]interface{}{"days": 1})
	env.gwWaitActive(instID, "a2")
	env.gwWaitActive(instID, "task_b")
	assert.Empty(t, env.gwRows(instID, "a1"))

	env.gwApprove(instID, "task_b")
	env.gwApprove(instID, "a2")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "a2"), 1)
	assert.Empty(t, env.gwRows(instID, "a1"))
}

// fork → [sw → {命中: cc, 默认: 直连 join}, task_b] → join → end：条件分支里只有同步节点。
func TestE2E_ParallelGateway_ConditionBranchInsideParallel_SyncOnlyRoute(t *testing.T) {
	env := newE2EEnv(t)
	switchNode := gatewayNode{"id": "sw", "type": "switch", "name": "条件路由", "configuration": gatewayNode{
		"cases": []map[string]interface{}{gwCase("msg.days > 3", "cc")},
	}}
	env.deployGatewayProcess("gw_par_switch_sync", "fork",
		[]gatewayNode{gwFork, switchNode, gwCcTask("cc", "user_x"), gwUserTask("task_b", "single", "user_b"), gwJoin("join", 2)},
		gwEdge("fork", "sw", "Success"), gwEdge("fork", "task_b", "Success"),
		gwEdge("sw", "cc", "cc"), gwEdge("sw", "join", "Default"),
		gwEdge("cc", "join", "Success"), gwEdge("task_b", "join", "Success"), gwEdge("join", "end", "Success"))

	instID := env.startInstanceWithVars("gw_par_switch_sync", "starter", map[string]interface{}{"days": 5})
	env.gwWaitActive(instID, "task_b")
	env.gwWaitRowStatus(instID, "cc", string(enums.TaskStatusCompleted))

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "cc"), 1, "the conditional sync branch must not be re-run on resume")
}

// ---------------------------------------------------------------------------
// 分支内子流程：审批分支通过时子流程还在跑，父实例要等子流程结束；子流程被驳回时
// 失败立即传给父实例。嵌套并行的官方替代写法（并行分支里放子流程）必须可用。
// ---------------------------------------------------------------------------

func TestE2E_ParallelGateway_SubProcessBranch_ParentWaitsForChild(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("gw_par_sub_child", "子流程", "single", []string{"child_appr"}, nil)
	env.deployParallelGateway("gw_par_sub", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwSubProcess("sub", "gw_par_sub_child"),
	}, []string{"task_a", "sub"}, []string{"task_a", "sub"})

	instID := env.startInstance("gw_par_sub", "starter")
	env.gwWaitActive(instID, "task_a")
	childTask, childAssignee := env.gwChildActiveTask(instID)

	// 审批分支通过时子流程还在跑
	env.gwApprove(instID, "task_a")
	env.gwWaitDriveIdle(instID)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"parent must stay active while the sub-process is still running")
	var runningChildren int64
	require.NoError(t, env.db.Raw("SELECT COUNT(*) FROM wf_instance WHERE parent_id = ?", instID).Scan(&runningChildren).Error)
	assert.Equal(t, int64(1), runningChildren, "exactly one child instance should be running")

	env.approveAs(childTask, childAssignee, "child ok")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID),
		"the parent must complete once the sub-process finishes")
}

// 子流程被驳回时，哪怕兄弟分支还在途，父实例也要立即终止。
func TestE2E_ParallelGateway_SubProcessChildRejected_ParentTerminatesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("gw_par_sub_rej_child", "子流程", "single", []string{"child_appr"}, nil)
	env.deployParallelGateway("gw_par_sub_rej", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwSubProcess("sub", "gw_par_sub_rej_child"),
	}, []string{"task_a", "sub"}, []string{"task_a", "sub"})

	instID := env.startInstance("gw_par_sub_rej", "starter")
	env.gwWaitActive(instID, "task_a")
	childTask, childAssignee := env.gwChildActiveTask(instID)

	env.rejectAs(childTask, childAssignee, "child rejected")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.gwActiveRows(instID, ""), "the sibling approval must be voided: %s", gwDescribe(env.gwTaskStates(instID)))
}

// 父流程 fork → [task_b, sub → task_x] → join：子流程结束后分支自己推进到 task_x
// （不等兄弟分支）；task_x 审批后全部分支了结才合流。
func TestE2E_ParallelGateway_SubProcessThenApprovalInBranch_Completes(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("gw_par_sub_then_child", "子流程", "single", []string{"child_appr"}, nil)
	env.deployParallelGateway("gw_par_sub_then", []gatewayNode{
		gwUserTask("task_b", "single", "user_b"), gwSubProcess("sub", "gw_par_sub_then_child"),
		gwUserTask("task_x", "single", "user_x"),
	}, []string{"task_b", "sub"}, []string{"task_b", "task_x"}, gwEdge("sub", "task_x", "Success"))

	instID := env.startInstance("gw_par_sub_then", "starter")
	env.gwWaitActive(instID, "task_b")
	childTask, childAssignee := env.gwChildActiveTask(instID)
	env.approveAs(childTask, childAssignee, "ok")
	env.gwWaitActive(instID, "task_x")
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "task_b")
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "task_x")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "task_x"), 1, "the approval after the sub-process must not run twice")
}

// ---------------------------------------------------------------------------
// 嵌套分支网关：设计器禁止创建；外部导入的 DSL 在部署期拦下。并行里套并行应改用子流程。
// ---------------------------------------------------------------------------

func TestE2E_ParallelGateway_NestedParallel_DeployRejected(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{gwFork, gwUserTask("task_a", "single", "user_a"),
		gatewayNode{"id": "fork2", "type": "fork", "name": "并行分支2"},
		gwUserTask("task_c", "single", "user_c"), gwUserTask("task_d", "single", "user_d"), gwJoin("join2", 1), gwJoin("join", 1)}
	def := gatewayDef("gw_par_nested", "fork", inner,
		gwEdge("fork", "task_a", "Success"), gwEdge("fork", "fork2", "Success"), gwEdge("task_a", "join", "Success"),
		gwEdge("fork2", "task_c", "Success"), gwEdge("fork2", "task_d", "Success"),
		gwEdge("task_c", "join2", "Success"), gwEdge("task_d", "join2", "Success"), gwEdge("join2", "join", "Success"), gwEdge("join", "end", "Success"))

	err := env.deployRawExpectError("gw_par_nested", "gw_par_nested", def)
	require.Error(t, err, "a parallel gateway inside a parallel branch must be rejected at deploy time")
	assert.Contains(t, err.Error(), "fork2", "the error must locate the nested gateway: %v", err)
	assert.Contains(t, err.Error(), "subProcess", "the error must point at the supported alternative: %v", err)
}

// 父流程 fork → [task_a, sub] → join，子流程自己是 fork → [task_c, task_d] → join。
func TestE2E_ParallelGateway_NestingViaSubProcess_Completes(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_nested_child", []gatewayNode{
		gwUserTask("task_c", "single", "user_c"), gwUserTask("task_d", "single", "user_d"),
	}, []string{"task_c", "task_d"}, []string{"task_c", "task_d"})
	env.deployParallelGateway("gw_par_nested_parent", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwSubProcess("sub", "gw_par_nested_child"),
	}, []string{"task_a", "sub"}, []string{"task_a", "sub"})

	instID := env.startInstance("gw_par_nested_parent", "starter")
	env.gwWaitActive(instID, "task_a")
	// 子实例由分叉驱动的subProcess节点创建：等行出现再取 ID，避免时序竞态扫到空 ID
	var childInst struct{ ID string }
	require.Eventually(t, func() bool {
		childInst.ID = ""
		if err := env.db.Raw("SELECT id FROM wf_instance WHERE parent_id = ? LIMIT 1", instID).Scan(&childInst).Error; err != nil {
			return false
		}
		return childInst.ID != ""
	}, 10*time.Second, 50*time.Millisecond, "sub-process child instance should be created")

	// 子流程里的并行分支：两条都审批后子实例完结
	env.gwWaitActive(childInst.ID, "task_c")
	env.gwWaitActive(childInst.ID, "task_d")
	env.gwApprove(childInst.ID, "task_c")
	env.gwApprove(childInst.ID, "task_d")
	env.waitForInstanceStatus(childInst.ID, string(enums.InstanceStatusCompleted))
	env.gwWaitDriveIdle(instID)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"the parent must wait for its own approval branch")

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "parent must complete once the sub-process finishes")
}

// ---------------------------------------------------------------------------
// 恢复驱动与审批交错：恢复请求按"两条分支都在途"的任务快照构造，接口返回后节点才被
// 异步重入。若某分支的审批恰在此窗口提交，重入的节点看到任务已通过直接放行到 join；
// 另一分支重入后挂起，挂起的分支不能被当作未执行放行。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_RestoreRacingWithApproval_DoesNotSkipSiblingBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_restore_race", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_restore_race", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")
	env.gwWaitDriveIdle(instID)

	// 恢复请求按两条分支都在途的任务快照构造，审批落在快照与派发之间
	restore := env.gwBranchRestore(instID, "task_a", "task_b")
	// 审批先于恢复驱动重入节点提交：ExecuteNext 判定兄弟分支未完成，按设计 skip。
	env.gwApprove(instID, "task_a")
	// 派发后节点才被异步重入
	restore()

	env.gwAssertStaysActive(instID)
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")), "the pending sibling branch must not be skipped")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// join 之后的节点只执行一次：合流只能放行一次
//
// 引擎自己的 join 放行与合流恢复是两条路。各分支的消息都在同一轮驱动里（只有延时
// 和同步节点）时由 join 自己放行，不该再恢复；有审批/子流程分支时 join 等不到它们
// 的消息，靠恢复放行。多个触发源落在同一份"全部分支了结"的状态上时只派发一次。
// 用例都在 join 后面挂一个只计次数的节点，直接数放行次数。
// ---------------------------------------------------------------------------

// 只有延时分支：各分支到期后消息都送到启动那一轮驱动里的 join，由它自己放行。
func TestE2E_ParallelGateway_DelayOnlyBranches_JoinReleasesOnce(t *testing.T) {
	for _, tc := range []struct {
		name     string
		aMs, bMs int
	}{{"fire together", 400, 400}, {"fire apart", 300, 900}} {
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			env.deployWithPostJoinCount("gw_par_delay_only", []gatewayNode{gwDelay("d_a", tc.aMs), gwDelay("d_b", tc.bMs)},
				[]string{"d_a", "d_b"}, []string{"d_a", "d_b"})

			instID := env.startInstance("gw_par_delay_only", "starter")
			assert.Equal(t, int64(1), env.gwJoinReleases(instID), "the engine's own join must release exactly once")
		})
	}
}

// 审批 + 延时：启动那一轮驱动里的 join 等不到审批分支的消息，靠合流恢复放行，
// 无论谁先完成都只放行一次。
func TestE2E_ParallelGateway_ApprovalAndDelay_JoinReleasesOnce(t *testing.T) {
	deploy := func(env *e2eTestEnv) {
		env.deployWithPostJoinCount("gw_par_approval_delay", []gatewayNode{
			gwUserTask("task_a", "single", "user_a"), gwDelay("d_b", 600),
		}, []string{"task_a", "d_b"}, []string{"task_a", "d_b"})
	}

	t.Run("approval first, delay fires last", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		instID := env.startInstance("gw_par_approval_delay", "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwJoinReleases(instID), "the delay firing must release the join exactly once")
	})

	t.Run("delay fires first, approval last", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		instID := env.startInstance("gw_par_approval_delay", "starter")
		env.gwWaitRowStatus(instID, "d_b", string(enums.TaskStatusCompleted))
		assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
			"a finished delay branch must not release the join while the approval is pending")
		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwJoinReleases(instID), "the approval must release the join exactly once")
	})
}

// fork → [cc(抄送), d(延时 3s)] → join → end
//
// 延时比 join 的超时长：抄送分支先送达，join 等到超时后结束，延时到期时消息被丢弃。
// 各分支都了结后要有人把 join 重新执行一次，实例才能完结。
func TestE2E_ParallelGateway_DelayOutlivesJoinTimeout_JoinReleasesOnce(t *testing.T) {
	env := newE2EEnv(t)
	env.deployWithPostJoinCount("gw_par_delay_outlive", []gatewayNode{gwCcTask("cc", "user_x"), gwDelay("d", 3000)},
		[]string{"cc", "d"}, []string{"cc", "d"})

	instID := env.startInstance("gw_par_delay_outlive", "starter")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
	assert.Equal(t, int64(1), e2eCount.Load(), "the join must release exactly once")
}

// instanceLog 某个实例的一条日志
type instanceLog struct {
	level   logrus.Level
	message string
	instID  string
}

// instanceLogCapture 收集带 instanceId 字段的日志，供断言 join 超时没有留下错误痕迹
type instanceLogCapture struct {
	mu      sync.Mutex
	entries []instanceLog
}

func (c *instanceLogCapture) Levels() []logrus.Level { return logrus.AllLevels }

func (c *instanceLogCapture) Fire(entry *logrus.Entry) error {
	if instID, ok := entry.Data["instanceId"].(string); ok {
		c.mu.Lock()
		c.entries = append(c.entries, instanceLog{level: entry.Level, message: entry.Message, instID: instID})
		c.mu.Unlock()
	}
	return nil
}

// joinTimeouts 某个实例记为 Debug 的 join 超时日志条数
func (c *instanceLogCapture) joinTimeouts(instID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.entries {
		if e.instID == instID && e.level == logrus.DebugLevel && strings.Contains(e.message, "join wait timeout") {
			n++
		}
	}
	return n
}

// failures 某个实例 Warn 及更严重的日志消息
func (c *instanceLogCapture) failures(instID string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, e := range c.entries {
		if e.instID == instID && e.level <= logrus.WarnLevel {
			out = append(out, e.message)
		}
	}
	return out
}

// captureInstanceLogs 挂上日志收集并把级别调到 Debug：join 超时按预期行为只记
// Debug，要能断言到
func captureInstanceLogs(t *testing.T) *instanceLogCapture {
	t.Helper()
	c := &instanceLogCapture{}
	logger := logrus.StandardLogger()
	prevHooks, prevLevel := logger.ReplaceHooks(logrus.LevelHooks{}), logger.GetLevel()
	logger.AddHook(c)
	logger.SetLevel(logrus.DebugLevel)
	t.Cleanup(func() {
		logger.ReplaceHooks(prevHooks)
		logger.SetLevel(prevLevel)
	})
	return c
}

// join 等挂起分支等到超时不是失败：启动那一轮驱动以 Failure 结束，但实例不受影响、
// 审批任务照常待办，日志只有一条 Debug。线上 join 超时是引擎默认的 30s，审批几乎
// 都晚于它；实例完结之前、之后超时各验一遍。
func TestE2E_ParallelGateway_JoinTimeoutWhileBranchSuspended_NotAFailure(t *testing.T) {
	deploy := func(env *e2eTestEnv) {
		env.deployWithPostJoinCount("gw_par_join_timeout", []gatewayNode{
			gwUserTask("task_a", "single", "user_a"), gwDelay("d_b", 300),
		}, []string{"task_a", "d_b"}, []string{"task_a", "d_b"})
	}
	assertNoFailureLogged := func(logs *instanceLogCapture, instID string) {
		assert.Equal(t, 1, logs.joinTimeouts(instID), "the join timeout should be logged at Debug, exactly once")
		assert.Empty(t, logs.failures(instID), "the join timeout must not be logged as a failure")
	}

	t.Run("approval after the join timed out", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		logs := captureInstanceLogs(t)
		instID := env.startInstance("gw_par_join_timeout", "starter")
		env.gwWaitActive(instID, "task_a")
		// 启动那一轮驱动：延时分支送达 join，join 等审批分支等到超时才落定
		counter := env.gwDriveCounter(instID)
		env.gwWaitCounterIdleWithin(counter, 10*time.Second)
		assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
			"the join timing out must neither fail nor complete the instance")
		assert.Len(t, env.gwActiveRows(instID, "task_a"), 1, "the pending approval must stay open")
		assert.Zero(t, e2eCount.Load(), "the join must not release without the approval branch")
		assertNoFailureLogged(logs, instID)

		env.gwApprove(instID, "task_a")
		assert.Equal(t, int64(1), env.gwJoinReleases(instID), "the approval must release the join exactly once")
		assert.Empty(t, logs.failures(instID), "resuming after the join timeout must not log a failure")
	})

	t.Run("join times out after the instance completed", func(t *testing.T) {
		env := newE2EEnv(t)
		deploy(env)
		logs := captureInstanceLogs(t)
		instID := env.startInstance("gw_par_join_timeout", "starter")
		env.gwWaitActive(instID, "task_a")
		env.gwApprove(instID, "task_a")
		// gwJoinReleases 等在途驱动归零才读数：启动那一轮的 join 还在等，它的超时落在
		// 实例完结之后
		assert.Equal(t, int64(1), env.gwJoinReleases(instID), "the approval must release the join exactly once")
		assert.Equal(t, string(enums.InstanceStatusCompleted), env.instanceStatus(instID),
			"the late join timeout must not change the completed instance")
		assertNoFailureLogged(logs, instID)
	})
}

// e2eTimeoutNode 以 context.DeadlineExceeded 失败的测试节点：驱动失败日志只把 join 的
// 超时当常态，其它节点的超时仍按失败告警
type e2eTimeoutNode struct{}

var e2eTimeoutRegisterOnce sync.Once

func (n *e2eTimeoutNode) Type() string                                     { return "e2eTimeout" }
func (n *e2eTimeoutNode) New() types.Node                                  { return &e2eTimeoutNode{} }
func (n *e2eTimeoutNode) Init(_ types.Config, _ types.Configuration) error { return nil }
func (n *e2eTimeoutNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	ctx.TellFailure(msg, context.DeadlineExceeded)
}
func (n *e2eTimeoutNode) Destroy() {}

// join 之外的节点以超时结束是真失败：驱动失败日志照常告警，实例按失败终止
func TestE2E_NonJoinTimeout_LoggedAsFailure(t *testing.T) {
	env := newE2EEnv(t)
	e2eTimeoutRegisterOnce.Do(func() {
		require.NoError(t, rulego.Registry.Register(&e2eTimeoutNode{}), "register the timeout node")
	})
	logs := captureInstanceLogs(t)
	env.deployGatewayProcess("gw_node_timeout", "t", []gatewayNode{
		{"id": "t", "type": "e2eTimeout", "name": "超时"},
	}, gwEdge("t", "end", "Success"))

	instID := env.startInstance("gw_node_timeout", "starter")
	const warning = "chain drive ended with error; instance may not have advanced"
	require.Eventually(t, func() bool {
		return env.instanceStatus(instID) != string(enums.InstanceStatusActive) &&
			slices.Contains(logs.failures(instID), warning)
	}, 5*time.Second, 50*time.Millisecond, "a timed-out node should fail the instance and log a warning")
}

// 重启恢复（RestoreProcessInstance）遇上两条分支的延时都已超时：两个延时节点在同一轮
// 恢复驱动里各自续流到 join，join 只放行一次；原驱动里挂在计时器上的那次执行迟到时
// 不得再推进一遍，否则合流后的节点会执行两次。
func TestE2E_ParallelGateway_RestoreWithSettlingBranches_JoinReleasesOnce(t *testing.T) {
	env := newE2EEnv(t)
	// 延时取 5s：恢复把建行时间拨回两小时前，恢复驱动随即续流合流；原驱动的计时器
	// 要到 5 秒才到点，专测迟到的那一遍
	env.deployWithPostJoinCount("gw_par_restore_overdue", []gatewayNode{gwDelay("d_a", 5000), gwDelay("d_b", 5000)},
		[]string{"d_a", "d_b"}, []string{"d_a", "d_b"})

	instID := env.startInstance("gw_par_restore_overdue", "starter")
	env.gwWaitRowStatus(instID, "d_a", string(enums.TaskStatusPending))
	env.gwWaitRowStatus(instID, "d_b", string(enums.TaskStatusPending))
	// 初始驱动是异步的：计时中的延时节点一直占着在途计数，等不了驱动落定，留一段时间
	// 让它把计时挂上
	time.Sleep(300 * time.Millisecond)
	// 两个延时都按已超时恢复：建行时间拨回两小时前，恢复时的已等待时长超过延时
	require.NoError(t, env.db.Exec(
		"UPDATE wf_task SET created_at = ? WHERE process_instance_id = ? AND task_def_key IN ('d_a','d_b')",
		time.Now().Add(-2*time.Hour), instID).Error)

	require.NoError(t, env.engine.GetRuntimeService().RestoreProcessInstance(env.userCtx("admin"), adminActor(), instID),
		"restore the instance")

	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "instance should complete")
	// 原驱动的计时器 5 秒到点：等过这个时刻再读数，迟到的那一遍若推进了会被计数节点记下
	time.Sleep(6500 * time.Millisecond)
	assert.Equal(t, int64(1), e2eCount.Load(), "the late timers must not release the join a second time")
	assert.Equal(t, string(enums.InstanceStatusCompleted), env.instanceStatus(instID),
		"the late timers must not disturb the completed instance")
}

// 两条分支同时了结（审批并发提交 / 两个子流程同时结束）：两个触发源都看到"全部分支
// 已了结"，合流恢复只能派发一次。
func TestE2E_ParallelGateway_BranchesSettleTogether_JoinReleasesOnce(t *testing.T) {
	t.Run("concurrent approvals", func(t *testing.T) {
		for round := 0; round < 5; round++ {
			env := newE2EEnv(t)
			env.deployWithPostJoinCount(fmt.Sprintf("gw_par_concurrent_%d", round), []gatewayNode{
				gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
			}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

			instID := env.startInstance(fmt.Sprintf("gw_par_concurrent_%d", round), "starter")
			env.gwWaitActive(instID, "task_a")
			env.gwWaitActive(instID, "task_b")
			rows := append(env.gwActiveRows(instID, "task_a"), env.gwActiveRows(instID, "task_b")...)
			env.gwWaitDriveIdle(instID)
			env.gwApproveConcurrently(rows...)

			assert.Equal(t, int64(1), env.gwJoinReleases(instID), "round %d: the join must release exactly once", round)
		}
	})

	t.Run("two sub-processes finish together", func(t *testing.T) {
		for round := 0; round < 5; round++ {
			env := newE2EEnv(t)
			key := fmt.Sprintf("gw_par_two_sub_%d", round)
			env.deploySimpleProcess(key+"_c1", "子流程1", "single", []string{"c1_appr"}, nil)
			env.deploySimpleProcess(key+"_c2", "子流程2", "single", []string{"c2_appr"}, nil)
			env.deployWithPostJoinCount(key, []gatewayNode{
				gwSubProcess("sub1", key+"_c1"), gwSubProcess("sub2", key+"_c2"),
			}, []string{"sub1", "sub2"}, []string{"sub1", "sub2"})

			instID := env.startInstance(key, "starter")
			env.gwApproveConcurrently(env.gwChildActiveTasks(instID, 2)...)

			assert.Equal(t, int64(1), env.gwJoinReleases(instID), "round %d: the join must release exactly once", round)
		}
	})
}

// ---------------------------------------------------------------------------
// 包容分支内的同类拓扑
// ---------------------------------------------------------------------------

// inc → [s(顺序审批), task_b] → join：两条分支都命中，默认分支 task_d 不激活。
func deployInclusiveSequential(env *e2eTestEnv) {
	cases := []map[string]interface{}{gwCase("msg.amount > 10", "brS"), gwCase("msg.amount > 5", "brB")}
	inner := []gatewayNode{gwUserTask("task_s", "sequential", "user_1", "user_2"),
		gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d")}
	env.deployInclusiveGateway("gw_inc_sequential", cases, inner,
		gwEdge("inc", "task_s", "brS"), gwEdge("inc", "task_b", "brB"), gwEdge("inc", "task_d", "Default"),
		gwEdge("task_s", "join", "Success"), gwEdge("task_b", "join", "Success"), gwEdge("task_d", "join", "Success"),
		gwEdge("join", "end", "Success"))
}

func TestE2E_InclusiveGateway_SequentialApprovalInBranch_AdvancesAllApprovers(t *testing.T) {
	env := newE2EEnv(t)
	deployInclusiveSequential(env)

	instID := env.startInstanceWithVars("gw_inc_sequential", "starter", map[string]interface{}{"amount": 20})
	env.gwWaitActive(instID, "task_s")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_b")
	env.gwApprove(instID, "task_s") // user_1
	env.gwWaitActive(instID, "task_s")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"the second sequential approver must not be skipped")

	env.gwApprove(instID, "task_s") // user_2
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	assert.Len(t, env.gwRows(instID, "task_s"), 2)
}

func TestE2E_InclusiveGateway_RejectInBranch_TerminatesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	deployInclusiveSequential(env)

	instID := env.startInstanceWithVars("gw_inc_sequential", "starter", map[string]interface{}{"amount": 20})
	env.gwWaitActive(instID, "task_s")
	env.gwWaitActive(instID, "task_b")

	env.gwReject(instID, "task_b")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusTerminated))
	assert.Empty(t, env.gwActiveRows(instID, ""))
}

// ---------------------------------------------------------------------------
// 子流程挂起期间父链的本次驱动必须结束：否则它的上下文一直占着在途计数，引擎
// Reload/Stop 会一直等。
// ---------------------------------------------------------------------------
func TestE2E_SubProcess_ParentDriveSettlesWhileChildRunning(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("gw_sub_settle_child", "子流程", "single", []string{"child_appr"}, nil)
	env.deployGatewayProcess("gw_sub_settle_parent", "sub",
		[]gatewayNode{gwSubProcess("sub", "gw_sub_settle_child")}, gwEdge("sub", "end", "Success"))

	instID := env.startInstance("gw_sub_settle_parent", "starter")
	childTask, childAssignee := env.gwChildActiveTask(instID)
	// 实例完结后运行表行归档，按实例取不到引擎：计数器要先拿住
	counter := env.gwDriveCounter(instID)
	env.gwWaitCounterIdle(counter)

	env.approveAs(childTask, childAssignee, "ok")
	env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
	env.gwWaitCounterIdle(counter)
}
