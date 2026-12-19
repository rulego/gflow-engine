// Package e2e — 并行网关（fork → 分支 → join）的多角度真实 DSL 审批用例。
//
// 覆盖：审批顺序、分支数、汇合后还有审批、多轮网关、分支内串联/同步节点、
// 终止、转办、会签/或签、同一审批人、重启恢复、挂起激活、菱形汇合、重复审批。
// DSL 与断言辅助见 gateway_dsl_test.go；不支持的拓扑见 docs/parallel-limitations.md。
package e2e

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// ---------------------------------------------------------------------------
// 两分支全审批后完结，审批顺序无关；end 只跑一次，分支任务各归档一条。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_BothBranchesApproved_Completes(t *testing.T) {
	for _, order := range [][]string{{"task_a", "task_b"}, {"task_b", "task_a"}} {
		order := order
		t.Run(strings.Join(order, "_then_"), func(t *testing.T) {
			env := newE2EEnv(t)
			env.deployParallelGateway("gw_par_two", []gatewayNode{
				gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
			}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

			instID := env.startInstance("gw_par_two", "starter")
			env.gwWaitActive(instID, "task_a")
			env.gwWaitActive(instID, "task_b")

			env.gwApprove(instID, order[0])
			env.gwAssertStaysActive(instID)

			env.gwApprove(instID, order[1])
			assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")

			states := env.gwTaskStates(instID)
			assert.Equal(t, []string{"completed(approved)"}, states["task_a"], "task rows: %s", gwDescribe(states))
			assert.Equal(t, []string{"completed(approved)"}, states["task_b"], "task rows: %s", gwDescribe(states))
		})
	}
}

// ---------------------------------------------------------------------------
// 三分支：只审两条时实例保持 active，第三条审完才完结，任务不重复。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_ThreeBranches_PartialApprovalStaysActive(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_three", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_c", "single", "user_c"),
	}, []string{"task_a", "task_b", "task_c"}, []string{"task_a", "task_b", "task_c"})

	instID := env.startInstance("gw_par_three", "starter")
	for _, k := range []string{"task_a", "task_b", "task_c"} {
		env.gwWaitActive(instID, k)
	}

	env.gwApprove(instID, "task_b")
	env.gwApprove(instID, "task_c")
	env.gwAssertStaysActive(instID)
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "task_a", string(enums.TaskStatusActive)), "task_a must stay pending; tasks: %s", gwDescribe(states))

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states = env.gwTaskStates(instID)
	for _, k := range []string{"task_a", "task_b", "task_c"} {
		assert.Equal(t, []string{"completed(approved)"}, states[k], "%s should have exactly one approved task; tasks: %s", k, gwDescribe(states))
	}
}

// ---------------------------------------------------------------------------
// 汇合后还有一道审批：join 放行后生成后续任务，实例等它审完才完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_ApprovalAfterJoin_WaitsForAllBranches(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{
		gwFork, gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
		gwJoin("join", 2), gwUserTask("task_c", "single", "user_c"),
	}
	conns := append(gwFanOut("fork", "task_a", "task_b"), gwMergeInto("join", "task_a", "task_b")...)
	conns = append(conns, gwEdge("join", "task_c", "Success"), gwEdge("task_c", "end", "Success"))
	env.deployGatewayProcess("gw_par_tail", "fork", inner, conns...)

	instID := env.startInstance("gw_par_tail", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Equal(t, 0, len(env.gwTaskStates(instID)["task_c"]), "post-join task must not be created before both branches approve")

	env.gwApprove(instID, "task_b")
	env.gwWaitActive(instID, "task_c")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "instance must wait for the post-join approval")

	env.gwApprove(instID, "task_c")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	assert.Equal(t, []string{"completed(approved)"}, states["task_c"], "post-join approval must be approved, not voided; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 两轮并行网关串行：第一轮汇合后进入第二轮，第二轮全审完才完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_TwoSequentialRounds(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{
		gwFork,
		gwUserTask("a1", "single", "user_a1"), gwUserTask("b1", "single", "user_b1"), gwJoin("join1", 2),
		gatewayNode{"id": "fork2", "type": "fork", "name": "并行分支2"},
		gwUserTask("a2", "single", "user_a2"), gwUserTask("b2", "single", "user_b2"), gwJoin("join2", 2),
	}
	conns := []map[string]interface{}{
		gwEdge("fork", "a1", "Success"), gwEdge("fork", "b1", "Success"),
		gwEdge("a1", "join1", "Success"), gwEdge("b1", "join1", "Success"), gwEdge("join1", "fork2", "Success"),
		gwEdge("fork2", "a2", "Success"), gwEdge("fork2", "b2", "Success"),
		gwEdge("a2", "join2", "Success"), gwEdge("b2", "join2", "Success"), gwEdge("join2", "end", "Success"),
	}
	env.deployGatewayProcess("gw_par_two_rounds", "fork", inner, conns...)

	instID := env.startInstance("gw_par_two_rounds", "starter")
	env.gwWaitActive(instID, "a1")
	env.gwWaitActive(instID, "b1")

	env.gwApprove(instID, "a1")
	env.gwApprove(instID, "b1")
	env.gwWaitActive(instID, "a2")
	env.gwWaitActive(instID, "b2")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "second round must start after the first join")

	env.gwApprove(instID, "a2")
	env.gwAssertStaysActive(instID)
	env.gwApprove(instID, "b2")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	for _, k := range []string{"a1", "b1", "a2", "b2"} {
		assert.Equal(t, []string{"completed(approved)"}, states[k], "%s should be approved exactly once; tasks: %s", k, gwDescribe(states))
	}
}

// ---------------------------------------------------------------------------
// 分支内串联多道审批：分支未走完时实例保持 active。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_ChainedApprovalsInBranch(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{gwFork, gwUserTask("a1", "single", "user_a1"), gwUserTask("a2", "single", "user_a2"),
		gwUserTask("task_b", "single", "user_b"), gwJoin("join", 2)}
	conns := []map[string]interface{}{
		gwEdge("fork", "a1", "Success"), gwEdge("fork", "task_b", "Success"),
		gwEdge("a1", "a2", "Success"), gwEdge("a2", "join", "Success"), gwEdge("task_b", "join", "Success"), gwEdge("join", "end", "Success"),
	}
	env.deployGatewayProcess("gw_par_chained", "fork", inner, conns...)

	instID := env.startInstance("gw_par_chained", "starter")
	env.gwWaitActive(instID, "a1")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "a1")
	env.gwWaitActive(instID, "a2")
	env.gwApprove(instID, "task_b")
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "a2")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	for _, k := range []string{"a1", "a2", "task_b"} {
		assert.Equal(t, []string{"completed(approved)"}, states[k], "%s should be approved; tasks: %s", k, gwDescribe(states))
	}
}

// ---------------------------------------------------------------------------
// 分支内审批后接同步节点（抄送）：审批通过后同步节点执行，全部到位后汇合。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_ApprovalThenCcInBranch(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{gwFork, gwUserTask("task_a", "single", "user_a"), gwCcTask("cc_a", "user_x"),
		gwUserTask("task_b", "single", "user_b"), gwJoin("join", 2)}
	conns := []map[string]interface{}{
		gwEdge("fork", "task_a", "Success"), gwEdge("fork", "task_b", "Success"),
		gwEdge("task_a", "cc_a", "Success"), gwEdge("cc_a", "join", "Success"), gwEdge("task_b", "join", "Success"), gwEdge("join", "end", "Success"),
	}
	env.deployGatewayProcess("gw_par_cc_after", "fork", inner, conns...)

	instID := env.startInstance("gw_par_cc_after", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Equal(t, 0, len(env.gwTaskStates(instID)["cc_a"]), "sync node in the branch must not run before the approval")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "cc_a", string(enums.TaskStatusCompleted)), "cc node should run once after the approval; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 两条分支都在途时终止实例：分支任务全部终止，实例 terminated。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_TerminateCancelsAllBranchTasks(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_terminate", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_terminate", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	require.NoError(t, env.engine.GetRuntimeService().TerminateProcessInstance(
		env.userCtx("admin"), adminActor(), instID, "并行分支在途时终止"))
	assert.Equal(t, string(enums.InstanceStatusTerminated), env.instanceStatus(instID))
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "task_a", string(enums.TaskStatusTerminated)), "tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, gwCountByStatus(states, "task_b", string(enums.TaskStatusTerminated)), "tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 分支内转办：原任务归档为 forwarded，新受理人审批后分支正常汇合。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_TransferInsideBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_transfer", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_transfer", "starter")
	taskA := env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	require.NoError(t, env.engine.GetTaskService().Transfer(
		env.userCtx("user_a"), service.Actor{UserID: "user_a", TenantID: e2eTenantID}, taskA, "user_a2", "转办"))
	env.gwApprove(instID, "task_a") // 由新受理人 user_a2 审批
	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")

	states := env.gwTaskStates(instID)
	assert.Equal(t, []string{"completed(approved)"}, states["task_a"], "tasks: %s", gwDescribe(states))
	assert.Equal(t, []string{"completed(approved)"}, states["task_b"], "tasks: %s", gwDescribe(states))
	for _, r := range env.gwTasks(instID) {
		if r.DefKey == "task_a" {
			assert.Equal(t, "user_a2", r.Assignee, "the approved task must belong to the transferee")
		}
	}
}

// ---------------------------------------------------------------------------
// 分支内会签：两位都通过后该分支才算完成；兄弟分支未审时实例保持 active。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_CountersignInBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_all", []gatewayNode{
		gwUserTask("task_a", "all", "user_1", "user_2"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_all", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a") // 第一位
	env.gwAssertStaysActive(instID)
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_a")), "one countersign sub-task should remain active")

	env.gwApprove(instID, "task_a") // 第二位
	env.gwAssertStaysActive(instID)
	assert.Empty(t, env.gwActiveRows(instID, "task_a"), "countersign branch should be settled after both approve")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支内或签：一人通过即可，其余票作废，兄弟分支未审时实例保持 active。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_OrSignInBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_any", []gatewayNode{
		gwUserTask("task_a", "any", "user_1", "user_2"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_any", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Empty(t, env.gwActiveRows(instID, "task_a"), "or-sign branch should be settled once one member approves")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "task_a", "completed("), "one approved ticket; tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, gwCountByStatus(states, "task_a", string(enums.TaskStatusTerminated)), "the other ticket should be terminated; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 同一审批人审两条分支：两次审批互不干扰。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_SameApproverOnBothBranches(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_same_user", []gatewayNode{
		gwUserTask("task_a", "single", "user_x"), gwUserTask("task_b", "single", "user_x"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_same_user", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")), "the other branch task of the same approver must stay active")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 两条分支都在途时重启恢复（RestoreProcessInstance）：任务不重复，之后审批照常完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_RestoreWhileBranchesPending_ThenCompletes(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_restore", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_restore", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.restoreInstance(instID)
	env.gwWaitDriveIdle(instID)
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, len(states["task_a"]), "restore must not duplicate branch tasks; tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, len(states["task_b"]), "restore must not duplicate branch tasks; tasks: %s", gwDescribe(states))
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 审完一条分支后重启恢复：已审分支不回退、不重复，剩余分支审完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_RestoreAfterPartialApproval_ThenCompletes(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_restore_partial", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_restore_partial", "starter")
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.restoreInstance(instID)
	env.gwWaitDriveIdle(instID)

	states := env.gwTaskStates(instID)
	assert.Equal(t, []string{"completed(approved)"}, states["task_a"], "approved branch must survive restore; tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")), "pending branch must stay active after restore")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支在途时挂起实例：任务转为 suspended、审批被拒；激活后照常审批完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_SuspendBlocksApproval_UntilActivated(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_suspend", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_suspend", "starter")
	taskA := env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	require.NoError(t, env.engine.GetRuntimeService().SuspendProcessInstance(env.userCtx("admin"), adminActor(), instID))
	assert.Equal(t, string(enums.InstanceStatusSuspended), env.instanceStatus(instID))
	err := env.engine.GetTaskService().Approve(env.userCtxAs("user_a"),
		service.Actor{UserID: "user_a", TenantID: e2eTenantID}, taskA, "ok", nil)
	require.Error(t, err, "approving a task of a suspended instance must be rejected")

	require.NoError(t, env.engine.GetRuntimeService().ActivateProcessInstance(env.userCtx("admin"), adminActor(), instID))
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))
	assert.Equal(t, 2, len(env.gwActiveRows(instID, "")), "both branch tasks should be active again after activation")

	env.gwApprove(instID, "task_a")
	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 菱形汇合：单个 fork 下两个 join（a、b 先在内层 join0 汇合，再与 c 在外层汇合）。
// fork 排空、c 已送达时内层 join0 可能仍在等前驱：外层 join 必须把它当作等待中的
// 前驱继续等，不能当作"条件未执行分支"提前放行。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_DiamondMerges_WaitsForInnerJoin(t *testing.T) {
	env := newE2EEnv(t)
	inner := []gatewayNode{gwFork,
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_c", "single", "user_c"),
		gwJoin("join0", 2), gwJoin("join", 2)}
	conns := []map[string]interface{}{
		gwEdge("fork", "task_a", "Success"), gwEdge("fork", "task_b", "Success"), gwEdge("fork", "task_c", "Success"),
		gwEdge("task_a", "join0", "Success"), gwEdge("task_b", "join0", "Success"), gwEdge("join0", "join", "Success"),
		gwEdge("task_c", "join", "Success"), gwEdge("join", "end", "Success"),
	}
	env.deployGatewayProcess("gw_par_diamond", "fork", inner, conns...)

	instID := env.startInstance("gw_par_diamond", "starter")
	for _, k := range []string{"task_a", "task_b", "task_c"} {
		env.gwWaitActive(instID, k)
	}

	env.gwApprove(instID, "task_c")
	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	for _, k := range []string{"task_a", "task_b", "task_c"} {
		assert.Equal(t, []string{"completed(approved)"}, states[k], "%s should be approved; tasks: %s", k, gwDescribe(states))
	}
}

// ---------------------------------------------------------------------------
// 重复审批同一任务：第二次被拒，分支任务不重复，流程照常完结。
// ---------------------------------------------------------------------------
func TestE2E_ParallelGateway_DuplicateApprovalDoesNotDuplicateTasks(t *testing.T) {
	env := newE2EEnv(t)
	env.deployParallelGateway("gw_par_duplicate", []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"),
	}, []string{"task_a", "task_b"}, []string{"task_a", "task_b"})

	instID := env.startInstance("gw_par_duplicate", "starter")
	taskA := env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	err := env.engine.GetTaskService().Approve(env.userCtxAs("user_a"),
		service.Actor{UserID: "user_a", TenantID: e2eTenantID}, taskA, "again", nil)
	require.Error(t, err, "approving an already completed task must be rejected")
	assert.Equal(t, 1, len(env.gwTaskStates(instID)["task_a"]), "no duplicate task row for the re-approved branch")
	env.gwAssertStaysActive(instID)

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}
