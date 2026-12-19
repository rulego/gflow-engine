// Package e2e — 包容网关（inclusive → 分支 → join）的真实 DSL 审批用例。
//
// 包容网关按条件激活部分分支：case 命中的分支全部激活，全部未命中才走 Default。
// 未激活的分支不建任务，汇合靠"公共祖先排空"兜底放行——这组用例守住条件命中、
// 默认分支、多分支同时命中、分支内审批组合、重启恢复与终止。
// DSL 与断言辅助见 gateway_dsl_test.go。
package e2e

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/types/enums"
)

// inclusiveConns 包容网关的连接：各 case 分支的首节点按 then 关系接网关出口，Default
// 走 task_d，全部分支末节点汇入 join。空分支的首节点直接写 join。
func inclusiveConns(thenByHead map[string]string) []map[string]interface{} {
	conns := make([]map[string]interface{}, 0, 2*len(thenByHead)+3)
	for _, head := range slices.Sorted(maps.Keys(thenByHead)) {
		conns = append(conns, gwEdge("inc", head, thenByHead[head]))
		if head != "join" {
			conns = append(conns, gwEdge(head, "join", "Success"))
		}
	}
	return append(conns, gwEdge("inc", "task_d", "Default"),
		gwEdge("task_d", "join", "Success"), gwEdge("join", "end", "Success"))
}

// ---------------------------------------------------------------------------
// 只命中 case 分支 / 只走 Default 分支：未激活分支不建任务，审批后完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_SingleBranchActivated(t *testing.T) {
	cases := []struct {
		name      string
		amount    int
		activated string
		skipped   string
	}{
		{"case_branch_only", 500, "task_a", "task_d"},
		{"default_branch_only", 50, "task_d", "task_a"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			env.deployInclusiveGateway("gw_inc_single_"+tc.name, []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
				gwUserTask("task_a", "single", "user_a"), gwUserTask("task_d", "single", "user_d"),
			}, inclusiveConns(map[string]string{"task_a": "brA"})...)

			instID := env.startInstanceWithVars("gw_inc_single_"+tc.name, "starter", map[string]interface{}{"amount": tc.amount})
			env.gwWaitActive(instID, tc.activated)
			assert.Empty(t, env.gwTaskStates(instID)[tc.skipped], "the branch not activated by routing must not create a task")

			env.gwApprove(instID, tc.activated)
			assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
			states := env.gwTaskStates(instID)
			assert.Equal(t, []string{"completed(approved)"}, states[tc.activated], "tasks: %s", gwDescribe(states))
			assert.Empty(t, states[tc.skipped], "the skipped branch must stay task-less after completion; tasks: %s", gwDescribe(states))
		})
	}
}

// ---------------------------------------------------------------------------
// 两个 case 同时命中：两条分支都挂起，只审一条时保持 active，全部审完才完结。
// 审批顺序无关；Default 不被激活。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_TwoBranchesHit_PartialApprovalStaysActive(t *testing.T) {
	for _, order := range [][]string{{"task_a", "task_b"}, {"task_b", "task_a"}} {
		order := order
		t.Run(order[0]+"_first", func(t *testing.T) {
			env := newE2EEnv(t)
			env.deployInclusiveGateway("gw_inc_two_hit", []map[string]interface{}{
				gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 0", "brB"),
			}, []gatewayNode{
				gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
			}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

			instID := env.startInstanceWithVars("gw_inc_two_hit", "starter", map[string]interface{}{"amount": 500})
			env.gwWaitActive(instID, "task_a")
			env.gwWaitActive(instID, "task_b")
			assert.Empty(t, env.gwTaskStates(instID)["task_d"], "Default must not be taken when a case matches")

			env.gwApprove(instID, order[0])
			env.gwAssertStaysActive(instID)
			assert.Equal(t, 1, len(env.gwActiveRows(instID, order[1])), "the other activated branch must stay pending")

			env.gwApprove(instID, order[1])
			assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
			states := env.gwTaskStates(instID)
			for _, k := range []string{"task_a", "task_b"} {
				assert.Equal(t, []string{"completed(approved)"}, states[k], "%s should be approved; tasks: %s", k, gwDescribe(states))
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 三分支（两个 case + Default）只命中一个 case：仅该分支激活。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_ThreeBranches_OneCaseHit(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_three", []map[string]interface{}{
		gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 50", "brB"),
	}, []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

	instID := env.startInstanceWithVars("gw_inc_three", "starter", map[string]interface{}{"amount": 80})
	env.gwWaitActive(instID, "task_b")
	states := env.gwTaskStates(instID)
	assert.Empty(t, states["task_a"], "amount=80 must not activate the >100 branch; tasks: %s", gwDescribe(states))
	assert.Empty(t, states["task_d"], "Default must not be taken when a case matches; tasks: %s", gwDescribe(states))

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支在途时重启恢复：任务不重复，审批后完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_RestoreWhilePending_ThenCompletes(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_restore", []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA"})...)

	instID := env.startInstanceWithVars("gw_inc_restore", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")

	env.restoreInstance(instID)
	env.gwWaitDriveIdle(instID)
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, len(states["task_a"]), "restore must not duplicate the branch task; tasks: %s", gwDescribe(states))
	assert.Empty(t, states["task_d"], "restore must not activate the skipped branch; tasks: %s", gwDescribe(states))

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 审完一条分支后重启恢复：已审分支保留，剩余分支审完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_RestoreAfterPartialApproval_ThenCompletes(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_restore_partial", []map[string]interface{}{
		gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 0", "brB"),
	}, []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

	instID := env.startInstanceWithVars("gw_inc_restore_partial", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.restoreInstance(instID)
	env.gwWaitDriveIdle(instID)

	states := env.gwTaskStates(instID)
	assert.Equal(t, []string{"completed(approved)"}, states["task_a"], "approved branch must survive restore; tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, len(env.gwActiveRows(instID, "task_b")), "pending branch must stay active after restore")
	assert.Empty(t, states["task_d"], "restore must not activate the skipped Default branch; tasks: %s", gwDescribe(states))

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支在途时终止实例：已激活分支的任务全部终止。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_TerminateCancelsBranchTasks(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_terminate", []map[string]interface{}{
		gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 0", "brB"),
	}, []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

	instID := env.startInstanceWithVars("gw_inc_terminate", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	require.NoError(t, env.engine.GetRuntimeService().TerminateProcessInstance(
		env.userCtx("admin"), adminActor(), instID, "包容分支在途时终止"))
	assert.Equal(t, string(enums.InstanceStatusTerminated), env.instanceStatus(instID))
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "task_a", string(enums.TaskStatusTerminated)), "tasks: %s", gwDescribe(states))
	assert.Equal(t, 1, gwCountByStatus(states, "task_b", string(enums.TaskStatusTerminated)), "tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 分支内审批后接同步节点：审批通过后同步节点执行并汇合完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_ApprovalThenCcInBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_cc_after", []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
		gwUserTask("task_a", "single", "user_a"), gwCcTask("cc_a", "user_x"), gwUserTask("task_d", "single", "user_d"),
	}, gwEdge("inc", "task_a", "brA"), gwEdge("inc", "task_d", "Default"), gwEdge("task_a", "cc_a", "Success"),
		gwEdge("cc_a", "join", "Success"), gwEdge("task_d", "join", "Success"), gwEdge("join", "end", "Success"))

	instID := env.startInstanceWithVars("gw_inc_cc_after", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Empty(t, env.gwTaskStates(instID)["cc_a"], "sync node must not run before the approval")

	env.gwApprove(instID, "task_a")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	assert.Equal(t, 1, gwCountByStatus(states, "cc_a", string(enums.TaskStatusCompleted)), "cc node should run once; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 命中的是纯同步分支：没有需要等待的审批，实例直接完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_SyncBranchOnly_CompletesImmediately(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_sync_only", []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
		gwCcTask("cc_a", "user_x"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"cc_a": "brA"})...)

	instID := env.startInstanceWithVars("gw_inc_sync_only", "starter", map[string]interface{}{"amount": 500})
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "a sync-only activated branch has nothing to wait for")
	states := env.gwTaskStates(instID)
	assert.Empty(t, states["task_d"], "Default must not be activated; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// 汇合后还有一道审批：等它审完才完结。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_ApprovalAfterJoin(t *testing.T) {
	env := newE2EEnv(t)
	// join 之后还要接节点：显式摆 join 的位置，不能用会自动追加 join 的 deployInclusiveGateway。
	gateway := gatewayNode{"id": "inc", "type": "inclusive", "name": "包容分支",
		"configuration": gatewayNode{"cases": []map[string]interface{}{gwCase("msg.amount > 100", "brA")}}}
	env.deployGatewayProcess("gw_inc_tail", "inc", []gatewayNode{
		gateway, gwUserTask("task_a", "single", "user_a"), gwUserTask("task_d", "single", "user_d"),
		gwJoin("join", 2), gwUserTask("task_c", "single", "user_c"),
	}, gwEdge("inc", "task_a", "brA"), gwEdge("inc", "task_d", "Default"),
		gwEdge("task_a", "join", "Success"), gwEdge("task_d", "join", "Success"),
		gwEdge("join", "task_c", "Success"), gwEdge("task_c", "end", "Success"))

	instID := env.startInstanceWithVars("gw_inc_tail", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")

	env.gwApprove(instID, "task_a")
	env.gwWaitActive(instID, "task_c")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "instance must wait for the post-join approval")

	env.gwApprove(instID, "task_c")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	states := env.gwTaskStates(instID)
	assert.Equal(t, []string{"completed(approved)"}, states["task_c"], "post-join approval must be approved, not voided; tasks: %s", gwDescribe(states))
}

// ---------------------------------------------------------------------------
// case 分支为空（设计器允许并行/包容容器留空分支，容器直连 join）：
// 命中空分支时无事可等、直接完结；走 Default 时等默认分支审批。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_EmptyCaseBranch(t *testing.T) {
	t.Run("empty_case_hit_completes", func(t *testing.T) {
		env := newE2EEnv(t)
		// deployInclusiveGateway 会自动追加 join，空分支首节点直接写成 join 即可。
		env.deployInclusiveGateway("gw_inc_empty_hit", []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
			gwUserTask("task_d", "single", "user_d"),
		}, inclusiveConns(map[string]string{"join": "brA"})...)

		instID := env.startInstanceWithVars("gw_inc_empty_hit", "starter", map[string]interface{}{"amount": 500})
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "an empty activated branch has nothing to wait for")
		assert.Empty(t, env.gwTaskStates(instID)["task_d"], "Default must not be activated; tasks: %s", gwDescribe(env.gwTaskStates(instID)))
	})
	t.Run("default_taken_waits_for_approval", func(t *testing.T) {
		env := newE2EEnv(t)
		env.deployInclusiveGateway("gw_inc_empty_default", []map[string]interface{}{gwCase("msg.amount > 100", "brA")}, []gatewayNode{
			gwUserTask("task_d", "single", "user_d"),
		}, inclusiveConns(map[string]string{"join": "brA"})...)

		instID := env.startInstanceWithVars("gw_inc_empty_default", "starter", map[string]interface{}{"amount": 50})
		env.gwWaitActive(instID, "task_d")
		env.gwApprove(instID, "task_d")
		assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
	})
}

// ---------------------------------------------------------------------------
// 分支内或签：一人通过即可，另一分支未审时实例保持 active。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_OrSignInBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_any", []map[string]interface{}{
		gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 0", "brB"),
	}, []gatewayNode{
		gwUserTask("task_a", "any", "user_1", "user_2"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

	instID := env.startInstanceWithVars("gw_inc_any", "starter", map[string]interface{}{"amount": 500})
	env.gwWaitActive(instID, "task_a")
	env.gwWaitActive(instID, "task_b")

	env.gwApprove(instID, "task_a")
	env.gwAssertStaysActive(instID)
	assert.Empty(t, env.gwActiveRows(instID, "task_a"), "or-sign branch should be settled once one member approves")

	env.gwApprove(instID, "task_b")
	assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
}

// ---------------------------------------------------------------------------
// 分支内会签：两位都通过后该分支才算完成；兄弟分支未审时实例保持 active。
// ---------------------------------------------------------------------------
func TestE2E_InclusiveGateway_CountersignInBranch(t *testing.T) {
	env := newE2EEnv(t)
	env.deployInclusiveGateway("gw_inc_all", []map[string]interface{}{
		gwCase("msg.amount > 100", "brA"), gwCase("msg.amount > 0", "brB"),
	}, []gatewayNode{
		gwUserTask("task_a", "all", "user_1", "user_2"), gwUserTask("task_b", "single", "user_b"), gwUserTask("task_d", "single", "user_d"),
	}, inclusiveConns(map[string]string{"task_a": "brA", "task_b": "brB"})...)

	instID := env.startInstanceWithVars("gw_inc_all", "starter", map[string]interface{}{"amount": 500})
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
