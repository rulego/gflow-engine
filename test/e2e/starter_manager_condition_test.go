package e2e

// 条件分支组合 e2e：发起人直属上级（msg._starter.managerId）路由、与部门/表单字段
// 的 AND/OR 组合、嵌套条件分支、审批人改表单变量后的分支路由。
// 仅当流程定义引用 msg._starter 时才走路由快照提供者，本文件提供测试专用 provider。

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
)

// e2eStarterSnapshots 按发起人用户 ID 保存用例预置的 _starter 组织快照。
var e2eStarterSnapshots sync.Map

// e2eStarterRoutingProvider 测试用路由快照提供者：命中预置快照原样返回，
// 未预置返回空部门/空直属上级（normalizeStarterContext 要求四个键齐全）。
type e2eStarterRoutingProvider struct{}

func (e2eStarterRoutingProvider) BuildStarterContext(_ context.Context, _ string, userID string) (map[string]interface{}, error) {
	if raw, ok := e2eStarterSnapshots.Load(userID); ok {
		return raw.(map[string]interface{}), nil
	}
	return map[string]interface{}{
		"deptPathIds": []string{}, "deptPathNames": []string{}, "managerId": "", "managerName": "",
	}, nil
}

func setE2EStarterSnapshot(t *testing.T, userID string, snapshot map[string]interface{}) {
	t.Helper()
	e2eStarterSnapshots.Store(userID, snapshot)
	t.Cleanup(func() { e2eStarterSnapshots.Delete(userID) })
}

// smcDeploySwitch 部署 start → switch(cases) → 各分支 → end 流程。
// cases[].then 指向分支头节点 id；defaultKey 为空时不建 Default 边。
func smcDeploySwitch(env *e2eTestEnv, key string, cases []map[string]interface{}, branches []gatewayNode, defaultKey string) {
	env.t.Helper()
	nodes := []gatewayNode{{
		"id": "sw", "type": "switch", "name": "条件路由",
		"configuration": gatewayNode{"cases": cases},
	}}
	nodes = append(nodes, branches...)
	conns := make([]map[string]interface{}, 0, len(cases)+len(branches)+1)
	for _, c := range cases {
		thenKey, _ := c["then"].(string)
		conns = append(conns, gwEdge("sw", thenKey, thenKey))
	}
	if defaultKey != "" {
		conns = append(conns, gwEdge("sw", defaultKey, "Default"))
	}
	for _, b := range branches {
		id, _ := b["id"].(string)
		conns = append(conns, gwEdge(id, "end", "Success"))
	}
	env.deployGatewayProcess(key, "sw", nodes, conns...)
}

func TestE2E_StarterManagerCondition_RoutesByDirectManager(t *testing.T) {
	env := newE2EEnv(t)
	const key = "smc_route_manager"
	smcDeploySwitch(env, key,
		[]map[string]interface{}{gwCase("msg._starter.managerId == 'u_a_mgr'", "br_a")},
		[]gatewayNode{gwUserTask("br_a", "single", "u_a_approver"), gwUserTask("br_b", "single", "u_b_approver")},
		"br_b",
	)

	// 命中：发起人直属上级 = u_a_mgr → 走 br_a
	setE2EStarterSnapshot(t, "smc_starter_match", map[string]interface{}{
		"deptPathIds": []string{"root", "dept"}, "deptPathNames": []string{"总部", "研发部"},
		"managerId": "u_a_mgr", "managerName": "甲经理",
	})
	inst1 := env.startInstance(key, "smc_starter_match")
	env.approveAs(dmActiveTaskOf(env, inst1, "u_a_approver"), "u_a_approver", "ok")
	assert.Empty(t, env.activeTasksFor(inst1, "u_b_approver"), "命中分支外的节点不应创建任务")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst1))

	// 不匹配：直属上级是别人 → Default br_b
	setE2EStarterSnapshot(t, "smc_starter_other", map[string]interface{}{
		"deptPathIds": []string{"root", "dept"}, "deptPathNames": []string{"总部", "研发部"},
		"managerId": "u_other_mgr", "managerName": "乙经理",
	})
	inst2 := env.startInstance(key, "smc_starter_other")
	env.approveAs(dmActiveTaskOf(env, inst2, "u_b_approver"), "u_b_approver", "ok")
	assert.Empty(t, env.activeTasksFor(inst2, "u_a_approver"), "未命中分支不应创建任务")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst2))

	// 旧宿主快照无 manager 字段（归一为空串）→ 条件不命中走 Default
	setE2EStarterSnapshot(t, "smc_starter_legacy", map[string]interface{}{
		"deptPathIds": []string{}, "deptPathNames": []string{},
	})
	inst3 := env.startInstance(key, "smc_starter_legacy")
	env.approveAs(dmActiveTaskOf(env, inst3, "u_b_approver"), "u_b_approver", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst3))
}

func TestE2E_StarterManagerCondition_CompoundGroupsAndNotEqual(t *testing.T) {
	env := newE2EEnv(t)
	const key = "smc_compound"
	cases := []map[string]interface{}{
		gwCase("msg._starter.managerId != 'u_mgr' && 'root' in msg._starter.deptPathIds", "br_a"),
		gwCase("msg._starter.managerId == 'u_mgr' && 'dept_a' in msg._starter.deptPathIds && msg.days > 3", "br_b"),
	}
	smcDeploySwitch(env, key, cases, []gatewayNode{
		gwUserTask("br_a", "single", "u_cmp_a"),
		gwUserTask("br_b", "single", "u_cmp_b"),
		gwUserTask("br_c", "single", "u_cmp_c"),
	}, "br_c")

	startAndAssertBranch := func(starter string, snapshot map[string]interface{}, days int, want string) {
		t.Helper()
		setE2EStarterSnapshot(t, starter, snapshot)
		inst := env.startInstanceWithVars(key, starter, map[string]interface{}{"days": days})
		wantUsers := map[string]string{"br_a": "u_cmp_a", "br_b": "u_cmp_b", "br_c": "u_cmp_c"}
		taskID := dmActiveTaskOf(env, inst, wantUsers[want])
		for branch, user := range wantUsers {
			if branch == want {
				continue
			}
			assert.Empty(t, env.activeTasksFor(inst, user), "条件 %s 命中时 %s 不应有任务", want, branch)
		}
		env.approveAs(taskID, wantUsers[want], "ok")
		require.Equal(t, int64(1), env.gwWaitCompleted(inst))
	}

	// case1：直属上级非 u_mgr 且在主部门根路径内
	startAndAssertBranch("smc_c1", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_a"}, "deptPathNames": []string{"总部", "甲部"},
		"managerId": "u_other", "managerName": "他人",
	}, 1, "br_a")

	// case2：直属上级是 u_mgr + 部门命中 + 表单 days>3
	startAndAssertBranch("smc_c2", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_a"}, "deptPathNames": []string{"总部", "甲部"},
		"managerId": "u_mgr", "managerName": "经理",
	}, 5, "br_b")

	// 仅 days 不满足 → Default
	startAndAssertBranch("smc_c3", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_a"}, "deptPathNames": []string{"总部", "甲部"},
		"managerId": "u_mgr", "managerName": "经理",
	}, 2, "br_c")
}

// 嵌套条件分支：一级按发起人部门路由到第二个条件节点，二级按直属上级路由。
func TestE2E_StarterManagerCondition_NestedSwitch(t *testing.T) {
	env := newE2EEnv(t)
	const key = "smc_nested"
	sw2 := gatewayNode{
		"id": "sw2", "type": "switch", "name": "二级条件",
		"configuration": gatewayNode{"cases": []map[string]interface{}{gwCase("msg._starter.managerId == 'u_mgr'", "br_mgr")}},
	}
	env.deployGatewayProcess(key, "sw1",
		[]gatewayNode{
			{"id": "sw1", "type": "switch", "name": "一级条件", "configuration": gatewayNode{
				"cases": []map[string]interface{}{gwCase("'dept_a' in msg._starter.deptPathIds", "sw2")},
			}},
			sw2,
			gwUserTask("br_mgr", "single", "u_n_mgr"),
			gwUserTask("br_dept_other", "single", "u_n_dept"),
			gwUserTask("br_other", "single", "u_n_other"),
		},
		gwEdge("sw1", "sw2", "sw2"),
		gwEdge("sw1", "br_other", "Default"),
		gwEdge("sw2", "br_mgr", "br_mgr"),
		gwEdge("sw2", "br_dept_other", "Default"),
		gwEdge("br_mgr", "end", "Success"),
		gwEdge("br_dept_other", "end", "Success"),
		gwEdge("br_other", "end", "Success"),
	)

	// 部门命中 + 直属上级命中 → br_mgr
	setE2EStarterSnapshot(t, "smc_n1", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_a"}, "deptPathNames": []string{"总部", "甲部"},
		"managerId": "u_mgr", "managerName": "经理",
	})
	inst1 := env.startInstance(key, "smc_n1")
	env.approveAs(dmActiveTaskOf(env, inst1, "u_n_mgr"), "u_n_mgr", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst1))

	// 部门命中 + 直属上级不命中 → 二级 Default br_dept_other
	setE2EStarterSnapshot(t, "smc_n2", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_a"}, "deptPathNames": []string{"总部", "甲部"},
		"managerId": "u_other", "managerName": "他人",
	})
	inst2 := env.startInstance(key, "smc_n2")
	env.approveAs(dmActiveTaskOf(env, inst2, "u_n_dept"), "u_n_dept", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst2))

	// 一级未命中 → br_other
	setE2EStarterSnapshot(t, "smc_n3", map[string]interface{}{
		"deptPathIds": []string{"root", "dept_b"}, "deptPathNames": []string{"总部", "乙部"},
		"managerId": "u_mgr", "managerName": "经理",
	})
	inst3 := env.startInstance(key, "smc_n3")
	env.approveAs(dmActiveTaskOf(env, inst3, "u_n_other"), "u_n_other", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst3))
}

// 审批人提交新表单变量后，下一节点条件分支按新值路由（上游审批修改 → 下游分流）。
func TestE2E_ConditionBranch_AfterApprovalVariableChange(t *testing.T) {
	env := newE2EEnv(t)
	const key = "smc_after_approve"
	env.deployGatewayProcess(key, "task1",
		[]gatewayNode{
			gwUserTask("task1", "single", "u_t1"),
			{"id": "sw", "type": "switch", "name": "金额分流", "configuration": gatewayNode{
				"cases": []map[string]interface{}{
					gwCase("msg.amount > 1000", "big"),
					gwCase("msg.amount <= 1000", "small"),
				},
			}},
			gwUserTask("big", "single", "u_big"),
			gwUserTask("small", "single", "u_small"),
		},
		gwEdge("task1", "sw", "Success"),
		gwEdge("sw", "big", "big"),
		gwEdge("sw", "small", "small"),
		gwEdge("big", "end", "Success"),
		gwEdge("small", "end", "Success"),
	)

	// 发起金额 500，审批人改为 2000 → 应走 big
	inst := env.startInstanceWithVars(key, "smc_var_starter", map[string]interface{}{"amount": 500})
	task1 := dmActiveTaskOf(env, inst, "u_t1")
	require.NoError(t, env.engine.GetTaskService().Approve(env.userCtxAs("u_t1"),
		service.Actor{UserID: "u_t1", TenantID: e2eTenantID}, task1, "调增金额",
		map[string]interface{}{"amount": 2000}))
	env.approveAs(dmActiveTaskOf(env, inst, "u_big"), "u_big", "ok")
	assert.Empty(t, env.activeTasksFor(inst, "u_small"), "审批人改后的金额应命中 big 分支")
	require.Equal(t, int64(1), env.gwWaitCompleted(inst))
}
