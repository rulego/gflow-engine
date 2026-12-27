package e2e

// 自审策略 × 角色/部门候选池 e2e：发起人命中 skip / 委托类自审时，
// single/any 节点须按自审处理后的成员名单落 person 候选池，而不是沿用实体组池。

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

func selfApprovalPoolDef(chainID string, nodeConfig map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": chainID, "name": chainID, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "approval_node", "type": "userTask", "name": "审批", "configuration": nodeConfig},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "approval_node", "toId": "end", "type": "Success"},
				{"fromId": "approval_node", "toId": "end", "type": "Failure"},
			},
		},
	}
}

// taskCandidateRows 查询任务候选池写入行（候选异步/同步补写，正向断言前先等就绪）。
func (e *e2eTestEnv) taskCandidateRows(taskID string) []model.WfTaskAssignee {
	var rows []model.WfTaskAssignee
	require.NoError(e.t, e.db.Raw("SELECT * FROM wf_task_assignee WHERE task_id = ?", taskID).Scan(&rows).Error)
	return rows
}

func (e *e2eTestEnv) waitCandidateRows(taskID string, want int) []model.WfTaskAssignee {
	e.t.Helper()
	var rows []model.WfTaskAssignee
	waitFor(e.t, "candidate rows", func() bool {
		rows = e.taskCandidateRows(taskID)
		return len(rows) == want
	})
	return rows
}

func poolIdentity(t *testing.T, e *e2eTestEnv) *service.IdentityServiceImpl {
	t.Helper()
	identity, ok := e.engine.GetIdentityService().(*service.IdentityServiceImpl)
	require.True(t, ok, "identity service should be the mock impl")
	return identity
}

// dept+single+skip：发起人在部门成员中 → 按过滤后名单落 person 候选，
// 发起人不可认领，其他部门成员可认领并完成审批。
func TestSelfApprovalPool_DeptSkipFiltersInitiator(t *testing.T) {
	e := newE2EEnv(t)
	identity := poolIdentity(t, e)

	const deptID = "sa_dept_tech"
	for _, uid := range []string{"sa_alice", "sa_bob", "sa_dave"} {
		identity.AddMockUser(&service.User{ID: uid, TenantID: e2eTenantID})
		identity.AddMockUserDepartment(uid, deptID)
	}
	identity.AddMockUser(&service.User{ID: "sa_carol", TenantID: e2eTenantID})

	e.deployRawProcess("sa_dept_skip", "sa_dept_skip", "部门候选自审跳过", selfApprovalPoolDef("sa_dept_skip", map[string]interface{}{
		"approver":     map[string]interface{}{"type": "dept", "deptIds": []string{deptID}},
		"approveMode":  "single",
		"selfApproval": "skip",
	}))
	instID := e.startClaimInstance("sa_dept_skip", "sa_alice")
	taskID := e.pendingClaimTaskID(instID)

	rows := e.waitCandidateRows(taskID, 2)
	ids := map[string]bool{}
	for _, r := range rows {
		require.Equal(t, string(enums.EntityTypePerson), r.EntityType, "自审过滤后应按成员落 person 候选")
		ids[r.EntityID] = true
	}
	require.False(t, ids["sa_alice"], "发起人不应留在候选名单")
	require.True(t, ids["sa_bob"] && ids["sa_dave"], "其余部门成员应在候选名单: %v", ids)

	require.ErrorIs(t, e.claimTask("sa_alice", taskID), service.ErrPermissionDenied, "发起人不可认领")
	require.ErrorIs(t, e.claimTask("sa_carol", taskID), service.ErrPermissionDenied, "池外用户不可认领")
	e.waitTodoContains("sa_bob", instID)
	require.NoError(t, e.claimTask("sa_bob", taskID))
	e.approveAs(taskID, "sa_bob", "同意")
	e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// dept+single+delegateToManager：发起人被替换为直接主管，主管可认领、发起人不可。
func TestSelfApprovalPool_DeptDelegateToManagerReplacesInitiator(t *testing.T) {
	e := newE2EEnv(t)
	identity := poolIdentity(t, e)

	const (
		deptID    = "sa_dept_delegate"
		ownerID   = "sa_d_owner"
		memberID  = "sa_d_member"
		managerID = "sa_d_boss"
	)
	for _, uid := range []string{ownerID, memberID} {
		identity.AddMockUser(&service.User{ID: uid, TenantID: e2eTenantID})
		identity.AddMockUserDepartment(uid, deptID)
	}
	identity.AddMockUser(&service.User{ID: managerID, TenantID: e2eTenantID})
	identity.AddMockUserManager(ownerID, managerID)

	e.deployRawProcess("sa_dept_delegate", "sa_dept_delegate", "部门候选自审委托主管", selfApprovalPoolDef("sa_dept_delegate", map[string]interface{}{
		"approver":     map[string]interface{}{"type": "dept", "deptIds": []string{deptID}},
		"approveMode":  "single",
		"selfApproval": "delegateToManager",
	}))
	instID := e.startClaimInstance("sa_dept_delegate", ownerID)
	taskID := e.pendingClaimTaskID(instID)

	rows := e.waitCandidateRows(taskID, 2)
	ids := map[string]bool{}
	for _, r := range rows {
		require.Equal(t, string(enums.EntityTypePerson), r.EntityType, "委托后应按替换名单落 person 候选")
		ids[r.EntityID] = true
	}
	require.False(t, ids[ownerID], "发起人不应留在候选名单")
	require.True(t, ids[managerID], "委托主管应在候选名单: %v", ids)
	require.True(t, ids[memberID], "其他部门成员应在候选名单: %v", ids)

	require.ErrorIs(t, e.claimTask(ownerID, taskID), service.ErrPermissionDenied, "发起人不可认领")
	require.NoError(t, e.claimTask(managerID, taskID), "委托主管应可认领")
	e.approveAs(taskID, managerID, "同意")
	e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// role+single/any+autoApprove：发起人在角色成员中时按发起人本人票自动通过，
// 节点不再留下待签收任务，实例直接办结。
func TestSelfApprovalPool_RoleAutoApproveCompletesDirectly(t *testing.T) {
	for _, mode := range []string{"single", "any"} {
		t.Run(mode, func(t *testing.T) {
			e := newE2EEnv(t)
			resetE2ETables(t)
			e.clearSideTables()
			identity := poolIdentity(t, e)

			const (
				roleID  = "sa_role_auto"
				ownerID = "sa_a_owner"
			)
			identity.AddMockUser(&service.User{ID: ownerID, TenantID: e2eTenantID})
			identity.AddMockUser(&service.User{ID: "sa_a_other", TenantID: e2eTenantID})
			identity.AddMockRoleUsers(roleID, []string{ownerID, "sa_a_other"})

			key := "sa_role_auto_" + mode
			e.deployRawProcess(key, key, "角色候选自审自动通过", selfApprovalPoolDef(key, map[string]interface{}{
				"approver":     map[string]interface{}{"type": "role", "roleIds": []string{roleID}},
				"approveMode":  mode,
				"selfApproval": "autoApprove",
			}))
			instID := e.startInstance(key, ownerID)
			e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
			require.Empty(t, e.activeTasksFor(instID, ""), "自审自动通过后不应留下待办")
		})
	}
}

// 发起人不在原始成员中：保持实体候选池（department 候选），成员可发现并认领。
func TestSelfApprovalPool_OwnerOutsideMembersKeepsEntityPool(t *testing.T) {
	e := newE2EEnv(t)
	identity := poolIdentity(t, e)

	const deptID = "sa_dept_keep"
	for _, uid := range []string{"sa_k_bob", "sa_k_dave"} {
		identity.AddMockUser(&service.User{ID: uid, TenantID: e2eTenantID})
		identity.AddMockUserDepartment(uid, deptID)
	}
	identity.AddMockUser(&service.User{ID: "sa_k_eve", TenantID: e2eTenantID})

	e.deployRawProcess("sa_dept_keep", "sa_dept_keep", "候选池发起人不在成员中", selfApprovalPoolDef("sa_dept_keep", map[string]interface{}{
		"approver":     map[string]interface{}{"type": "dept", "deptIds": []string{deptID}},
		"approveMode":  "single",
		"selfApproval": "skip",
	}))
	instID := e.startClaimInstance("sa_dept_keep", "sa_k_eve")
	taskID := e.pendingClaimTaskID(instID)

	rows := e.waitCandidateRows(taskID, 1)
	require.Equal(t, string(enums.EntityTypeDepartment), rows[0].EntityType, "未命中自审应保持部门实体候选池")
	require.Equal(t, deptID, rows[0].EntityID)

	task := e.taskByID(taskID)
	require.Equal(t, string(enums.TaskStatusPending), task.Status)
	require.Nil(t, task.Assignee, "候选任务不应预置 assignee")

	e.waitTodoContains("sa_k_bob", instID)
	require.NoError(t, e.claimTask("sa_k_bob", taskID))
	e.approveAs(taskID, "sa_k_bob", "同意")
	e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// role+any+skip：角色候选池同样受自审约束，或签分支按过滤后名单落 person 候选。
func TestSelfApprovalPool_RoleAnySkipFiltersInitiator(t *testing.T) {
	e := newE2EEnv(t)
	identity := poolIdentity(t, e)

	const roleID = "sa_role_finance"
	for _, uid := range []string{"sa_r_owner", "sa_r_carol"} {
		identity.AddMockUser(&service.User{ID: uid, TenantID: e2eTenantID})
	}
	identity.AddMockRoleUsers(roleID, []string{"sa_r_owner", "sa_r_carol"})

	e.deployRawProcess("sa_role_any_skip", "sa_role_any_skip", "角色候选或签自审跳过", selfApprovalPoolDef("sa_role_any_skip", map[string]interface{}{
		"approver":     map[string]interface{}{"type": "role", "roleIds": []string{roleID}},
		"approveMode":  "any",
		"selfApproval": "skip",
	}))
	instID := e.startClaimInstance("sa_role_any_skip", "sa_r_owner")
	taskID := e.pendingClaimTaskID(instID)

	rows := e.waitCandidateRows(taskID, 1)
	require.Equal(t, string(enums.EntityTypePerson), rows[0].EntityType)
	require.Equal(t, "sa_r_carol", rows[0].EntityID)

	require.ErrorIs(t, e.claimTask("sa_r_owner", taskID), service.ErrPermissionDenied, "发起人不可认领")
	require.NoError(t, e.claimTask("sa_r_carol", taskID))
	e.approveAs(taskID, "sa_r_carol", "同意")
	e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}

// dept+single+skip+park：发起人是部门唯一成员，过滤后名单为空走 park 兜底——
// 不能把原始部门组池写回候选，否则发起人仍以组成员身份认领自批。
func TestSelfApprovalPool_SoleMemberSkipParkDoesNotRestoreGroupPool(t *testing.T) {
	e := newE2EEnv(t)
	identity := poolIdentity(t, e)

	const (
		deptID  = "sa_dept_sole"
		ownerID = "sa_sole_owner"
		adminID = "sa_park_admin"
	)
	identity.AddMockUser(&service.User{ID: ownerID, TenantID: e2eTenantID})
	identity.AddMockUserDepartment(ownerID, deptID)
	identity.AddMockUser(&service.User{ID: adminID, TenantID: e2eTenantID})
	identity.SetMockTenantAdminIDs([]string{adminID})

	e.deployRawProcess("sa_dept_sole_park", "sa_dept_sole_park", "部门候选自审跳过挂起", selfApprovalPoolDef("sa_dept_sole_park", map[string]interface{}{
		"approver":            map[string]interface{}{"type": "dept", "deptIds": []string{deptID}},
		"approveMode":         "single",
		"selfApproval":        "skip",
		"emptyApproverPolicy": "park",
	}))
	instID := e.startClaimInstance("sa_dept_sole_park", ownerID)
	taskID := e.pendingClaimTaskID(instID)

	rows := e.waitCandidateRows(taskID, 1)
	require.Equal(t, string(enums.EntityTypePerson), rows[0].EntityType, "兜底应落 person 候选，不得写回原始部门组池")
	require.Equal(t, adminID, rows[0].EntityID)

	require.ErrorIs(t, e.claimTask(ownerID, taskID), service.ErrPermissionDenied, "发起人不可认领自批")
	require.NoError(t, e.claimTask(adminID, taskID), "管理员可认领兜底任务")
	e.approveAs(taskID, adminID, "同意")
	e.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
}
