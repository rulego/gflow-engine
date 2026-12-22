package e2e

// 直属上级（directManager）与连续多级直属上级（multiLevelDirectManager）审批组合 e2e：
// 审批人解析 × 多人审批方式（single/sequential/all/any/vote）× 空链兜底策略。
// 解析器单测在 components/approver_resolver_manager_test.go；这里走完整部署 → 发起 → 办理链路。

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// dmAddUsers 注册 mock 用户及直属上级关系。mock 身份服务的 userManager 同时是
// GetUserDirectManagerID 与 GetUserManagerID 的数据源。
func dmAddUsers(env *e2eTestEnv, users []string, managerOf map[string]string) {
	identity := env.mockIdentity()
	for _, u := range users {
		identity.AddMockUser(&service.User{ID: u, TenantID: e2eTenantID})
	}
	for child, mgr := range managerOf {
		identity.AddMockUserManager(child, mgr)
	}
}

// dmDeploySingle 部署「approval → end」单审批节点流程。
func dmDeploySingle(env *e2eTestEnv, key string, approver map[string]interface{}, extra map[string]interface{}) {
	env.t.Helper()
	cfg := map[string]interface{}{"approveMode": "single"}
	for k, v := range extra {
		cfg[k] = v
	}
	cfg["approver"] = approver
	def := comboLinearDef(key, []map[string]interface{}{
		comboUserTask("approval", nil, cfg),
	}, nil)
	env.deployRawProcess(key, key, key, def)
}

// dmActiveTaskOf 取实例上指定受理人的在途任务 ID。
func dmActiveTaskOf(env *e2eTestEnv, instID, assignee string) string {
	env.t.Helper()
	var out []*modelTaskRow
	require.Eventually(env.t, func() bool {
		out = nil
		require.NoError(env.t, env.db.Raw(
			"SELECT id AS task_id, COALESCE(assignee,'') AS assignee FROM wf_task WHERE process_instance_id = ? AND status = 'active' AND assignee = ?",
			instID, assignee).Scan(&out).Error)
		return len(out) > 0
	}, 3*time.Second, 50*time.Millisecond, "%s should own an active task", assignee)
	return out[0].TaskID
}

type modelTaskRow struct {
	TaskID   string
	Assignee string
}

func TestE2E_DirectManager_Single(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dm1_owner", "dm1_m1", "dm1_boss"}, map[string]string{
		"dm1_owner": "dm1_m1",
		"dm1_m1":    "dm1_boss",
	})
	dmDeploySingle(env, "dm_single", map[string]interface{}{"type": "directManager"}, nil)

	instID := env.startInstance("dm_single", "dm1_owner")
	taskID := dmActiveTaskOf(env, instID, "dm1_m1")
	assert.Empty(t, env.activeTasksFor(instID, "dm1_boss"), "更上层直属上级不应收到待办")

	env.approveAs(taskID, "dm1_m1", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(instID))
}

func TestE2E_DirectManager_Levels2(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dm2_owner", "dm2_m1", "dm2_boss"}, map[string]string{
		"dm2_owner": "dm2_m1",
		"dm2_m1":    "dm2_boss",
	})
	dmDeploySingle(env, "dm_levels2", map[string]interface{}{"type": "directManager", "levels": 2}, nil)

	instID := env.startInstance("dm_levels2", "dm2_owner")
	dmActiveTaskOf(env, instID, "dm2_boss")
	assert.Empty(t, env.activeTasksFor(instID, "dm2_m1"), "levels=2 只应由第 2 级直属上级办理")
}

func TestE2E_MultiLevelDirectManager_Sequential_UntilTop(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dms_owner", "dms_b", "dms_c", "dms_d"}, map[string]string{
		"dms_owner": "dms_b",
		"dms_b":     "dms_c",
		"dms_c":     "dms_d",
	})
	dmDeploySingle(env, "dm_multi_seq", map[string]interface{}{
		"type": "multiLevelDirectManager", "levels": -1,
	}, map[string]interface{}{"approveMode": "sequential"})

	instID := env.startInstance("dm_multi_seq", "dms_owner")
	for _, who := range []string{"dms_b", "dms_c", "dms_d"} {
		taskID := dmActiveTaskOf(env, instID, who)
		assert.Len(t, env.activeTasksFor(instID, ""), 1, "顺序审批同一时刻只应有一张在途任务")
		env.approveAs(taskID, who, "ok")
	}
	require.Equal(t, int64(1), env.gwWaitCompleted(instID))
}

func TestE2E_MultiLevelDirectManager_All_MustApproveAll(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dma_owner", "dma_b", "dma_c", "dma_d"}, map[string]string{
		"dma_owner": "dma_b",
		"dma_b":     "dma_c",
		"dma_c":     "dma_d",
	})
	dmDeploySingle(env, "dm_multi_all", map[string]interface{}{
		"type": "multiLevelDirectManager", "levels": -1,
	}, map[string]interface{}{"approveMode": "all"})

	instID := env.startInstance("dm_multi_all", "dma_owner")
	for _, who := range []string{"dma_b", "dma_c", "dma_d"} {
		dmActiveTaskOf(env, instID, who)
	}
	// 前两人通过后实例必须在途，最后一人通过才完结
	for _, who := range []string{"dma_b", "dma_c"} {
		env.approveAs(dmActiveTaskOf(env, instID, who), who, "ok")
	}
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID), "会签未批齐不应完结")
	env.approveAs(dmActiveTaskOf(env, instID, "dma_d"), "dma_d", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(instID))
}

func TestE2E_MultiLevelDirectManager_Any_OneApproves(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dmy_owner", "dmy_b", "dmy_c", "dmy_d"}, map[string]string{
		"dmy_owner": "dmy_b",
		"dmy_b":     "dmy_c",
		"dmy_c":     "dmy_d",
	})
	dmDeploySingle(env, "dm_multi_any", map[string]interface{}{
		"type": "multiLevelDirectManager", "levels": -1,
	}, map[string]interface{}{"approveMode": "any"})

	instID := env.startInstance("dm_multi_any", "dmy_owner")
	taskC := dmActiveTaskOf(env, instID, "dmy_c")
	dmActiveTaskOf(env, instID, "dmy_b")
	dmActiveTaskOf(env, instID, "dmy_d")
	// 由中间一级审批：任一通过即完成，其余任务收尾
	env.approveAs(taskC, "dmy_c", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(instID))
}

// vote count 阈值大于动态成员数：运行时按总票数收敛为全员通过，首票不会判成注定不足。
func TestE2E_MultiLevelDirectManager_VoteCountAboveTotal_ClampsToAll(t *testing.T) {
	env := newE2EEnv(t)
	dmAddUsers(env, []string{"dmv_owner", "dmv_b", "dmv_c"}, map[string]string{
		"dmv_owner": "dmv_b",
		"dmv_b":     "dmv_c",
	})
	dmDeploySingle(env, "dm_multi_vote", map[string]interface{}{
		"type": "multiLevelDirectManager", "levels": 2,
	}, map[string]interface{}{
		"approveMode": "vote",
		"voteRule":    map[string]interface{}{"type": "count", "value": 5},
	})

	instID := env.startInstance("dm_multi_vote", "dmv_owner")
	first := dmActiveTaskOf(env, instID, "dmv_b")
	env.approveAs(first, "dmv_b", "ok")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID),
		"count=5 收敛为全员 2 票，首票不应完结")
	env.approveAs(dmActiveTaskOf(env, instID, "dmv_c"), "dmv_c", "ok")
	require.Equal(t, int64(1), env.gwWaitCompleted(instID), "两票齐后按全员通过完结")
}

func TestE2E_DirectManager_EmptyChain_Policy(t *testing.T) {
	t.Run("auto_approve", func(t *testing.T) {
		env := newE2EEnv(t)
		dmAddUsers(env, []string{"dme_auto_owner"}, nil)
		dmDeploySingle(env, "dm_empty_auto", map[string]interface{}{"type": "directManager"},
			map[string]interface{}{"emptyApproverPolicy": "auto_approve"})

		instID := env.startInstance("dm_empty_auto", "dme_auto_owner")
		env.waitForInstanceStatus(instID, string(enums.InstanceStatusCompleted))
		tasks := nodeTasksFor(t, env, instID, "approval")
		require.Len(t, tasks, 1)
		require.NotNil(t, tasks[0].EndReason)
		require.Equal(t, string(enums.ApprovalResultApproved), *tasks[0].EndReason)
	})

	t.Run("park", func(t *testing.T) {
		env := newE2EEnv(t)
		env.clearSideTables()
		env.mockIdentity().SetMockTenantAdminIDs([]string{"dme_park_admin"})
		dmAddUsers(env, []string{"dme_park_owner", "dme_park_admin"}, nil)
		dmDeploySingle(env, "dm_empty_park", map[string]interface{}{"type": "directManager"},
			map[string]interface{}{"emptyApproverPolicy": "park"})

		instID := env.startInstance("dm_empty_park", "dme_park_owner")
		waitFor(t, "parked task", func() bool { return len(env.allTasksFor(instID)) > 0 })
		tasks := env.allTasksFor(instID)
		require.Len(t, tasks, 1)
		require.Equal(t, string(enums.TaskStatusPending), tasks[0].Status)
		require.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))
		require.Equal(t, "park", taskVariables(t, tasks[0])["fallback_policy"])
	})
}
