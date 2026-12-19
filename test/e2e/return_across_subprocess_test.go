package e2e

// 退回跨过子流程节点：重走区域内的子流程必须重新启动，上一轮的子实例作废。
// 子流程节点重入时若读到已归档的子实例，会被当作已完成而跳过，退回后的流程
// 少走一段子流程。

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

// returnSubProcessParentDef 父流程依次为 A审批、子流程、B审批，两个审批节点开启回退。
func returnSubProcessParentDef() map[string]interface{} {
	userTask := func(id, name, assignee string) map[string]interface{} {
		return map[string]interface{}{
			"id": id, "type": "userTask", "name": name,
			"configuration": map[string]interface{}{
				"approver":    map[string]interface{}{"type": "user", "userIds": []string{assignee}},
				"approveMode": "single",
			},
			"additionalInfo": map[string]interface{}{"actionPermissions": map[string]interface{}{"return": true}},
		}
	}
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "e2e_ret_sub_parent_chain", "name": "父流程", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				userTask("node_a", "A审批", "user_a"),
				{"id": "sub", "type": "subProcess", "name": "子流程",
					"configuration": map[string]interface{}{"targetId": "e2e_ret_sub_child"}},
				userTask("node_b", "B审批", "user_b"),
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "node_a", "toId": "sub", "type": "Success"},
				{"fromId": "node_a", "toId": "end", "type": "Failure"},
				{"fromId": "sub", "toId": "node_b", "type": "Success"},
				{"fromId": "sub", "toId": "end", "type": "Failure"},
				{"fromId": "node_b", "toId": "end", "type": "Success"},
				{"fromId": "node_b", "toId": "end", "type": "Failure"},
			},
		},
	}
}

// archivedChildEndReasons 父实例下全部归档子实例的结束原因
func archivedChildEndReasons(env *e2eTestEnv, parentID string) []string {
	var reasons []string
	require.NoError(env.t, env.db.Raw("SELECT end_reason FROM wf_hi_instance WHERE parent_id = ?", parentID).Scan(&reasons).Error)
	return reasons
}

func TestE2E_Return_AcrossSubProcess_RerunsChild(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_ret_sub_child", "子流程", "single", []string{"child_approver"}, nil)
	env.deployRawProcess("e2e_ret_sub_parent", "e2e_ret_sub_parent_chain", "父流程", returnSubProcessParentDef())

	parentID := env.startInstance("e2e_ret_sub_parent", "starter")

	// 第一轮：A 通过，子流程审批，到 B
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "node_a 任务应创建")
	env.approveAs(env.activeTasksFor(parentID, "user_a")[0].ID, "user_a", "a 同意")
	child1 := waitSingleActiveTask(env, "child_approver", "")
	env.approveAs(child1, "child_approver", "child ok")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_b")) == 1 },
		5*time.Second, 50*time.Millisecond, "子流程完成后父流程应走到 B")
	tasksB := env.activeTasksFor(parentID, "user_b")

	// B 退回 A：重走区域里含子流程节点
	err := env.engine.GetTaskService().Return(env.userCtxAs("user_b"),
		service.Actor{UserID: "user_b", TenantID: e2eTenantID}, tasksB[0].ID, "node_a", "材料不齐", nil)
	require.NoError(t, err, "跨子流程退回应成功")

	// 上一轮子实例作废：归档行的结束原因带作废标记
	require.Eventually(t, func() bool { return archivedChildCount(env, parentID) == 1 },
		3*time.Second, 50*time.Millisecond, "子实例应已归档")
	for _, r := range archivedChildEndReasons(env, parentID) {
		assert.True(t, len(r) >= len(constants.EndReasonPrefixReturnedVoid) &&
			r[:len(constants.EndReasonPrefixReturnedVoid)] == constants.EndReasonPrefixReturnedVoid,
			"上一轮子实例应带作废标记，实际 %q", r)
	}
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "退回后 node_a 任务应重建")

	// A 重新通过后子流程必须重新启动：子流程审批人收到新任务，子流程办结前 B 没有任务
	env.approveAs(env.activeTasksFor(parentID, "user_a")[0].ID, "user_a", "a 重新同意")
	child2 := waitSingleActiveTask(env, "child_approver", "")
	assert.NotEqual(t, child1, child2, "应是重新启动的子实例任务")
	assert.Empty(t, env.activeTasksFor(parentID, "user_b"), "子流程重跑完成前 B 不得出任务")

	env.approveAs(child2, "child_approver", "child ok again")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_b")) == 1 },
		5*time.Second, 50*time.Millisecond, "子流程重跑完成后父流程应走到 B")
	env.approveAs(env.activeTasksFor(parentID, "user_b")[0].ID, "user_b", "b 同意")
	require.Eventually(t, func() bool { return env.instanceStatus(parentID) == "completed" },
		5*time.Second, 50*time.Millisecond, "全程走完后实例应完结")
	assert.Equal(t, int64(2), archivedChildCount(env, parentID), "父实例下应有作废的与重跑的两个子实例")
}
