package e2e

// 退回跨过子流程节点：重走区域内的子流程必须重新启动，上一轮的子实例作废。
// 子流程节点重入时若读到已归档的子实例，会被当作已完成而跳过，退回后的流程
// 少走一段子流程。

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

// returnSubProcessParentDef 父流程依次为 A审批、子流程、B审批，两个审批节点开启回退。
func returnSubProcessParentDef(childKey string) map[string]interface{} {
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
					"configuration": map[string]interface{}{"targetId": childKey}},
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

// acrossSubProcessRerun 部署「A审批、子流程、B审批」并跑到 B，对 B 的在办任务执行 action
// （退回或驳回）后验证：上一轮子实例作废，A 重新通过后子流程重新启动，全程可以走完。
// reject 非空时写进 B 节点的驳回配置。
func acrossSubProcessRerun(t *testing.T, key string, reject map[string]interface{}, action func(env *e2eTestEnv, taskB *model.WfTask)) {
	env := newE2EEnv(t)
	env.deploySimpleProcess(key+"_child", "子流程", "single", []string{"child_approver"}, nil)
	def := returnSubProcessParentDef(key + "_child")
	def["ruleChain"].(map[string]interface{})["id"] = key + "_chain"
	if reject != nil {
		for _, n := range def["metadata"].(map[string]interface{})["nodes"].([]map[string]interface{}) {
			if n["id"] == "node_b" {
				n["configuration"].(map[string]interface{})["reject"] = reject
			}
		}
	}
	env.deployRawProcess(key, key+"_chain", "父流程", def)

	parentID := env.startInstance(key, "starter")

	// 第一轮：A 通过，子流程审批，到 B
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "node_a 任务应创建")
	env.approveAs(env.activeTasksFor(parentID, "user_a")[0].ID, "user_a", "a 同意")
	child1 := waitSingleActiveTask(env, "child_approver", "")
	env.approveAs(child1, "child_approver", "child ok")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_b")) == 1 },
		5*time.Second, 50*time.Millisecond, "子流程完成后父流程应走到 B")

	action(env, env.activeTasksFor(parentID, "user_b")[0])

	// 上一轮子实例作废：归档行的结束原因带作废标记（驳回路径的作废在事务提交后异步执行）
	var reasons []string
	require.Eventually(t, func() bool {
		reasons = archivedChildEndReasons(env, parentID)
		return len(reasons) == 1 && strings.HasPrefix(reasons[0], constants.EndReasonPrefixReturnedVoid)
	}, 3*time.Second, 50*time.Millisecond, "上一轮子实例应带作废标记，实际 %q", reasons)
	require.Eventually(t, func() bool { return len(env.activeTasksFor(parentID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "重走后 node_a 任务应重建")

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

func TestE2E_Return_AcrossSubProcess_RerunsChild(t *testing.T) {
	acrossSubProcessRerun(t, "e2e_ret_sub_parent", nil, func(env *e2eTestEnv, taskB *model.WfTask) {
		err := env.engine.GetTaskService().Return(env.userCtxAs("user_b"),
			service.Actor{UserID: "user_b", TenantID: e2eTenantID}, taskB.ID, "node_a", "材料不齐", nil)
		require.NoError(t, err, "跨子流程退回应成功")
	})
}

func TestE2E_RejectToNode_AcrossSubProcess_RerunsChild(t *testing.T) {
	acrossSubProcessRerun(t, "e2e_rejnode_sub",
		map[string]interface{}{"strategy": "toNode", "target": "node_a"},
		func(env *e2eTestEnv, taskB *model.WfTask) {
			env.rejectAs(taskB.ID, "user_b", "退回 A 重审")
		})
}

func TestE2E_RejectToStarter_AcrossSubProcess_RerunsChild(t *testing.T) {
	acrossSubProcessRerun(t, "e2e_rejstart_sub",
		map[string]interface{}{"strategy": "toStarter"},
		func(env *e2eTestEnv, taskB *model.WfTask) {
			env.rejectAs(taskB.ID, "user_b", "退回重填")
		})
}
