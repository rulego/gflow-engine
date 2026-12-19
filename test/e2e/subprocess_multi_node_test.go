package e2e

// 父流程含多个 subProcess 节点时的状态机：子流程状态按 (父实例, 节点) 判定。
// 只按 parent_id 判定的话，第一个子实例归档后，后续的子流程节点都会读到「已有完成
// 子实例」，不会启动自己的子流程。

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// twoSubProcessParentDef 父流程：sub_a → sub_b → after → end。两个子流程节点各自
// 指向 targetA / targetB（相同或不同子链）。
func twoSubProcessParentDef(targetA, targetB string) map[string]interface{} {
	afterApprover := map[string]interface{}{
		"approver":    map[string]interface{}{"type": "user", "userIds": []string{"parent_approver"}},
		"approveMode": "single",
	}
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id": "e2e_sub_two_parent_chain", "name": "父流程", "root": true,
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "sub_a", "type": "subProcess", "name": "子流程一",
					"configuration": map[string]interface{}{"targetId": targetA}},
				{"id": "sub_b", "type": "subProcess", "name": "子流程二",
					"configuration": map[string]interface{}{"targetId": targetB}},
				{"id": "after", "type": "userTask", "name": "子流程后的审批", "configuration": afterApprover},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "sub_a", "toId": "sub_b", "type": "Success"},
				{"fromId": "sub_a", "toId": "end", "type": "Failure"},
				{"fromId": "sub_b", "toId": "after", "type": "Success"},
				{"fromId": "sub_b", "toId": "end", "type": "Failure"},
				{"fromId": "after", "toId": "end", "type": "Success"},
				{"fromId": "after", "toId": "end", "type": "Failure"},
			},
		},
	}
}

// waitSingleActiveTask 等待指定办人名下出现唯一一条活跃任务并返回其 ID；exclude
// 非空时忽略该任务（同一条子链被先后调用两次时用来区分新旧任务）。
// 夹具的 activeTasksFor 恒按实例 ID 过滤，子实例 ID 此刻未知，这里按办人直查。
func waitSingleActiveTask(env *e2eTestEnv, assignee, exclude string) string {
	var taskID string
	require.Eventually(env.t, func() bool {
		taskID = ""
		found := 0
		for _, tk := range activeTasksOfAssignee(env, assignee) {
			if tk.ID == exclude {
				continue
			}
			taskID = tk.ID
			found++
		}
		return found == 1
	}, 5*time.Second, 50*time.Millisecond, "assignee %s should have exactly one active task", assignee)
	return taskID
}

// activeTasksOfAssignee 指定办人名下全部活跃任务（跨实例）
func activeTasksOfAssignee(env *e2eTestEnv, assignee string) []*model.WfTask {
	var rows []*model.WfTask
	require.NoError(env.t, env.db.Raw("SELECT * FROM wf_task WHERE status = ? AND assignee = ?",
		string(enums.TaskStatusActive), assignee).Scan(&rows).Error)
	return rows
}

// archivedChildCount 父实例下已归档的子实例数
func archivedChildCount(env *e2eTestEnv, parentID string) int64 {
	var n int64
	require.NoError(env.t, env.db.Raw("SELECT COUNT(*) FROM wf_hi_instance WHERE parent_id = ?", parentID).Scan(&n).Error)
	return n
}

// 两个子流程节点指向不同子链：第一个子流程审批通过后，第二个节点必须启动子流程 B。
func TestE2E_SubProcess_TwoNodesDifferentChildren_BothRun(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_sub_child_a", "子流程A", "single", []string{"child_a_approver"}, nil)
	env.deploySimpleProcess("e2e_sub_child_b", "子流程B", "single", []string{"child_b_approver"}, nil)
	env.deployRawProcess("e2e_sub_two_parent", "e2e_sub_two_parent_chain", "父流程",
		twoSubProcessParentDef("e2e_sub_child_a", "e2e_sub_child_b"))

	parentID := env.startInstance("e2e_sub_two_parent", "starter")

	taskA := waitSingleActiveTask(env, "child_a_approver", "")
	env.approveAs(taskA, "child_a_approver", "a ok")

	taskB := waitSingleActiveTask(env, "child_b_approver", "")
	env.approveAs(taskB, "child_b_approver", "b ok")

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(parentID, "parent_approver")) == 1
	}, 5*time.Second, 50*time.Millisecond, "两个子流程都完成后父流程应走到后续审批")
	assert.Equal(t, int64(2), archivedChildCount(env, parentID), "父实例下应有两个已归档子实例")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(parentID))
}

// 嵌套：子流程里还有子流程。父节点键记在子实例自己的 variables 里，孙实例回传
// 不得把它覆盖掉，也不得外溢到父实例；两个父节点各跑一次完整的「孙→子→父」。
func TestE2E_SubProcess_Nested_ParentNodeKeyStaysWithOwningNode(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_sub_grand", "孙流程", "single", []string{"grand_approver"}, nil)
	env.deployRawProcess("e2e_sub_nested_child", "e2e_sub_nested_child_chain", "子流程(含子流程)",
		map[string]interface{}{
			"ruleChain": map[string]interface{}{"id": "e2e_sub_nested_child_chain", "name": "子流程(含子流程)", "root": true},
			"metadata": map[string]interface{}{
				"firstNodeIndex": 0,
				"nodes": []map[string]interface{}{
					{"id": "sub_g", "type": "subProcess", "name": "孙流程节点",
						"configuration": map[string]interface{}{"targetId": "e2e_sub_grand"}},
					{"id": "c_after", "type": "userTask", "name": "孙流程后的审批", "configuration": map[string]interface{}{
						"approver":    map[string]interface{}{"type": "user", "userIds": []string{"child_approver"}},
						"approveMode": "single",
					}},
					{"id": "end", "type": "end", "name": "End"},
				},
				"connections": []map[string]interface{}{
					{"fromId": "sub_g", "toId": "c_after", "type": "Success"},
					{"fromId": "sub_g", "toId": "end", "type": "Failure"},
					{"fromId": "c_after", "toId": "end", "type": "Success"},
					{"fromId": "c_after", "toId": "end", "type": "Failure"},
				},
			},
		})
	env.deployRawProcess("e2e_sub_two_parent", "e2e_sub_two_parent_chain", "父流程",
		twoSubProcessParentDef("e2e_sub_nested_child", "e2e_sub_nested_child"))

	parentID := env.startInstance("e2e_sub_two_parent", "starter")

	// 跑完一轮「孙→子」，父流程的下一个子流程节点会再启动一轮
	runOneDepth := func() {
		grand := waitSingleActiveTask(env, "grand_approver", "")
		env.approveAs(grand, "grand_approver", "grand ok")
		child := waitSingleActiveTask(env, "child_approver", "")
		env.approveAs(child, "child_approver", "child ok")
	}
	runOneDepth()
	runOneDepth()

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(parentID, "parent_approver")) == 1
	}, 5*time.Second, 50*time.Millisecond, "两层子流程各跑两次后父流程应走到后续审批")

	children := archivedChildVars(env, parentID)
	require.Len(t, children, 2, "父实例下应有两个已归档子实例")
	ownerNodes := map[string]bool{}
	for childID, vars := range children {
		node, _ := vars[constants.VarsSubProcessParentNode].(string)
		ownerNodes[node] = true
		grandchildren := archivedChildVars(env, childID)
		require.Len(t, grandchildren, 1, "子实例 %s 下应有一个已归档孙实例", childID)
		for _, gv := range grandchildren {
			assert.Equal(t, "sub_g", gv[constants.VarsSubProcessParentNode],
				"孙实例的父节点键指向子流程里的孙流程节点")
		}
	}
	assert.Equal(t, map[string]bool{"sub_a": true, "sub_b": true}, ownerNodes,
		"两个子实例各记自己的父节点，孙实例回传不得覆盖")

	var parentVars string
	require.NoError(t, env.db.Raw("SELECT variables FROM wf_instance WHERE id = ?", parentID).Scan(&parentVars).Error)
	assert.NotContains(t, parentVars, constants.VarsSubProcessParentNode, "父节点键不得回传外溢到父实例")
}

// archivedChildVars 父实例下已归档子实例的 ID → 解析后的 variables
func archivedChildVars(env *e2eTestEnv, parentID string) map[string]map[string]interface{} {
	var rows []struct {
		ID        string
		Variables *string
	}
	require.NoError(env.t, env.db.Raw("SELECT id, variables FROM wf_hi_instance WHERE parent_id = ?", parentID).Scan(&rows).Error)
	out := make(map[string]map[string]interface{}, len(rows))
	for _, r := range rows {
		m := map[string]interface{}{}
		if r.Variables != nil && *r.Variables != "" {
			require.NoError(env.t, json.Unmarshal([]byte(*r.Variables), &m))
		}
		out[r.ID] = m
	}
	return out
}

// 两个子流程节点指向同一条子链（同一段子审批复用两次）：第二次调用必须再启动一个
// 新的子实例，而不是被第一次的归档记录短路。
func TestE2E_SubProcess_SameChainTwice_SecondInvocationRuns(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("e2e_sub_child_a", "子流程A", "single", []string{"child_a_approver"}, nil)
	env.deployRawProcess("e2e_sub_two_parent", "e2e_sub_two_parent_chain", "父流程",
		twoSubProcessParentDef("e2e_sub_child_a", "e2e_sub_child_a"))

	parentID := env.startInstance("e2e_sub_two_parent", "starter")

	taskA := waitSingleActiveTask(env, "child_a_approver", "")
	env.approveAs(taskA, "child_a_approver", "first ok")

	taskA2 := waitSingleActiveTask(env, "child_a_approver", taskA)
	env.approveAs(taskA2, "child_a_approver", "second ok")

	require.Eventually(t, func() bool {
		return len(env.activeTasksFor(parentID, "parent_approver")) == 1
	}, 5*time.Second, 50*time.Millisecond, "同一条子链跑满两次后父流程应走到后续审批")
	assert.Equal(t, int64(2), archivedChildCount(env, parentID), "父实例下应有两个已归档子实例")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(parentID))
}
