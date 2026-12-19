package e2e

// 审批人去重：流程级开关（ruleChain.additionalInfo.deduplicationType=2）开启时，
// 前序节点已审批通过的人再次出现，其任务自动通过；开关关闭（缺省）时照常人工审批。

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// dedupProcessDef 三个审批节点依次由 user_a、user_b、user_a 办理，最后到 end；user_a 重复出现。
func dedupProcessDef(processKey string, deduplicationType int) map[string]interface{} {
	userTask := func(id, name, assignee string) map[string]interface{} {
		return map[string]interface{}{
			"id": id, "type": "userTask", "name": name,
			"configuration": map[string]interface{}{
				"approver":    map[string]interface{}{"type": "user", "userIds": []string{assignee}},
				"approveMode": "single",
			},
		}
	}
	ruleChain := map[string]interface{}{"id": processKey, "name": "审批人去重", "root": true}
	if deduplicationType != 0 {
		ruleChain["additionalInfo"] = map[string]interface{}{"deduplicationType": deduplicationType}
	}
	return map[string]interface{}{
		"ruleChain": ruleChain,
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				userTask("node_a", "A审批", "user_a"),
				userTask("node_b", "B审批", "user_b"),
				userTask("node_c", "C审批", "user_a"),
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "node_a", "toId": "node_b", "type": "Success"},
				{"fromId": "node_a", "toId": "end", "type": "Failure"},
				{"fromId": "node_b", "toId": "node_c", "type": "Success"},
				{"fromId": "node_b", "toId": "end", "type": "Failure"},
				{"fromId": "node_c", "toId": "end", "type": "Success"},
				{"fromId": "node_c", "toId": "end", "type": "Failure"},
			},
		},
	}
}

func (e *e2eTestEnv) deployDedupProcess(processKey string, deduplicationType int) {
	e.t.Helper()
	def := dedupProcessDef(processKey, deduplicationType)
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	_, err = e.engine.GetProcessService().Deploy(e.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey: processKey, Name: "审批人去重", DefinitionJSON: string(raw),
			Status: string(enums.ProcessStatusActive), TenantID: e2eTenantID, CreatedBy: "admin",
		}, true)
	require.NoError(e.t, err, "deploy process")
}

// nodeTaskOf 实例在指定节点最近一张任务行（实例完结后从归档表取）
func (e *e2eTestEnv) nodeTaskOf(instanceID, defKey string) *model.WfTask {
	e.t.Helper()
	var latest *model.WfTask
	for _, tk := range e.allTasksFor(instanceID) {
		if tk.TaskDefKey == defKey {
			latest = tk
		}
	}
	require.NotNil(e.t, latest, "节点 %s 应有任务行", defKey)
	return latest
}

// 开关开启：A、B 先后通过后，C 节点的 user_a 不用再办，任务自动通过并带着说明，实例完结。
func TestE2E_ApproverDedup_On_RepeatedApproverAutoApproved(t *testing.T) {
	env := newE2EEnv(t)
	env.deployDedupProcess("e2e_dedup_on", 2)

	instanceID := env.startInstance("e2e_dedup_on", "starter")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "A 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_a")[0].ID, "user_a", "a 同意")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_b")) == 1 },
		3*time.Second, 50*time.Millisecond, "B 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_b")[0].ID, "user_b", "b 同意")

	// user_a 在 A 已审批通过，C 节点不再产生待办：实例无人操作自行完结
	require.Eventually(t, func() bool { return env.instanceStatus(instanceID) == "completed" },
		5*time.Second, 50*time.Millisecond, "重复审批人自动通过后实例应完结")
	assert.Empty(t, env.activeTasksFor(instanceID, ""), "不应留下在办任务")

	taskC := env.nodeTaskOf(instanceID, "node_c")
	assert.Equal(t, string(enums.TaskStatusCompleted), taskC.Status)
	assert.Equal(t, string(enums.ApprovalResultApproved), *taskC.EndReason)
	assert.Equal(t, "user_a", *taskC.Assignee)
	require.NotNil(t, taskC.Comment, "自动通过的任务应带说明")
	assert.Contains(t, *taskC.Comment, "自动通过")
}

// 开关关闭（缺省）：同一人再次出现时照常出待办，需本人审批。
func TestE2E_ApproverDedup_Off_RepeatedApproverWaitsForManualApproval(t *testing.T) {
	env := newE2EEnv(t)
	env.deployDedupProcess("e2e_dedup_off", 0)

	instanceID := env.startInstance("e2e_dedup_off", "starter")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "A 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_a")[0].ID, "user_a", "a 同意")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_b")) == 1 },
		3*time.Second, 50*time.Millisecond, "B 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_b")[0].ID, "user_b", "b 同意")

	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "C 节点应给 user_a 出待办")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instanceID), "等待 user_a 办理")

	env.approveAs(env.activeTasksFor(instanceID, "user_a")[0].ID, "user_a", "c 同意")
	require.Eventually(t, func() bool { return env.instanceStatus(instanceID) == "completed" },
		5*time.Second, 50*time.Millisecond, "人工办理后实例应完结")
}

// 退回重走后只有本轮的通过票算数：上一轮被作废的票不让后续节点自动通过。
// 流程四个审批节点依次由 y、z、y、w 办理（z、w 所在节点可退回）：第一轮 C 节点的 y 自动通过；
// D 退回到 A 后 y、z 上一轮的票全部作废，重走时 A 必须重新出待办而不是被自动通过。
func TestE2E_ApproverDedup_On_VoidedVoteDoesNotCount(t *testing.T) {
	env := newE2EEnv(t)
	def := dedupProcessDef("e2e_dedup_void", 2)
	// D 节点接在 C 之后，B、D 开启退回
	meta := def["metadata"].(map[string]interface{})
	nodes := meta["nodes"].([]map[string]interface{})
	for _, idx := range []int{1, 3} {
		nodes[idx]["additionalInfo"] = map[string]interface{}{"actionPermissions": map[string]interface{}{"return": true}}
	}
	nodeD := map[string]interface{}{
		"id": "node_d", "type": "userTask", "name": "D审批",
		"configuration": map[string]interface{}{
			"approver":    map[string]interface{}{"type": "user", "userIds": []string{"user_w"}},
			"approveMode": "single",
		},
		"additionalInfo": map[string]interface{}{"actionPermissions": map[string]interface{}{"return": true}},
	}
	meta["nodes"] = append(nodes[:3], nodeD, nodes[3])
	meta["connections"] = []map[string]interface{}{
		{"fromId": "node_a", "toId": "node_b", "type": "Success"},
		{"fromId": "node_a", "toId": "end", "type": "Failure"},
		{"fromId": "node_b", "toId": "node_c", "type": "Success"},
		{"fromId": "node_b", "toId": "end", "type": "Failure"},
		{"fromId": "node_c", "toId": "node_d", "type": "Success"},
		{"fromId": "node_c", "toId": "end", "type": "Failure"},
		{"fromId": "node_d", "toId": "end", "type": "Success"},
		{"fromId": "node_d", "toId": "end", "type": "Failure"},
	}
	raw, err := json.Marshal(def)
	require.NoError(t, err)
	_, err = env.engine.GetProcessService().Deploy(env.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey: "e2e_dedup_void", Name: "审批人去重", DefinitionJSON: string(raw),
			Status: string(enums.ProcessStatusActive), TenantID: e2eTenantID, CreatedBy: "admin",
		}, true)
	require.NoError(t, err)

	instanceID := env.startInstance("e2e_dedup_void", "starter")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "A 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_a")[0].ID, "user_a", "a 同意")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_b")) == 1 },
		3*time.Second, 50*time.Millisecond, "B 任务应创建")
	env.approveAs(env.activeTasksFor(instanceID, "user_b")[0].ID, "user_b", "b 同意")
	// C 节点的 user_a 自动通过，直接到 D
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_w")) == 1 },
		5*time.Second, 50*time.Millisecond, "C 自动通过后 D 应出待办")
	taskD := env.activeTasksFor(instanceID, "user_w")[0]

	// D 退回到 A：y、z 上一轮的票（含 C 上自动通过的那张）全部作废
	err = env.engine.GetTaskService().Return(env.userCtxAs("user_w"),
		service.Actor{UserID: "user_w", TenantID: e2eTenantID}, taskD.ID, "node_a", "退回重填", nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_a")) == 1 },
		3*time.Second, 50*time.Millisecond, "A 任务应重建")
	// 作废票不算已审：A 的任务留在待办，没有被自动通过而一路跳到 D
	time.Sleep(500 * time.Millisecond)
	active := env.activeTasksFor(instanceID, "")
	require.Len(t, active, 1, "重走后只有 A 一张在办任务")
	assert.Equal(t, "node_a", active[0].TaskDefKey)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instanceID))

	// 重走：本轮重新通过的票照常计入，C 节点的 user_a 自动放行，D 重新出待办
	env.approveAs(active[0].ID, "user_a", "a 重新同意")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_b")) == 1 },
		3*time.Second, 50*time.Millisecond, "B 应重新出待办")
	env.approveAs(env.activeTasksFor(instanceID, "user_b")[0].ID, "user_b", "b 重新同意")
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "user_w")) == 1 },
		5*time.Second, 50*time.Millisecond, "C 自动通过后 D 应重新出待办")
	env.approveAs(env.activeTasksFor(instanceID, "user_w")[0].ID, "user_w", "w 同意")
	require.Eventually(t, func() bool { return env.instanceStatus(instanceID) == "completed" },
		5*time.Second, 50*time.Millisecond, "D 通过后实例完结")
}
