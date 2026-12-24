package e2e

// 驳回、退回、退回发起人越过已完成的等待节点：重执行区域把上一轮的等待行作废
// 归档，重走时重新建行等新信号。

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// settleWindow 否定断言的观察窗口：窗口内不出现即视为通过。
const settleWindow = 500 * time.Millisecond

// deployApproveWaitProcess 部署 task_a → [gw →] wait_node → task_b → end。
// gateway 非空时在 A 与等待节点之间插一个该类型的条件节点，命中分支连向等待节点；
// bRejectStrategy 非空时作为 B 的驳回策略。
func (e *e2eTestEnv) deployApproveWaitProcess(processKey, gateway, bRejectStrategy string) {
	e.t.Helper()
	approval := func(id, name, user string) map[string]interface{} {
		return map[string]interface{}{"id": id, "type": "userTask", "name": name, "configuration": map[string]interface{}{
			"approver":    map[string]interface{}{"type": "user", "userIds": []string{user}},
			"approveMode": "single",
		}}
	}
	a, b := approval("task_a", "A", "a_user"), approval("task_b", "B", "b_user")
	if bRejectStrategy != "" {
		b["configuration"].(map[string]interface{})["reject"] = map[string]interface{}{"strategy": bRejectStrategy}
	}
	line := []map[string]interface{}{a}
	if gateway != "" {
		line = append(line, map[string]interface{}{"id": "gw", "type": gateway, "name": "条件", "configuration": map[string]interface{}{
			"cases": []map[string]interface{}{{"case": "msg.amount > 100", "then": "hit"}},
		}})
	}
	line = append(line,
		map[string]interface{}{"id": "wait_node", "type": "waitTask", "name": "等待",
			"configuration": map[string]interface{}{"signal": "go_live"}},
		b,
		map[string]interface{}{"id": "end", "type": "end", "name": "End"},
	)
	nodes := make([]map[string]interface{}, 0, len(line))
	conns := make([]map[string]interface{}, 0, len(line))
	for i, n := range line {
		nodes = append(nodes, n)
		if i == 0 {
			continue
		}
		relation := "Success"
		if line[i-1]["id"] == "gw" {
			relation = "hit"
		}
		conns = append(conns, map[string]interface{}{"fromId": line[i-1]["id"], "toId": n["id"], "type": relation})
	}
	e.deployRawProcessDef(processKey, map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": processKey, "root": true},
		"metadata":  map[string]interface{}{"firstNodeIndex": 0, "nodes": nodes, "connections": conns},
	})
}

func (e *e2eTestEnv) deployRawProcessDef(processKey string, def map[string]interface{}) {
	e.t.Helper()
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	_, err = e.engine.GetProcessService().Deploy(e.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey:     processKey,
			Name:           processKey,
			DefinitionJSON: string(raw),
			Status:         string(enums.ProcessStatusActive),
			TenantID:       e2eTenantID,
			CreatedBy:      "admin",
		}, true)
	require.NoError(e.t, err, "deploy process")
}

// startApproveWaitInstance 启动实例并走到 B 拿到待办：A 通过，等待行建出，发起人唤醒。
func (e *e2eTestEnv) startApproveWaitInstance(processKey string) (instanceID, bTaskID string) {
	e.t.Helper()
	instanceID = e.startInstanceWithVars(processKey, "starter", map[string]interface{}{"amount": 500})
	require.Eventually(e.t, func() bool { return len(e.activeTasksFor(instanceID, "a_user")) > 0 },
		3*time.Second, 20*time.Millisecond, "A 应出现待办")
	e.approveAs(e.activeTasksFor(instanceID, "a_user")[0].ID, "a_user", "a 同意")

	e.waitingTaskOf(instanceID)
	require.NoError(e.t, e.signalAs("starter", false, e2eTenantID, instanceID, "go_live", nil))

	require.Eventually(e.t, func() bool { return len(e.activeTasksFor(instanceID, "b_user")) > 0 },
		3*time.Second, 20*time.Millisecond, "B 应出现待办")
	bTasks := e.activeTasksFor(instanceID, "b_user")
	require.Len(e.t, bTasks, 1)
	return instanceID, bTasks[0].ID
}

// inFlightWaitRow 等到实例上出现一条在途的等待行并返回。上一轮的已完成行要等
// 重执行区域清理归档，按状态等才不会读到旧行。
func (e *e2eTestEnv) inFlightWaitRow(instanceID string) *model.WfTask {
	e.t.Helper()
	var rows []*model.WfTask
	require.Eventually(e.t, func() bool {
		rows = nil
		require.NoError(e.t, e.db.Raw(
			"SELECT * FROM wf_task WHERE process_instance_id = ? AND task_type = ? AND status IN (?, ?) ORDER BY created_at",
			instanceID, "waitTask", string(enums.TaskStatusActive), string(enums.TaskStatusPending)).Scan(&rows).Error)
		return len(rows) == 1
	}, 3*time.Second, 20*time.Millisecond, "实例应有且仅有一条在途的等待行")
	return rows[0]
}

// voidedWaitRowCount 已作废归档的等待行数：上一轮被重执行区域清理的行。
func (e *e2eTestEnv) voidedWaitRowCount(instanceID string) int64 {
	e.t.Helper()
	var n int64
	require.NoError(e.t, e.db.Raw(
		"SELECT COUNT(*) FROM wf_hi_task WHERE process_instance_id = ? AND task_type = ? AND status = ?",
		instanceID, "waitTask", string(enums.TaskStatusTerminated)).Scan(&n).Error)
	return n
}

// requireRewaitingAfterA A 重审通过后流程重新停在等待节点：上一轮等待行已作废，
// 新的等待行在途，B 没有待办。随后唤醒，B 应拿到新一轮待办并走完流程。
func requireRewaitingAfterA(t *testing.T, env *e2eTestEnv, instanceID string) {
	t.Helper()
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "a_user")) == 1 },
		3*time.Second, 20*time.Millisecond, "A 应拿到重审待办")
	env.approveAs(env.activeTasksFor(instanceID, "a_user")[0].ID, "a_user", "a 重审通过")

	row := env.inFlightWaitRow(instanceID)
	require.Equal(t, string(enums.TaskStatusActive), row.Status, "重走的等待行应在途")
	require.Equal(t, int64(1), env.voidedWaitRowCount(instanceID), "上一轮等待行应作废归档")
	require.Never(t, func() bool { return len(env.activeTasksFor(instanceID, "b_user")) > 0 },
		settleWindow, 20*time.Millisecond, "不应带着旧信号穿过等待节点直达 B")
	require.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instanceID))

	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instanceID, "go_live", nil))
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "b_user")) > 0 },
		3*time.Second, 20*time.Millisecond, "新一轮唤醒后 B 应拿到待办")
	env.approveAs(env.activeTasksFor(instanceID, "b_user")[0].ID, "b_user", "b 同意")
	require.Eventually(t, func() bool {
		return env.instanceStatus(instanceID) == string(enums.InstanceStatusCompleted)
	}, 3*time.Second, 20*time.Millisecond, "B 通过后流程应完结")
}

// B 驳回到上一审批节点。中间无条件节点或条件节点时回到 A；中间是包容分支时
// 并行网关不可穿过，退回等待节点重新等待，实例不能因此被降级终止。
func TestE2E_WaitTask_RejectToPrevRewaits(t *testing.T) {
	cases := []struct {
		name    string
		gateway string
		backToA bool
	}{
		{"无条件节点", "", true},
		{"穿过条件节点", "switch", true},
		{"包容分支是边界", "inclusive", false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			key := "wt_reject_prev_" + string(rune('a'+i))
			env.deployApproveWaitProcess(key, tc.gateway, "toPrev")
			instanceID, bTaskID := env.startApproveWaitInstance(key)

			env.rejectAs(bTaskID, "b_user", "退回重审")

			// 驳回是异步驱动的，等预期落点出现，再否定另一个落点
			if tc.backToA {
				require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "a_user")) == 1 },
					3*time.Second, 20*time.Millisecond, "驳回后应回到 A 重审")
			} else {
				row := env.inFlightWaitRow(instanceID)
				require.Equal(t, string(enums.TaskStatusActive), row.Status, "退回等待节点后应重新建行")
			}
			require.Never(t, func() bool { return len(env.activeTasksFor(instanceID, "b_user")) > 0 },
				settleWindow, 20*time.Millisecond, "驳回后 B 不应立刻拿回待办")
			require.Equal(t, tc.backToA, len(env.activeTasksFor(instanceID, "a_user")) == 1,
				"驳回落点：回到 A 或停在等待节点")
			status := env.instanceStatus(instanceID)
			require.NotEqual(t, string(enums.InstanceStatusTerminated), status, "驳回不应终止实例")
			require.NotEqual(t, string(enums.InstanceStatusCompleted), status, "驳回不应完结实例")
			require.Equal(t, int64(1), env.voidedWaitRowCount(instanceID), "上一轮等待行应作废归档")

			if !tc.backToA {
				// 已停在等待节点，A 不再重审；唤醒后走第二轮
				require.NoError(t, env.signalAs("starter", false, e2eTenantID, instanceID, "go_live", nil))
				require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "b_user")) > 0 },
					3*time.Second, 20*time.Millisecond, "新一轮唤醒后 B 应拿到待办")
				env.approveAs(env.activeTasksFor(instanceID, "b_user")[0].ID, "b_user", "b 同意")
				require.Eventually(t, func() bool {
					return env.instanceStatus(instanceID) == string(enums.InstanceStatusCompleted)
				}, 3*time.Second, 20*time.Millisecond, "B 通过后流程应完结")
				return
			}
			requireRewaitingAfterA(t, env, instanceID)
		})
	}
}

// B 退回到 A 越过等待节点：A 重审通过后重新等待。
func TestE2E_WaitTask_ReturnOverWaitNodeRewaits(t *testing.T) {
	env := newE2EEnv(t)
	env.deployApproveWaitProcess("wt_return_wait", "", "")
	instanceID, bTaskID := env.startApproveWaitInstance("wt_return_wait")

	require.NoError(t, env.engine.GetTaskService().Return(env.userCtxAs("b_user"),
		service.Actor{UserID: "b_user", TenantID: e2eTenantID}, bTaskID, "task_a", "材料不齐", nil))

	requireRewaitingAfterA(t, env, instanceID)
}

// B 驳回到发起人、发起人重新提交：整条链重走，等待节点重新建行。
func TestE2E_WaitTask_RejectToStarterRewaits(t *testing.T) {
	env := newE2EEnv(t)
	env.deployApproveWaitProcess("wt_reject_starter", "", "toStarter")
	instanceID, bTaskID := env.startApproveWaitInstance("wt_reject_starter")

	env.rejectAs(bTaskID, "b_user", "退回发起人")
	starterTask := waitStarterResubmitTask(env, instanceID, "starter")
	require.NoError(t, env.resubmitAs(starterTask.ID, "starter", "已修改", nil))

	requireRewaitingAfterA(t, env, instanceID)
}

// 挂起冻结等待行，激活恢复为挂起前的 active（不是待认领的 pending），唤醒照常可用。
func TestE2E_WaitTask_SuspendActivateKeepsActive(t *testing.T) {
	env := newE2EEnv(t)
	env.deployApproveWaitProcess("wt_suspend", "", "")
	instanceID := env.startInstanceWithVars("wt_suspend", "starter", map[string]interface{}{"amount": 500})
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "a_user")) > 0 },
		3*time.Second, 20*time.Millisecond, "A 应出现待办")
	env.approveAs(env.activeTasksFor(instanceID, "a_user")[0].ID, "a_user", "a 同意")
	before := env.inFlightWaitRow(instanceID)
	require.Equal(t, string(enums.TaskStatusActive), before.Status)

	require.NoError(t, env.engine.GetRuntimeService().SuspendProcessInstance(
		env.userCtx("starter"), service.Actor{UserID: "starter", TenantID: e2eTenantID}, instanceID))
	require.Eventually(t, func() bool { return env.waitRowStatus(instanceID) == string(enums.TaskStatusSuspended) },
		3*time.Second, 20*time.Millisecond, "挂起后等待行应冻结")

	require.NoError(t, env.engine.GetRuntimeService().ActivateProcessInstance(
		env.userCtx("starter"), service.Actor{UserID: "starter", TenantID: e2eTenantID}, instanceID))
	require.Eventually(t, func() bool { return env.waitRowStatus(instanceID) != string(enums.TaskStatusSuspended) },
		3*time.Second, 20*time.Millisecond, "激活后等待行应解冻")
	require.Equal(t, string(enums.TaskStatusActive), env.waitRowStatus(instanceID), "激活应恢复挂起前的状态")

	require.NoError(t, env.signalAs("starter", false, e2eTenantID, instanceID, "go_live", nil))
	require.Eventually(t, func() bool { return len(env.activeTasksFor(instanceID, "b_user")) > 0 },
		3*time.Second, 20*time.Millisecond, "激活后唤醒应到 B")
}

// waitRowStatus 实例上等待行的状态，取最近一条。
func (e *e2eTestEnv) waitRowStatus(instanceID string) string {
	e.t.Helper()
	var status string
	require.NoError(e.t, e.db.Raw(
		"SELECT status FROM wf_task WHERE process_instance_id = ? AND task_type = ? ORDER BY created_at DESC LIMIT 1",
		instanceID, "waitTask").Scan(&status).Error)
	return status
}
