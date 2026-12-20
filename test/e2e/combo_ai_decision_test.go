package e2e

// 场景 1：智能体裁决与拒绝策略。
//   - 裁决 PASS 放行到下一审批节点；REJECT 默认终止实例
//   - rejectStrategy=toStarter：退回发起节点重建任务、重走上限后终止、重走区域跨并行网关时降级终止
//   - 未配置 decision 为参考模式，输出恒放行
//   - AI 节点不支持 toPrev / toNode，部署期拒绝

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// comboChainToStarter 发起节点、审批、智能体（toStarter）、审批依次相连的流程定义。
func comboChainToStarter(key string) map[string]interface{} {
	return comboLinearDef(key, []map[string]interface{}{
		comboStart(),
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{
			"decision": map[string]interface{}{"rejectStrategy": "toStarter"},
		}),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil)
}

// comboWaitTaskOrTerminal 等待办人名下出现一条在办任务，或实例离开 active。
// 返回任务；实例已离开 active 时返回 nil。
func comboWaitTaskOrTerminal(env *e2eTestEnv, instanceID, assignee string) *model.WfTask {
	env.t.Helper()
	var found *model.WfTask
	require.Eventually(env.t, func() bool {
		if env.instanceStatus(instanceID) != string(enums.InstanceStatusActive) {
			return true
		}
		rows := env.activeTasksFor(instanceID, assignee)
		if len(rows) == 1 {
			found = rows[0]
			return true
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "办人 %s 应收到任务或实例应离开 active", assignee)
	return found
}

func TestE2E_Combo_AI_DecisionPass_ContinuesToNextApproval(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, nil)
	key := "combo_ai_pass"
	comboDeploy(env, key, comboLinearDef(key, []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{"decision": map[string]interface{}{}}),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil))

	inst := env.startInstanceWithVars(key, "combo_starter", map[string]interface{}{"amount": 100})
	comboWaitTasks(env, inst, "combo_u_a", 1)
	assert.Equal(t, 0, exec.callCount(), "前序审批未完成时不调用智能体")

	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意，金额合规")

	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount(), "裁决通过后到达下一审批节点，智能体调用一次")
	assert.Contains(t, exec.inputOf(1), "AI_DECISION", "输入应注入裁决协议")
	assert.Contains(t, exec.inputOf(1), "金额合规", "输入应带上前序审批意见")
	// 载荷是 JSON 套 JSON，内层表单的引号在载荷里是转义形态
	assert.Contains(t, exec.inputOf(1), `\"amount\":100`, "输入应带上表单数据")
	vars := comboVarsOf(env, b[0])
	require.Contains(t, vars, "_ai", "下一节点任务变量应保留智能体完整输出")
	assert.Contains(t, vars["_ai"], "AI_DECISION: PASS")

	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, "completed")
	assert.Equal(t, 1, exec.callCount(), "后续审批完成后不重复调用智能体")
}

func TestE2E_Combo_AI_DecisionRejectTerminate_EndsInstance(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "金额超过授权额度\nAI_DECISION: REJECT", nil
	})
	key := "combo_ai_reject_term"
	comboDeploy(env, key, comboLinearDef(key, []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{"decision": map[string]interface{}{}}),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Equal(t, 1, exec.callCount())
	assert.Empty(t, env.activeTasksFor(inst, ""), "终止后不应留下在办任务")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"), "拒绝后的下游审批节点不应出任务")
	assert.True(t, strings.HasPrefix(comboEndReason(env, inst), "AI拒绝"),
		"实例结束原因应标明 AI 拒绝，实际 %q", comboEndReason(env, inst))
}

func TestE2E_Combo_AI_RejectToStarter_ResubmitRestartsFromStarter(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		if call == 1 {
			return "材料不齐\nAI_DECISION: REJECT", nil
		}
		return "材料已补齐\nAI_DECISION: PASS", nil
	})
	key := "combo_ai_reject_starter"
	comboDeploy(env, key, comboChainToStarter(key))

	inst := env.startInstance(key, "combo_starter")
	a1 := comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(a1[0].ID, "combo_u_a", "首次提交")

	// 智能体拒绝退回发起人：流程停在发起人的待修改任务上，审批任务不重建，
	// 智能体命中输出缓存不重复调用；上一轮审批任务归档并带作废标记
	starterTask := waitStarterResubmitTask(env, inst, "combo_starter")
	assert.Equal(t, "材料不齐", comboVarsOf(env, starterTask)[constants.VarsStarterResubmit],
		"退回原因是去掉裁决标记行的智能体输出")
	assert.Equal(t, 1, exec.callCount(), "退回发起人不触发新的智能体调用")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst), "退回后实例保持 active")
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_a"), "发起人重新提交前审批任务不重建")
	assert.Empty(t, env.activeTasksFor(inst, "combo_u_b"), "退回后下游审批节点不应出任务")
	for _, r := range env.hiTaskEndReasons(inst, "node_a") {
		assert.True(t, strings.HasPrefix(r, "审批退回作废"), "上一轮审批任务归档应带作废标记，实际 %q", r)
	}

	// 发起人补充材料后重新提交：审批节点重走，智能体输入随之变化，重新调用并放行
	require.NoError(t, env.resubmitAs(starterTask.ID, "combo_starter", "已补充材料", nil))
	a2 := comboWaitTasks(env, inst, "combo_u_a", 1)
	assert.NotEqual(t, a1[0].ID, a2[0].ID, "重新提交后应重建审批任务")
	env.approveAs(a2[0].ID, "combo_u_a", "已补充材料")
	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 2, exec.callCount(), "退回后输入变化应重新调用智能体")
	assert.Contains(t, exec.inputOf(2), "已补充材料")

	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_RejectToStarter_StopsAfterRestartLimit(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "仍不符合要求\nAI_DECISION: REJECT", nil
	})
	key := "combo_ai_restarter_limit"
	comboDeploy(env, key, comboChainToStarter(key))

	inst := env.startInstance(key, "combo_starter")
	seen := map[string]bool{}
	resubmits := 0
	for round := 0; round < 10; round++ {
		task := comboWaitTaskOrTerminal(env, inst, "combo_u_a")
		if task == nil {
			break
		}
		seen[task.ID] = true
		env.approveAs(task.ID, "combo_u_a", "内容未变")

		// 未达上限：退回发起人，发起人不改内容原样重新提交，再次进入审批
		starterTask := comboWaitTaskOrTerminal(env, inst, "combo_starter")
		if starterTask == nil {
			break
		}
		resubmits++
		require.NoError(t, env.resubmitAs(starterTask.ID, "combo_starter", "内容未变", nil))
	}

	assert.Equal(t, string(enums.InstanceStatusTerminated), env.instanceStatus(inst),
		"持续拒绝时实例应在上限后终止")
	assert.Equal(t, 1+components.MaxToStarterRestarts, len(seen),
		"发起节点的审批任务总数应为首次加 %d 次重走", components.MaxToStarterRestarts)
	assert.Equal(t, components.MaxToStarterRestarts, resubmits, "发起人重新提交的次数等于退回次数")
	// 输入未变时复用缓存的智能体输出，不重复调用；上限内每次重走至多一次
	assert.LessOrEqual(t, exec.callCount(), components.MaxToStarterRestarts+1, "重走次数不应超过上限")
	assert.Contains(t, comboEndReason(env, inst), "终止流程")
	assert.Empty(t, env.activeTasksFor(inst, ""), "终止后不应留下在办任务")
	t.Logf("智能体调用 %d 次，审批任务 %d 个，重新提交 %d 次", exec.callCount(), len(seen), resubmits)
	for i := 1; i <= exec.callCount(); i++ {
		t.Logf("第 %d 次输入的表单数据含上一轮输出键 _ai: %v", i, strings.Contains(exec.inputOf(i), `\"_ai\":`))
	}
}

func TestE2E_Combo_AI_RejectToStarter_CrossesParallelGateway_Terminates(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "AI_DECISION: REJECT", nil
	})
	key := "combo_ai_restarter_fork"
	nodes := []map[string]interface{}{
		comboStart(),
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", map[string]interface{}{
			"decision": map[string]interface{}{"rejectStrategy": "toStarter"},
		}),
		gwFork,
		comboUserTask("branch_b", []string{"combo_u_b"}, nil),
		comboUserTask("branch_c", []string{"combo_u_c"}, nil),
		gwJoin("join", 2),
		comboEnd(),
	}
	conns := []map[string]interface{}{
		comboConn("start", "node_a", "Success"),
		comboConn("node_a", "ai_node", "Success"),
		comboConn("node_a", "end", "Failure"),
		comboConn("ai_node", "fork", "Success"),
		comboConn("ai_node", "end", "Failure"),
		comboConn("fork", "branch_b", "Success"),
		comboConn("fork", "branch_c", "Success"),
		comboConn("branch_b", "join", "Success"),
		comboConn("branch_b", "join", "Failure"),
		comboConn("branch_c", "join", "Success"),
		comboConn("branch_c", "join", "Failure"),
		comboConn("join", "end", "Success"),
	}
	comboDeploy(env, key, comboDef(key, nodes, conns, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	// 重走区域穿过并行网关：退回降级为终止，不重复派发分支
	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Equal(t, 1, exec.callCount())
	assert.Empty(t, env.activeTasksFor(inst, ""), "降级终止后不应留下在办任务")
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_b"))
	assert.Empty(t, activeTasksOfAssignee(env, "combo_u_c"))
}

func TestE2E_Combo_AI_ReferenceMode_AlwaysPasses(t *testing.T) {
	env := newE2EEnv(t)
	exec := comboUseFakeAI(t, func(call int, input string) (string, error) {
		return "AI_DECISION: REJECT", nil
	})
	key := "combo_ai_reference"
	comboDeploy(env, key, comboLinearDef(key, []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAI("ai_node", nil),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	assert.Equal(t, 1, exec.callCount())
	assert.NotContains(t, exec.inputOf(1), "AI_DECISION", "参考模式不注入裁决协议")

	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

func TestE2E_Combo_AI_UnsupportedRejectStrategy_RejectedAtDeploy(t *testing.T) {
	env := newE2EEnv(t)
	for _, strategy := range []string{"toPrev", "toNode"} {
		key := "combo_ai_bad_strategy_" + strategy
		def := comboLinearDef(key, []map[string]interface{}{
			comboUserTask("node_a", []string{"combo_u_a"}, nil),
			comboAI("ai_node", map[string]interface{}{
				"decision": map[string]interface{}{"rejectStrategy": strategy, "target": "node_a"},
			}),
			comboUserTask("node_b", []string{"combo_u_b"}, nil),
		}, nil)
		raw, err := json.Marshal(def)
		require.NoError(t, err)
		_, deployErr := env.engine.GetProcessService().Deploy(env.userCtx("admin"),
			service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
				ProcessKey: key, Name: key, DefinitionJSON: string(raw),
				Status: string(enums.ProcessStatusActive), TenantID: e2eTenantID, CreatedBy: "admin",
			}, true)
		assert.Error(t, deployErr, "AI 节点 rejectStrategy=%s 不受支持，部署应拒绝", strategy)
		if deployErr != nil {
			t.Logf("rejectStrategy=%s 部署报错: %v", strategy, deployErr)
		}
	}
}
