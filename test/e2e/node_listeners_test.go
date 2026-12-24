package e2e

// DSL 节点监听器 e2e：userTask 节点 additionalInfo.listeners 配置
// enter/leave 监听器，调用 components.Services 里已注册的服务函数。
// 约束：enter 在节点任务创建后触发、leave 在该节点全部任务完成后触发且
// 先于路由；未注册函数名部署期拦截；监听器失败只记日志不阻断流转。

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// listenerCall 监听器函数的一次调用记录。
type listenerCall struct {
	Function   string
	Event      string
	NodeID     string
	InstanceID string
}

// listenerRecorder 记录监听器函数调用（共享引擎下按函数名区分用例）。
type listenerRecorder struct {
	mu    sync.Mutex
	calls []listenerCall
}

func (r *listenerRecorder) record(call listenerCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *listenerRecorder) snapshot() []listenerCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]listenerCall(nil), r.calls...)
}

// registerListenerFunc 注册一个监听函数到服务函数注册表，返回记录器；
// 函数调用 ctx.TellSuccess 走路由护栏（引擎侧只记日志），不会推进主流程。
func registerListenerFunc(t *testing.T, name string, boom, tellFailure bool) *listenerRecorder {
	t.Helper()
	rec := &listenerRecorder{}
	components.Services.Register(components.ServiceFuncDef{Name: name, Label: name}, func(ctx types.RuleContext, msg types.RuleMsg) {
		instanceID := ""
		if msg.Metadata != nil {
			instanceID = msg.Metadata.GetValue(constants.KeyInstanceID)
		}
		rec.record(listenerCall{Function: name, NodeID: ctx.GetSelfId(), InstanceID: instanceID})
		switch {
		case boom:
			panic("listener exploded")
		case tellFailure:
			ctx.TellFailure(msg, assert.AnError)
		}
	})
	t.Cleanup(func() { components.Services.Unregister(name) })
	return rec
}

// countBy 统计记录里某函数名的调用次数。
func countBy(rec *listenerRecorder, fn string) int {
	n := 0
	for _, c := range rec.snapshot() {
		if c.Function == fn {
			n++
		}
	}
	return n
}

// deployListenerProcess 部署单 userTask 节点流程，节点带 additionalInfo.listeners。
func (e *e2eTestEnv) deployListenerProcess(processKey string, listeners []map[string]interface{}) {
	e.t.Helper()
	node := map[string]interface{}{
		"id":   "approval_node",
		"type": "userTask",
		"name": "listener node",
		"configuration": map[string]interface{}{
			"approver":    map[string]interface{}{"type": "user", "userIds": []string{"listener_user"}},
			"approveMode": "single",
		},
	}
	if listeners != nil {
		node["additionalInfo"] = map[string]interface{}{"listeners": listeners}
	}
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": processKey, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				node,
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "approval_node", "toId": "end", "type": "Success"},
				{"fromId": "approval_node", "toId": "end", "type": "Failure"},
			},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	_, err = e.engine.GetProcessService().Deploy(e.userCtx("admin"), service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
		ProcessKey:     processKey,
		Name:           processKey,
		DefinitionJSON: string(raw),
		Status:         string(enums.ProcessStatusActive),
		TenantID:       e2eTenantID,
		CreatedBy:      "admin",
	}, true)
	require.NoError(e.t, err, "deploy listener process")
}

// tryDeployListenerProcess 尝试部署，返回错误供用例断言拦截文案。
func (e *e2eTestEnv) tryDeployListenerProcess(processKey string, listeners []map[string]interface{}) error {
	e.t.Helper()
	node := map[string]interface{}{
		"id":   "approval_node",
		"type": "userTask",
		"name": "listener node",
		"configuration": map[string]interface{}{
			"approver":    map[string]interface{}{"type": "user", "userIds": []string{"listener_user"}},
			"approveMode": "single",
		},
		"additionalInfo": map[string]interface{}{"listeners": listeners},
	}
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": processKey, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				node,
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "approval_node", "toId": "end", "type": "Success"},
				{"fromId": "approval_node", "toId": "end", "type": "Failure"},
			},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	_, err = e.engine.GetProcessService().Deploy(e.userCtx("admin"), service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
		ProcessKey:     processKey,
		Name:           processKey,
		DefinitionJSON: string(raw),
		Status:         string(enums.ProcessStatusActive),
		TenantID:       e2eTenantID,
		CreatedBy:      "admin",
	}, true)
	return err
}

// TestE2E_NodeListeners_EnterLeaveOrderAndParams enter 在任务创建后触发、leave 在
// 全部任务完成后且先于路由触发；各自恰好一次，携带节点 ID 与实例 ID。
func TestE2E_NodeListeners_EnterLeaveOrderAndParams(t *testing.T) {
	env := newE2EEnv(t)
	enterRec := registerListenerFunc(t, "nl_enter_order", false, false)
	leaveRec := registerListenerFunc(t, "nl_leave_order", false, false)
	env.deployListenerProcess("nl_order", []map[string]interface{}{
		{"event": "enter", "function": "nl_enter_order"},
		{"event": "leave", "function": "nl_leave_order"},
	})

	instID := env.startInstance("nl_order", "nl_starter")

	// enter 在任务创建后触发，此时实例尚未完成
	waitSoleActiveTask(t, env, instID, "listener_user")
	require.Eventually(t, func() bool {
		return countBy(enterRec, "nl_enter_order") == 1
	}, 2*time.Second, 20*time.Millisecond, "enter 监听器应在任务创建后触发")
	assert.Equal(t, 0, countBy(leaveRec, "nl_leave_order"), "leave 不得在任务完成前触发")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	enterCalls := enterRec.snapshot()
	assert.Equal(t, "approval_node", enterCalls[0].NodeID, "enter 携带节点 ID")
	assert.Equal(t, instID, enterCalls[0].InstanceID, "enter 携带实例 ID")

	// 审批完成后 leave 触发，先于实例路由到 end
	env.approveAs(env.activeTasksFor(instID, "listener_user")[0].ID, "listener_user", "同意")
	require.Eventually(t, func() bool {
		return countBy(leaveRec, "nl_leave_order") == 1
	}, 2*time.Second, 20*time.Millisecond, "leave 监听器应在节点全部任务完成后触发")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))

	leaveCalls := leaveRec.snapshot()
	assert.Equal(t, "approval_node", leaveCalls[0].NodeID)
	assert.Equal(t, instID, leaveCalls[0].InstanceID)

	// 顺序：enter 先于 leave；各只触发一次
	all := append(append([]listenerCall(nil), enterCalls...), leaveCalls...)
	var enterIdx, leaveIdx int
	for i, c := range all {
		if c.Function == "nl_enter_order" {
			enterIdx = i
		}
		if c.Function == "nl_leave_order" {
			leaveIdx = i
		}
	}
	assert.Less(t, enterIdx, leaveIdx, "enter 必须先于 leave")
	assert.Equal(t, 1, countBy(enterRec, "nl_enter_order"), "enter 只触发一次")
	assert.Equal(t, 1, countBy(leaveRec, "nl_leave_order"), "leave 只触发一次")
}

// TestE2E_NodeListeners_UnregisteredFunctionBlockedAtDeploy 未注册的监听函数名
// 部署期拦截，错误定位到节点与函数名。
func TestE2E_NodeListeners_UnregisteredFunctionBlockedAtDeploy(t *testing.T) {
	env := newE2EEnv(t)
	registerListenerFunc(t, "nl_leave_valid", false, false)
	err := env.tryDeployListenerProcess("nl_missing", []map[string]interface{}{
		{"event": "enter", "function": "nl_missing_fn"},
	})
	require.Error(t, err, "未注册的监听函数名必须在部署期拦截")
	assert.Contains(t, err.Error(), "approval_node", "错误应定位到节点")
	assert.Contains(t, err.Error(), "nl_missing_fn", "错误应定位到函数名")

	// 合法配置不受影响
	env.deployListenerProcess("nl_ok", []map[string]interface{}{
		{"event": "leave", "function": "nl_leave_valid"},
	})
}

// TestE2E_NodeListeners_FailuresDoNotBlockFlow 监听器 panic 与路由调用（TellFailure）
// 都只记日志：enter 崩掉任务照建，leave 崩掉/乱路由实例照常推进完成，end 只跑一次。
func TestE2E_NodeListeners_FailuresDoNotBlockFlow(t *testing.T) {
	env := newE2EEnv(t)
	boomRec := registerListenerFunc(t, "nl_boom_enter", true, false)
	tfRec := registerListenerFunc(t, "nl_tellfailure_leave", false, true)
	env.deployListenerProcess("nl_boom", []map[string]interface{}{
		{"event": "enter", "function": "nl_boom_enter"},
		{"event": "leave", "function": "nl_tellfailure_leave"},
	})

	instID := env.startInstance("nl_boom", "nl_starter")

	// enter panic 不阻断：任务照常建出，实例等待审批
	task := waitSoleActiveTask(t, env, instID, "listener_user")
	require.Eventually(t, func() bool {
		return countBy(boomRec, "nl_boom_enter") == 1
	}, 2*time.Second, 20*time.Millisecond, "监听器被调用过（panic 被引擎吞掉）")
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(instID))

	// leave 调 TellFailure 不阻断：路由护栏吞掉，实例照常完成
	env.approveAs(task.ID, "listener_user", "同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
	require.Eventually(t, func() bool {
		return countBy(tfRec, "nl_tellfailure_leave") == 1
	}, 2*time.Second, 20*time.Millisecond)

	// leave 监听器乱调 TellFailure 不得把消息路由进 Failure 分支造成 end 重复执行
	var endCount int64
	require.NoError(t, env.db.Raw(
		"SELECT COUNT(*) FROM wf_hi_task WHERE process_instance_id = ? AND task_type = 'end'",
		instID).Scan(&endCount).Error)
	assert.Equal(t, int64(1), endCount, "end 节点应只执行一次（监听器的 Tell* 不进主流程路由）")
}
