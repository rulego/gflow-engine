/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package e2e

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// waitStarterResubmitTask 等 starter 名下的「待修改」任务落库并返回。
func waitStarterResubmitTask(env *e2eTestEnv, instanceID, starter string) *model.WfTask {
	var task *model.WfTask
	require.Eventually(env.t, func() bool {
		tasks := env.activeTasksFor(instanceID, starter)
		if len(tasks) != 1 || !service.IsStarterResubmitTask(tasks[0]) {
			return false
		}
		task = tasks[0]
		return true
	}, 5*time.Second, 50*time.Millisecond, "发起人应收到一张待修改任务")
	return task
}

func (e *e2eTestEnv) resubmitAs(taskID, userID, comment string, vars map[string]interface{}) error {
	return e.engine.GetTaskService().ResubmitReturned(e.userCtxAs(userID), comboActor(userID), taskID, comment, vars)
}

func (e *e2eTestEnv) abandonAs(taskID, userID, reason string) error {
	return e.engine.GetTaskService().AbandonReturned(e.userCtxAs(userID), comboActor(userID), taskID, reason)
}

func (e *e2eTestEnv) detailAs(userID, instanceID string) (*dto.InstanceDetailResponse, error) {
	return e.engine.GetRuntimeService().GetProcessInstanceDetail(e.userCtxAs(userID), comboActor(userID), instanceID)
}

func (e *e2eTestEnv) historyTask(taskID string) *model.WfTask {
	var row model.WfTask
	require.NoError(e.t, e.db.Raw("SELECT * FROM wf_hi_task WHERE id = ?", taskID).Scan(&row).Error)
	return &row
}

func findExecution(execs []dto.ExecutionInfo, taskID string) *dto.ExecutionInfo {
	for i := range execs {
		if execs[i].TaskID == taskID {
			return &execs[i]
		}
	}
	return nil
}

func executionCount(execs []dto.ExecutionInfo, taskType string) int {
	n := 0
	for i := range execs {
		if execs[i].TaskType == taskType {
			n++
		}
	}
	return n
}

func hasPermission(detail *dto.InstanceDetailResponse, key string) bool {
	allowed, _ := detail.ActionPermissions[key].(bool)
	return allowed
}

// deployReturnToStarterProcess 部署「发起、A、B、结束」四步流程，B 的驳回策略为退回发起人，
// 表单含金额、事由两个字段。
func deployReturnToStarterProcess(env *e2eTestEnv, key string) {
	form := map[string]interface{}{
		"title":  "报销单",
		"config": map[string]interface{}{},
		"fields": []map[string]interface{}{
			{"id": "f_amount", "type": "number", "label": "金额", "field": "amount", "span": 24},
			{"id": "f_reason", "type": "textarea", "label": "事由", "field": "reason", "span": 24},
		},
	}
	def := comboLinearDef(key, []map[string]interface{}{
		comboStart(),
		comboUserTask("node_a", []string{"user_a"}, nil),
		comboUserTask("node_b", []string{"user_b"}, map[string]interface{}{
			"reject": map[string]interface{}{"strategy": "toStarter"},
		}),
	}, map[string]interface{}{"additionalInfo": map[string]interface{}{"form": form}})
	comboDeploy(env, key, def)
}

// returnToStarter 以金额 1000 发起，A 通过、B 驳回，返回实例与发起人的待修改任务。
func returnToStarter(env *e2eTestEnv, key string) (string, *model.WfTask) {
	inst := env.startInstanceWithVars(key, "starter", map[string]interface{}{"amount": 1000, "reason": "差旅"})
	a := comboWaitTasks(env, inst, "user_a", 1)
	env.approveAs(a[0].ID, "user_a", "同意")
	b := comboWaitTasks(env, inst, "user_b", 1)
	env.rejectAs(b[0].ID, "user_b", "金额超标，请修改")
	return inst, waitStarterResubmitTask(env, inst, "starter")
}

// 审批人驳回退回发起人后，流程停在发起人的待修改任务上：发起人改完重新提交，
// 审批节点才重新出任务并带着修改后的表单；全程可以走完。
func TestE2E_ReturnToStarter_StopsUntilStarterResubmits(t *testing.T) {
	env := newE2EEnv(t)
	key := "e2e_starter_resubmit"
	e2eEvents.reset()
	deployReturnToStarterProcess(env, key)
	inst, starterTask := returnToStarter(env, key)

	// 流程停在发起人：两个审批节点都没有在办任务，实例仍在运行
	assert.Equal(t, "start", starterTask.TaskDefKey, "待修改任务挂在开始节点上")
	assert.Equal(t, "发起人", starterTask.Name)
	assert.Equal(t, constants.TaskTypeUserTask, starterTask.TaskType)
	require.NotNil(t, starterTask.Assignee)
	assert.Equal(t, "starter", *starterTask.Assignee)
	assert.Equal(t, string(enums.InstanceStatusActive), env.instanceStatus(inst))
	assert.Empty(t, env.activeTasksFor(inst, "user_a"), "发起人重新提交前 A 不得出任务")
	assert.Empty(t, env.activeTasksFor(inst, "user_b"))
	assert.Equal(t, "金额超标，请修改", comboVarsOf(env, starterTask)[constants.VarsStarterResubmit], "退回原因是审批人的驳回意见")

	// 发起人的待办列表出现该单，并收到带退回原因的待办事件
	env.waitTodoContains("starter", inst)
	var assigned *service.TaskEvent
	for _, evt := range e2eEvents.waitFor(t, service.TaskEventAssigned, 3*time.Second) {
		if evt.TaskID == starterTask.ID {
			assigned = &evt
		}
	}
	require.NotNil(t, assigned, "发起人应收到待办事件")
	assert.Equal(t, []string{"starter"}, assigned.ToUsers)
	assert.Equal(t, "金额超标，请修改", assigned.Reason)

	// 发起人视角：只有重新提交与放弃，没有审批动作，撤回、催办、暂停也不开放
	detail, err := env.detailAs("starter", inst)
	require.NoError(t, err)
	assert.True(t, hasPermission(detail, "starterResubmit"))
	assert.True(t, hasPermission(detail, "starterAbandon"))
	for _, k := range []string{"approve", "reject", "withdraw", "urge", "suspend", "unclaim", "addComment", "recall", "proxyAudit"} {
		assert.False(t, hasPermission(detail, k), "发起人不应有 %s 动作", k)
	}
	assert.Equal(t, starterTask.ID, detail.CurrentUserActivityTask.TaskID)
	assert.Equal(t, "金额超标，请修改", detail.CurrentUserActivityTask.ReturnReason)
	assert.NotContains(t, detail.Variables, constants.VarsStarterResubmit, "退回标记不进表单变量")
	assert.Equal(t, float64(1000), detail.Variables["amount"], "详情回显退回时刻的表单")
	row := findExecution(detail.Executions, starterTask.ID)
	require.NotNil(t, row)
	assert.True(t, row.StarterResubmit)
	assert.Equal(t, "金额超标，请修改", row.ReturnReason)
	assert.Equal(t, string(enums.TaskStatusActive), row.Status)

	// 审批人视角：读得到单据，但没有可办理的任务
	detailA, err := env.detailAs("user_a", inst)
	require.NoError(t, err)
	assert.Empty(t, detailA.CurrentUserActivityTask.TaskID)
	assert.False(t, hasPermission(detailA, "approve"))

	// 写入口守卫：待修改任务不能被当成审批票办结，不能代审；停在发起人的实例不能重驱
	admin := service.Actor{UserID: "admin", UserName: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}
	require.Error(t, env.engine.GetTaskService().Approve(env.userCtxAs("starter"), comboActor("starter"), starterTask.ID, "直接通过", nil),
		"待修改任务不能通过审批入口办结")
	require.Error(t, env.engine.GetTaskService().ProxyAudit(env.userCtxAs("admin"), admin, starterTask.ID, true, "代审", nil),
		"待修改任务不能代审")
	require.Error(t, env.engine.GetRuntimeService().ReDriveProcessInstance(env.userCtxAs("admin"), admin, inst),
		"停在发起人的实例不能重驱")
	require.ErrorIs(t, env.resubmitAs(starterTask.ID, "user_a", "越权提交", nil), service.ErrPermissionDenied,
		"非办理人不能重新提交")
	assert.Equal(t, string(enums.TaskStatusActive), env.taskByID(starterTask.ID).Status, "被拒的请求不得改动任务")

	// 发起人下调金额后重新提交：审批节点重新出任务，带的是修改后的表单
	require.NoError(t, env.resubmitAs(starterTask.ID, "starter", "已下调金额", map[string]interface{}{
		"amount":                      800,
		constants.VarsStarterResubmit: "伪造",
		constants.VarsProxyOperator:   "伪造人",
	}))
	a2 := comboWaitTasks(env, inst, "user_a", 1)
	assert.Empty(t, env.activeTasksFor(inst, "starter"))
	aVars := comboVarsOf(env, a2[0])
	assert.Equal(t, float64(800), aVars["amount"], "审批人看到修改后的金额")
	assert.Equal(t, "差旅", aVars["reason"], "未修改的字段保留")
	assert.NotContains(t, aVars, constants.VarsStarterResubmit, "退回标记不随续流下传")
	assert.NotContains(t, aVars, constants.VarsProxyOperator, "提交里夹带的引擎保留键被剥离")
	assert.Equal(t, float64(800), comboInstanceVars(env, inst)["amount"], "实例变量同步为修改后的值")
	require.Error(t, env.resubmitAs(starterTask.ID, "starter", "重复提交", nil), "已重新提交的任务不能再次提交")

	// 开始节点重走会再留一行标记：时间线只列首次提交那一行，由「已重新提交」行表达第二次提交
	detail, err = env.detailAs("starter", inst)
	require.NoError(t, err)
	assert.Equal(t, 1, executionCount(detail.Executions, constants.TaskTypeStartTask))
	row = findExecution(detail.Executions, starterTask.ID)
	require.NotNil(t, row, "已重新提交的行仍在时间线上")
	assert.Equal(t, string(enums.TaskStatusCompleted), row.Status)
	require.NotNil(t, row.EndReason)
	assert.Equal(t, string(enums.EndReasonResubmitted), *row.EndReason)
	require.NotNil(t, row.Comment)
	assert.Equal(t, "已下调金额", *row.Comment)
	assert.True(t, row.FormModified, "发起人改过表单的行带修改标记")
	assert.Equal(t, 1, row.FormChangedCount)
	assert.False(t, hasPermission(detail, "starterResubmit"), "重新提交后入口消失")

	// 审批继续：A 的前一份表单快照是「已重新提交」那一行，不是被隐藏的标记行
	env.approveAs(a2[0].ID, "user_a", "修改后同意")
	b2 := comboWaitTasks(env, inst, "user_b", 1)
	env.approveAs(b2[0].ID, "user_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
	detail, err = env.detailAs("starter", inst)
	require.NoError(t, err)
	a2Row := findExecution(detail.Executions, a2[0].ID)
	require.NotNil(t, a2Row)
	assert.Equal(t, starterTask.ID, a2Row.FormPrevTaskID)
	assert.False(t, a2Row.FormModified, "审批人未改表单")
	assert.Equal(t, 1, executionCount(detail.Executions, constants.TaskTypeStartTask))
}

// 发起人放弃修改：任务按放弃完结，实例按撤回口径终止，单据进「已撤回」桶。
func TestE2E_ReturnToStarter_AbandonEndsAsWithdrawn(t *testing.T) {
	env := newE2EEnv(t)
	key := "e2e_starter_abandon"
	deployReturnToStarterProcess(env, key)
	inst, starterTask := returnToStarter(env, key)

	require.NoError(t, env.abandonAs(starterTask.ID, "starter", "不再修改"))
	comboWaitStatus(env, inst, string(enums.InstanceStatusTerminated))
	assert.Equal(t, constants.EndReasonPrefixWithdrawn+"：放弃修改", comboEndReason(env, inst))
	assert.Empty(t, env.activeTasksFor(inst, ""))

	archived := env.historyTask(starterTask.ID)
	assert.Equal(t, string(enums.TaskStatusWithdrawn), archived.Status)
	require.NotNil(t, archived.EndReason)
	assert.Equal(t, string(enums.EndReasonAbandoned), *archived.EndReason)
	require.NotNil(t, archived.Comment)
	assert.Equal(t, "不再修改", *archived.Comment)

	detail, err := env.detailAs("starter", inst)
	require.NoError(t, err)
	assert.False(t, hasPermission(detail, "starterResubmit"))
	assert.False(t, hasPermission(detail, "starterAbandon"))
	row := findExecution(detail.Executions, starterTask.ID)
	require.NotNil(t, row)
	assert.True(t, row.StarterResubmit)
	assert.Equal(t, string(enums.TaskStatusWithdrawn), row.Status)

	list, total, err := env.engine.GetRuntimeService().GetMyApplicationsProcessInstanceList(
		env.userCtx("starter"), comboActor("starter"), 1, 20, "", "", false, "withdrawn")
	require.NoError(t, err)
	assert.Equal(t, int64(1), total, "放弃的单据计入已撤回桶")
	assert.Equal(t, inst, list[0].ID)

	require.Error(t, env.abandonAs(starterTask.ID, "starter", "再次放弃"), "已放弃的任务不能再次操作")
	require.Error(t, env.resubmitAs(starterTask.ID, "starter", "放弃后提交", nil), "已放弃的任务不能重新提交")
}

// 重新提交与放弃的写入口校验：只认在办的待修改任务，实例挂起期间不能提交，
// 恢复后可以继续。
func TestE2E_ReturnToStarter_ResubmitGuards(t *testing.T) {
	env := newE2EEnv(t)
	key := "e2e_starter_resubmit_guards"
	deployReturnToStarterProcess(env, key)

	inst := env.startInstanceWithVars(key, "starter", map[string]interface{}{"amount": 1000})
	normal := comboWaitTasks(env, inst, "user_a", 1)[0]
	require.Error(t, env.resubmitAs(normal.ID, "user_a", "不是待修改任务", nil), "普通审批任务不能走重新提交")
	require.Error(t, env.abandonAs(normal.ID, "user_a", "不是待修改任务"), "普通审批任务不能走放弃")

	env.approveAs(normal.ID, "user_a", "同意")
	b := comboWaitTasks(env, inst, "user_b", 1)
	env.rejectAs(b[0].ID, "user_b", "请修改")
	starterTask := waitStarterResubmitTask(env, inst, "starter")

	// 待修改任务不是审批票：转办、委派、回退都不开放，办理人只有重新提交、放弃两个出口
	starter := comboActor("starter")
	require.Error(t, env.engine.GetTaskService().Transfer(env.userCtxAs("starter"), starter, starterTask.ID, "user_a", "转办"),
		"待修改任务不能转办")
	require.Error(t, env.engine.GetTaskService().Delegate(env.userCtxAs("starter"), starter, starterTask.ID, "user_a", "委派"),
		"待修改任务不能委派")
	require.Error(t, env.engine.GetTaskService().Return(env.userCtxAs("starter"), starter, starterTask.ID, "node_a", "回退", nil),
		"待修改任务不能回退")
	detail, err := env.detailAs("starter", inst)
	require.NoError(t, err)
	for _, key := range []string{"transfer", "delegate", "return", "addSign", "reduceSign", "approve", "reject", "withdraw", "suspend", "urge"} {
		assert.False(t, hasPermission(detail, key), "待修改期间不下发 %s 权限位", key)
	}

	admin := service.Actor{UserID: "admin", UserName: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}
	require.NoError(t, env.engine.GetRuntimeService().SuspendProcessInstance(env.userCtxAs("admin"), admin, inst))
	require.Error(t, env.resubmitAs(starterTask.ID, "starter", "挂起中提交", nil), "实例挂起期间不能重新提交")
	require.Error(t, env.abandonAs(starterTask.ID, "starter", "挂起中放弃"), "实例挂起期间不能放弃")
	require.NoError(t, env.engine.GetRuntimeService().ActivateProcessInstance(env.userCtxAs("admin"), admin, inst))
	comboWaitTasks(env, inst, "starter", 1)
	require.NoError(t, env.resubmitAs(starterTask.ID, "starter", "恢复后提交", nil), "恢复后可以重新提交")
	comboWaitTasks(env, inst, "user_a", 1)
}

// 退回标记是引擎保留键：审批提交与任务变量接口都写不进去，普通审批票不会被认成待修改任务。
func TestE2E_ReturnToStarter_ReservedKeyCannotBeInjected(t *testing.T) {
	env := newE2EEnv(t)
	key := "e2e_starter_reserved"
	deployReturnToStarterProcess(env, key)
	inst := env.startInstanceWithVars(key, "starter", map[string]interface{}{"amount": 1000})
	a := comboWaitTasks(env, inst, "user_a", 1)[0]

	require.Error(t, env.engine.GetTaskService().SetTaskVariable(env.userCtxAs("user_a"), comboActor("user_a"), a.ID, constants.VarsStarterResubmit, "伪造"),
		"任务变量接口拒写退回标记")
	require.Error(t, env.engine.GetRuntimeService().SetProcessInstanceVariable(env.userCtxAs("starter"), comboActor("starter"), inst,
		constants.VarsStarterResubmit, "伪造"), "实例变量接口拒写退回标记，否则会随载荷预埋进下游审批任务")
	require.Error(t, env.engine.GetRuntimeService().SetProcessInstanceVariable(env.userCtxAs("starter"), comboActor("starter"), inst,
		constants.VarsAIRestartPrefix+"ai_node", 0), "实例变量接口拒写AI重走计数，否则可重置防循环闸或提前触发终止")
	require.NoError(t, env.engine.GetTaskService().Approve(env.userCtxAs("user_a"), comboActor("user_a"), a.ID, "同意",
		map[string]interface{}{constants.VarsStarterResubmit: "伪造"}))
	assert.False(t, service.IsStarterResubmitTask(env.taskByID(a.ID)), "审批通过的任务不因提交夹带而成为待修改任务")

	b := comboWaitTasks(env, inst, "user_b", 1)
	env.approveAs(b[0].ID, "user_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}

// 顺序签推进缓存同样只由引擎写入：重新提交夹带 _sequentialAssignees，不进入待修改
// 任务的归档快照，也不随续流变量带进下游审批任务。
func TestE2E_ReturnToStarter_SequentialCacheCannotBeInjected(t *testing.T) {
	env := newE2EEnv(t)
	key := "e2e_starter_seq_cache"
	deployReturnToStarterProcess(env, key)
	inst, starterTask := returnToStarter(env, key)

	require.NoError(t, env.resubmitAs(starterTask.ID, "starter", "已修改金额", map[string]interface{}{
		"amount":                         800,
		constants.KeySequentialAssignees: []interface{}{"user_a", "user_a", "user_a"},
	}))

	hiVars, err := service.ParseVariablesJSON(env.historyTask(starterTask.ID).Variables)
	require.NoError(t, err)
	assert.Equal(t, float64(800), hiVars["amount"], "表单修改照常合并")
	assert.NotContains(t, hiVars, constants.KeySequentialAssignees, "待修改任务的归档快照不带夹带的推进缓存")

	a := comboWaitTasks(env, inst, "user_a", 1)[0]
	aVars, err := service.ParseVariablesJSON(env.taskByID(a.ID).Variables)
	require.NoError(t, err)
	assert.Equal(t, float64(800), aVars["amount"], "续流带着修改后的表单")
	assert.NotContains(t, aVars, constants.KeySequentialAssignees, "续流变量不得把夹带的推进缓存带进下游任务")

	env.approveAs(a.ID, "user_a", "同意")
	b := comboWaitTasks(env, inst, "user_b", 1)
	env.approveAs(b[0].ID, "user_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
}
