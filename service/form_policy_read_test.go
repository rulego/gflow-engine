package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// spiReadEngine 继承 secFixEngine（taskSvc/runtimeSvc）并补流程定义与策略。
type spiReadEngine struct {
	*secFixEngine
	proc     ProcessService
	policy   FormPolicy
	resolver FormSchemaResolver
}

func (e *spiReadEngine) GetProcessService() ProcessService     { return e.proc }
func (e *spiReadEngine) GetFormPolicy() FormPolicy             { return e.policy }
func (e *spiReadEngine) GetAttachmentPolicy() AttachmentPolicy { return NoopAttachmentPolicy{} }
func (e *spiReadEngine) GetFormPolicyMode() string             { return FormPolicyModeSPI }
func (e *spiReadEngine) GetFormSchemaResolver() FormSchemaResolver {
	return e.resolver
}

func detailPolicyDefinition() string {
	return `{
		"ruleChain": {
			"id": "rc-detail",
			"additionalInfo": {
				"form": {"fields": [
					{"id": "f_amount", "field": "amount", "type": "number"},
					{"id": "f_memo", "field": "memo", "type": "input"}
				]},
				"actionPermissions": {"withdraw": false, "urge": true, "recall": true, "recallWindowDays": 30}
			}
		},
		"metadata": {
			"nodes": [
				{"id": "start", "type": "startTask", "additionalInfo": {}},
				{"id": "prev", "type": "userTask", "additionalInfo": {}},
				{"id": "a", "type": "userTask", "additionalInfo": {
					"actionPermissions": {"transfer": false, "return": true, "rejectStrategy": "toStarter", "rejectTargetNode": "prev"},
					"formPermissions": {"f_amount": "r"}
				}},
				{"id": "cc1", "type": "ccTask", "additionalInfo": {
					"formPermissions": {"f_amount": "w", "f_memo": "h"}
				}}
			],
			"connections": []
		}
	}`
}

func TestGetProcessInstanceDetail_SPIPermissionsAndDiff(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-detail-spi"
	def := detailPolicyDefinition()
	now := time.Now()

	// 实例 + 任务：startTask 完成 → prev 节点完成（amount 有改）→ 当前节点 a 待办（yi）
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-detail-spi", ProcessID: procID, Name: "详情 SPI",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	mkTask := func(id, defKey, taskType, status, assignee, vars string, created, ended time.Time) {
		task := &model.WfTask{
			ID: id, ProcessInstanceID: secFixStrPtr("inst-detail-spi"), ProcessID: procID,
			TaskDefKey: defKey, Name: defKey, TaskType: taskType, Status: status,
			TenantID: "t1", CreatedBy: "system", CreatedAt: created,
			ApprovalType: string(enums.ApprovalTypeSingle), Variables: secFixStrPtr(vars),
		}
		if assignee != "" {
			task.Assignee = secFixStrPtr(assignee)
		}
		if !ended.IsZero() {
			task.EndedAt = &ended
			task.EndReason = secFixStrPtr("approved")
		}
		require.NoError(t, q.WfTask.Create(task))
	}
	mkTask("t0", "start", constants.TaskTypeStartTask, string(enums.TaskStatusCompleted), "starter",
		`{"amount":1,"memo":"x"}`, now.Add(-10*time.Minute), now.Add(-9*time.Minute))
	mkTask("t1", "prev", constants.TaskTypeUserTask, string(enums.TaskStatusCompleted), "yi",
		`{"amount":2,"memo":"x"}`, now.Add(-8*time.Minute), now.Add(-7*time.Minute))
	mkTask("t2", "a", constants.TaskTypeUserTask, string(enums.TaskStatusActive), "yi",
		`{"amount":2,"memo":"x"}`, now.Add(-6*time.Minute), time.Time{})
	// CC 历史行（ccuser 视角）
	require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
		ID: "hi-cc-spi", ProcessInstanceID: secFixStrPtr("inst-detail-spi"), ProcessID: procID,
		TaskDefKey: secFixStrPtr("cc1"), Name: "抄送", TaskType: constants.TaskTypeCCTask,
		Status: string(enums.TaskStatusCompleted), Assignee: secFixStrPtr("ccuser"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now.Add(-5 * time.Minute), EndedAt: &now,
	}))

	policy := &recordingFormPolicy{
		allowedFn: func(in FormPolicyInput) (map[string]bool, error) {
			if in.Action == "detail-starter" {
				return map[string]bool{"withdraw": false, "urge": true}, nil
			}
			return map[string]bool{"transfer": false, "return": true}, nil
		},
		readonlyFn: func(in FormPolicyInput) (map[string]FieldAccess, error) {
			switch in.Action {
			case "cc":
				return map[string]FieldAccess{"f_amount": FieldAccessWrite, "f_memo": FieldAccessHidden}, nil
			case "detail-resubmit":
				return map[string]FieldAccess{"f_amount": FieldAccessRead}, nil
			case "detail-starter":
				return map[string]FieldAccess{"f_amount": FieldAccessHidden}, nil
			default:
				return map[string]FieldAccess{"f_amount": FieldAccessWrite, "f_memo": FieldAccessRead}, nil
			}
		},
		diffFn: func(_ FormPolicyInput, prev, cur map[string]any) []FieldChange {
			var changes []FieldChange
			for k, v := range cur {
				if pv, ok := prev[k]; !ok || pv != v {
					changes = append(changes, FieldChange{Key: k, OldValue: prev[k], NewValue: v})
				}
			}
			return changes
		},
	}

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs

	// 1) 审批人 yi 视角
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-detail-spi")
	require.NoError(t, err)
	// formPermissions 来自 ReadonlyFields(Action=detail)
	require.Equal(t, map[string]string{"f_amount": "w", "f_memo": "r"}, resp.CurrentUserActivityTask.FormPermissions)
	// actionPermissions 来自 AllowedActions(Action=detail)：显式 false 不开放，显式 true 开放；
	// 非 bool 行为配置（legacy reject 策略）从原始节点配置补回，保持与 compat 详情同口径
	require.NotContains(t, resp.ActionPermissions, "transfer")
	require.Equal(t, true, resp.ActionPermissions["return"])
	require.Equal(t, "toStarter", resp.ActionPermissions["rejectStrategy"], "legacy rejectStrategy 不得因 SPI bool 归一面丢失")
	require.Equal(t, "prev", resp.ActionPermissions["rejectTargetNode"], "legacy rejectTargetNode 不得丢失")

	// 时间线 Modified 来自 DiffVariables（amount 1→2，计数 1）
	var prevExec *dto.ExecutionInfo
	for i := range resp.Executions {
		if resp.Executions[i].TaskID == "t1" {
			prevExec = &resp.Executions[i]
		}
	}
	require.NotNil(t, prevExec)
	require.True(t, prevExec.FormModified, "相邻快照存在差异应标记")
	require.Equal(t, 1, prevExec.FormChangedCount)

	// 2) 发起人视角：流程级 actionPermissions（withdraw=false, urge=true）；
	// detail-starter 只读表里值为 h 的键从 variables 剔除并随 starterFormPermissions 下发
	stCtx := SetUserToCtx(ctx, &Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"})
	respSt, err := rs.GetProcessInstanceDetail(stCtx, Actor{UserID: "starter", TenantID: "t1"}, "inst-detail-spi")
	require.NoError(t, err)
	require.NotContains(t, respSt.ActionPermissions, "withdraw", "流程级显式 false 必须禁用")
	require.Equal(t, true, respSt.ActionPermissions["urge"])
	require.NotContains(t, respSt.Variables, "amount", "detail-starter h 键从详情 variables 剔除")
	require.Equal(t, "x", respSt.Variables["memo"])
	require.Equal(t, map[string]string{"f_amount": "h"}, respSt.StarterFormPermissions)

	// 3) 抄送人视角：ReadonlyFields(Action=cc) 合并（w 归一 r）
	ccCtx := SetUserToCtx(ctx, &Actor{UserID: "ccuser", TenantID: "t1", UserName: "CC"})
	respCC, err := rs.GetProcessInstanceDetail(ccCtx, Actor{UserID: "ccuser", TenantID: "t1"}, "inst-detail-spi")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"f_amount": "r", "f_memo": "h"}, respCC.CCFormPermissions)

	// 4) 策略报错 fail-closed（详情返回错误）
	policy.readonlyFn = func(FormPolicyInput) (map[string]FieldAccess, error) {
		return nil, errors.New("policy down")
	}
	_, err = rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-detail-spi")
	require.Error(t, err)
	require.Contains(t, err.Error(), "policy down")
}

func TestGetProcessInstanceDetail_SPIDetailResubmitAction(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-detail-resubmit"
	def := detailPolicyDefinition()
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-resubmit-detail", ProcessID: procID, Name: "待修改", Status: string(enums.InstanceStatusActive),
		StartUserID: "starter", TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-resubmit-detail", ProcessInstanceID: secFixStrPtr("inst-resubmit-detail"), ProcessID: procID,
		TaskDefKey: "start", Name: "发起", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("starter"),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		Variables: secFixStrPtr(`{"_starterResubmit":"请修改","amount":1}`),
	}))
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) { return map[string]bool{}, nil },
		readonlyFn: func(in FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{"f_amount": FieldAccessRead}, nil
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	stCtx := SetUserToCtx(ctx, &Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"})
	resp, err := rs.GetProcessInstanceDetail(stCtx, Actor{UserID: "starter", TenantID: "t1"}, "inst-resubmit-detail")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"f_amount": "r"}, resp.CurrentUserActivityTask.FormPermissions)
	require.Contains(t, policy.actions, "detail-resubmit", "待修改任务以 Action=detail-resubmit 调 ReadonlyFields")
}

// TestGetProcessInstanceDetail_SPIRecallWindowUsesRawConfig 终态收回窗口必须继续读取
// 原始流程配置里的非 bool recallWindowDays（AllowedActions 只回传 bool 开关）：
// 配置 30 天时 10 天前的已完成实例应下发收回位；配置 5 天时不应下发。
func TestGetProcessInstanceDetail_SPIRecallWindowUsesRawConfig(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	mkDef := func(window int) string {
		return strings.Replace(detailPolicyDefinition(), `"recallWindowDays": 30`, `"recallWindowDays": `+jsonInt(window), 1)
	}
	defs := map[string]string{
		"proc-recall-spi-30": mkDef(30),
		"proc-recall-spi-5":  mkDef(5),
	}
	endedAt := time.Now().Add(-10 * 24 * time.Hour)
	seedHi := func(instID, procID string) {
		require.NoError(t, q.WfHiInstance.Create(&model.WfHiInstance{
			ID: instID, ProcessID: procID, Name: instID,
			Status: string(enums.InstanceStatusCompleted), StartUserID: "starter",
			TenantID: "t1", CreatedBy: "starter", CreatedAt: endedAt.Add(-time.Hour),
			EndedAt: &endedAt, EndReason: secFixStrPtr("approved"),
		}))
		require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
			ID: "task-" + instID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: secFixStrPtr("a"), Name: "a", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusCompleted), Assignee: secFixStrPtr("yi"),
			ApprovalType: string(enums.ApprovalTypeSingle), TenantID: "t1",
			CreatedBy: "system", CreatedAt: endedAt.Add(-10 * time.Minute), EndedAt: &endedAt,
			EndReason: secFixStrPtr("approved"),
		}))
	}
	seedHi("inst-recall-spi-30", "proc-recall-spi-30")
	seedHi("inst-recall-spi-5", "proc-recall-spi-5")

	policy := &recordingFormPolicy{
		allowedFn: func(in FormPolicyInput) (map[string]bool, error) {
			if in.Action == "detail-starter" {
				return map[string]bool{"recall": true}, nil
			}
			return map[string]bool{}, nil
		},
		readonlyFn: func(FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{}, nil
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: defs},
		policy:       policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})

	resp30, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-recall-spi-30")
	require.NoError(t, err)
	require.Equal(t, true, resp30.ActionPermissions["recall"], "30 天窗口内（已结束 10 天）应下发收回位")

	resp5, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-recall-spi-5")
	require.NoError(t, err)
	require.NotContains(t, resp5.ActionPermissions, "recall", "5 天窗口外（已结束 10 天）不得下发收回位")
}

func jsonInt(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// TestGetProcessInstanceDetail_SPIAllowedActionsErrorTolerated 详情展示口径与 compat 一致：
// AllowedActions 报错时回退原始 actionPermissions（保留合法 bool 的显式 false/true，而非
// 全部丢失成默认开放），畸形原始配置回退为空权限表；写路径门禁仍 fail-closed。
func TestGetProcessInstanceDetail_SPIAllowedActionsErrorTolerated(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-detail-bad-ap"
	def := detailPolicyDefinition()
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-detail-bad-ap", ProcessID: procID, Name: "bad ap", Status: string(enums.InstanceStatusActive),
		StartUserID: "starter", TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-bad-ap", ProcessInstanceID: secFixStrPtr("inst-detail-bad-ap"), ProcessID: procID,
		TaskDefKey: "a", Name: "a", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("yi"),
		ApprovalType: string(enums.ApprovalTypeSingle), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		Variables: secFixStrPtr(`{"amount":1,"memo":"x"}`),
	}))
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return nil, errors.New("actionPermissions has wrong type")
		},
		readonlyFn: func(FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{"f_amount": FieldAccessRead}, nil
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-detail-bad-ap")
	require.NoError(t, err)
	require.NotContains(t, resp.ActionPermissions, "transfer", "原始配置显式 false 仍应禁用")
	require.Equal(t, true, resp.ActionPermissions["return"], "策略报错回退原始配置时显式 true 必须保留")
	require.Equal(t, "toStarter", resp.ActionPermissions["rejectStrategy"], "回退原始配置同样保留非 bool 行为配置")
	require.Equal(t, map[string]string{"f_amount": "r"}, resp.CurrentUserActivityTask.FormPermissions)
}

// TestGetProcessInstanceDetail_SPINodeMissingSkipsReadonly 当前任务节点已从定义中
// 消失时，详情 SPI 不再给仅审批人字段补 w（与 compat 节点缺失返回空权限表一致）。
func TestGetProcessInstanceDetail_SPINodeMissingSkipsReadonly(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-detail-ghost-node"
	def := detailPolicyDefinition()
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-detail-ghost", ProcessID: procID, Name: "ghost", Status: string(enums.InstanceStatusActive),
		StartUserID: "starter", TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-ghost", ProcessInstanceID: secFixStrPtr("inst-detail-ghost"), ProcessID: procID,
		TaskDefKey: "ghost-node", Name: "ghost", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr("yi"),
		ApprovalType: string(enums.ApprovalTypeSingle), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		Variables: secFixStrPtr(`{"amount":1}`),
	}))
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) { return map[string]bool{}, nil },
		readonlyFn: func(FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{"f_amount": FieldAccessWrite}, nil
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-detail-ghost")
	require.NoError(t, err)
	require.Empty(t, resp.CurrentUserActivityTask.FormPermissions)
}

// countingSchemaResolver 记录模板 schema 解析次数，验证 SPI 路径按需解析/复用。
type countingSchemaResolver struct {
	raw   string
	ok    bool
	calls int
}

func (r *countingSchemaResolver) GetFormSchemaJSON(context.Context, string, string) (string, bool) {
	r.calls++
	return r.raw, r.ok
}

// TestGetProcessInstanceDetail_SPISchemaResolvedOnce 模板引用型表单详情只应解析一次 schema：
// starter/task/diff/cc 各策略输入必须复用同一份预计算字节，不得 N+1 查询 resolver。
func TestGetProcessInstanceDetail_SPISchemaResolvedOnce(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-detail-tpl"
	def := `{
		"ruleChain": {"id": "rc-tpl-detail", "additionalInfo": {"formKey": "tpl-detail"}},
		"metadata": {
			"nodes": [
				{"id": "start", "type": "startTask"},
				{"id": "u0", "type": "userTask", "additionalInfo": {}},
				{"id": "u1", "type": "userTask", "additionalInfo": {"actionPermissions": {"approve": true}}}
			],
			"connections": []
		}
	}`
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-detail-tpl", ProcessID: procID, Name: "tpl detail", Status: string(enums.InstanceStatusActive),
		StartUserID: "starter", TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	mk := func(id, defKey, taskType, status, assignee, vars string, created, ended time.Time) {
		task := &model.WfTask{
			ID: id, ProcessInstanceID: secFixStrPtr("inst-detail-tpl"), ProcessID: procID,
			TaskDefKey: defKey, Name: defKey, TaskType: taskType, Status: status,
			Assignee: secFixStrPtr(assignee), ApprovalType: string(enums.ApprovalTypeSingle),
			TenantID: "t1", CreatedBy: "system", CreatedAt: created, Variables: secFixStrPtr(vars),
		}
		if !ended.IsZero() {
			task.EndedAt = &ended
			task.EndReason = secFixStrPtr("approved")
		}
		require.NoError(t, q.WfTask.Create(task))
	}
	mk("t0", "start", constants.TaskTypeStartTask, string(enums.TaskStatusCompleted), "starter", `{"amount":1}`, now.Add(-4*time.Minute), now.Add(-3*time.Minute))
	mk("t1", "u0", constants.TaskTypeUserTask, string(enums.TaskStatusCompleted), "yi", `{"amount":2}`, now.Add(-2*time.Minute), now.Add(-time.Minute))
	mk("t2", "u1", constants.TaskTypeUserTask, string(enums.TaskStatusActive), "yi", `{"amount":2}`, now, time.Time{})

	resolver := &countingSchemaResolver{raw: `{"fields":[{"id":"f_amount","field":"amount","type":"number"}]}`, ok: true}
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) { return map[string]bool{"approve": true}, nil },
		readonlyFn: func(FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{"f_amount": FieldAccessRead}, nil
		},
		diffFn: func(_ FormPolicyInput, prev, cur map[string]any) []FieldChange {
			var changes []FieldChange
			for k, v := range cur {
				if pv, ok := prev[k]; !ok || pv != v {
					changes = append(changes, FieldChange{Key: k, OldValue: prev[k], NewValue: v})
				}
			}
			return changes
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	engine := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
		resolver:     resolver,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
	engine.runtimeSvc = rs
	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-detail-tpl")
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 1, resolver.calls, "详情模板 schema 只应解析一次（starter/task/diff 复用）")
}

// spiStartEngine 包装底层引擎并注入策略（发起入口用）。
type spiStartEngine struct {
	testEngineDouble
	policy   FormPolicy
	resolver FormSchemaResolver
}

func (e *spiStartEngine) GetFormPolicy() FormPolicy             { return e.policy }
func (e *spiStartEngine) GetAttachmentPolicy() AttachmentPolicy { return NoopAttachmentPolicy{} }
func (e *spiStartEngine) GetFormPolicyMode() string             { return FormPolicyModeSPI }
func (e *spiStartEngine) GetFormSchemaResolver() FormSchemaResolver {
	return e.resolver
}

func seedActiveProcessForStart(t *testing.T, db interface {
	Exec(string, ...interface{}) error
}, id, def string) {
	t.Helper()
	require.NoError(t, db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?, 'active', 't1', 'tester', 'main', '')`, id, id, id, def))
}

func TestStart_SPINormalizeFilterAndScope(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.idGenerator = DefaultIDGenerator
	const procID = "p_spi_start"
	def := `{"ruleChain":{"id":"spi_start","name":"spi_start","root":true,"additionalInfo":{"form":{"fields":[{"id":"f_amount","field":"amount","type":"number"}]},"actionPermissions":{"withdraw":true}}},"metadata":{"nodes":[],"connections":[]}}`
	require.NoError(t, db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?, 'active', 't1', 'tester', 'main', '')`, procID, "p_spi_start", "p_spi_start", def).Error)

	policy := &recordingFormPolicy{
		normalizeFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, bool) {
			if s, ok := vars["amount"].(string); ok && s == "1500" {
				out := map[string]any{}
				for k, v := range vars {
					out[k] = v
				}
				out["amount"] = 1500.0
				return out, true
			}
			return vars, false
		},
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, v := range vars {
				if k != "secret" {
					out[k] = v
				}
			}
			return out, nil, nil
		},
		startFn: func(in StartPolicyInput) error {
			// 发起范围策略查看流程配置与发起变量
			if in.TenantID != "t1" || in.Actor.UserID != "u1" || in.ProcessID != procID {
				return errors.New("bad start input")
			}
			if _, ok := in.ProcessConfig["actionPermissions"]; !ok {
				return errors.New("missing process config")
			}
			return nil
		},
	}
	rs.workflowEngine = &spiStartEngine{policy: policy}

	instID, err := rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, procID, "", map[string]interface{}{
		"amount": "1500", "secret": "drop-me", "other": "keep",
	}, WithDraft())
	require.NoError(t, err)
	require.NotEmpty(t, instID)

	inst, err := rs.instanceDAO.Get(context.Background(), instID)
	require.NoError(t, err)
	vars := parseTaskVariables(inst.Variables)
	require.EqualValues(t, 1500, vars["amount"], "NormalizeStartVariables 生效")
	require.NotContains(t, vars, "secret", "FilterVariables(Action=start) 剔除")
	require.Equal(t, "keep", vars["other"])
	require.Contains(t, policy.actions, "start")
	require.Contains(t, policy.actions, "start", "FilterVariables 也应以 start 调用")

	// CheckStartAllowed 拒绝（带哨兵）→ 原样返回 ErrPermissionDenied；不创建实例
	policy.startFn = func(StartPolicyInput) error { return ErrPermissionDenied }
	_, err = rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u2", TenantID: "t1"}, procID, "", nil, WithDraft())
	require.ErrorIs(t, err, ErrPermissionDenied)

	// 裸 error 被包成 ErrPermissionDenied
	policy.startFn = func(StartPolicyInput) error { return errors.New("blocked by host rule") }
	_, err = rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u3", TenantID: "t1"}, procID, "", nil, WithDraft())
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "blocked by host rule")

	// 允许 → 正常发起
	policy.startFn = nil
	_, err = rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u4", TenantID: "t1"}, procID, "", nil, WithDraft())
	require.NoError(t, err)
}

func TestPrepareStartVariablesWithPolicy_ResubmitAndErrors(t *testing.T) {
	ctx := context.Background()
	procDef := &model.WfProcess{ID: "p", TenantID: "t1", DefinitionJSON: detailPolicyDefinition()}
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	eng := &spiStartEngine{policy: &recordingFormPolicy{}}

	// 无改动：changed=false 保持原 map 内容
	vars := map[string]any{"amount": 1}
	out, changed, err := prepareStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1", Actor{UserID: "u1", TenantID: "t1"}, "start", vars, true, "")
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, vars, out)

	// Normalize 改动 + Filter 剔除，Action=resubmit
	policy := &recordingFormPolicy{
		normalizeFn: func(_ FormPolicyInput, v map[string]any) (map[string]any, bool) {
			return map[string]any{"amount": 2.0}, true
		},
		filterFn: func(_ FormPolicyInput, v map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, val := range v {
				if k == "secret" {
					continue
				}
				out[k] = val
			}
			return out, nil, nil
		},
	}
	eng.policy = policy
	out, changed, err = prepareStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1",
		Actor{UserID: "starter", TenantID: "t1"}, "resubmit", map[string]any{"amount": 1, "secret": "x"}, true, "")
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, map[string]any{"amount": 2.0}, out)
	require.Equal(t, "resubmit", policy.actions[0], "Normalize 收到 resubmit")
	require.Equal(t, "resubmit", policy.actions[len(policy.actions)-1], "Filter 收到 resubmit")

	// Filter 报错 fail-closed（保留哨兵）
	policy.filterFn = func(FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
		return nil, nil, ErrValidation
	}
	_, _, err = prepareStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1",
		Actor{UserID: "starter", TenantID: "t1"}, "resubmit", map[string]any{"amount": 1}, true, "")
	require.ErrorIs(t, err, ErrValidation)

	// includeFilter=false（子流程继承豁免）：不调用 FilterVariables
	policy = &recordingFormPolicy{}
	eng.policy = policy
	_, _, err = prepareStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1",
		Actor{UserID: "starter", TenantID: "t1"}, "start", map[string]any{"amount": 1}, false, "")
	require.NoError(t, err)
	for _, a := range policy.actions {
		require.NotEqual(t, "filter", a)
	}
}
