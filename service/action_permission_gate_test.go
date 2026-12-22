package service

// 动作开关与表单权限的服务端强制校验测试：
//   - ActivateTask 受节点 actionPermissions.awaken 约束（显式 false 拒绝，解析失败 fail-closed）
//   - SuspendProcessInstance/TerminateProcessInstance 受流程级发起人开关约束（管理员/内部级联放行）
//   - 稀疏 formPermissions：schema 内未配置字段缺省只读，显式 w 放行，非表单键不受限

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
)

// actionPermProcessFake 按进程 ID 返回预置 DSL，供动作开关解析使用。
type actionPermProcessFake struct {
	noopSecFixProcessService
	defs map[string]string
}

func (f actionPermProcessFake) Get(_ context.Context, id string) (*model.WfProcess, error) {
	def, ok := f.defs[id]
	if !ok {
		return nil, nil
	}
	return &model.WfProcess{ID: id, DefinitionJSON: def}, nil
}

// actionPermEngine 在 testEngineDouble 上补流程定义与内部运行时替身。
type actionPermEngine struct {
	testEngineDouble
	proc     ProcessService
	internal RuntimeServiceInternal
}

func (e *actionPermEngine) GetProcessService() ProcessService { return e.proc }
func (e *actionPermEngine) GetRuntimeServiceInternal() RuntimeServiceInternal {
	return e.internal
}

func actionPermMarshal(t *testing.T, v interface{}) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// actionPermDef 构造流程定义：可选流程级 actionPermissions 与节点列表。
func actionPermDef(t *testing.T, processPermissions map[string]interface{}, nodes []interface{}) string {
	t.Helper()
	rc := map[string]interface{}{"id": "def", "name": "def", "root": true}
	if processPermissions != nil {
		rc["additionalInfo"] = map[string]interface{}{"actionPermissions": processPermissions}
	}
	return actionPermMarshal(t, map[string]interface{}{
		"ruleChain": rc,
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          nodes,
			"connections":    []interface{}{},
		},
	})
}

func actionPermNodeDef(t *testing.T, nodeActionPermissions map[string]interface{}) string {
	t.Helper()
	node := map[string]interface{}{"id": "node-a", "type": "userTask"}
	if nodeActionPermissions != nil {
		node["additionalInfo"] = map[string]interface{}{"actionPermissions": nodeActionPermissions}
	}
	return actionPermDef(t, nil, []interface{}{node})
}

// actionPermFormDSL 构造带内联 form schema（id→field：reason/secret/amount/keep）与
// 节点 formPermissions 的流程定义；withSchema=false 模拟外部/引用型表单（无内联 schema）。
func actionPermFormDSL(t *testing.T, fp map[string]interface{}, withSchema bool) string {
	t.Helper()
	node := map[string]interface{}{"id": "node-a", "type": "userTask"}
	if fp != nil {
		node["additionalInfo"] = map[string]interface{}{"formPermissions": fp}
	}
	rc := map[string]interface{}{"id": "p-form", "name": "p-form", "root": true}
	if withSchema {
		rc["additionalInfo"] = map[string]interface{}{
			"form": map[string]interface{}{
				"fields": []interface{}{
					map[string]interface{}{"id": "f_reason", "field": "reason"},
					map[string]interface{}{"id": "f_secret", "field": "secret"},
					map[string]interface{}{"id": "f_amount", "field": "amount"},
					map[string]interface{}{"id": "f_keep", "field": "keep"},
				},
			},
		}
	}
	return actionPermMarshal(t, map[string]interface{}{
		"ruleChain": rc,
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          []interface{}{node},
			"connections":    []interface{}{},
		},
	})
}

func actionPermSeedInstance(t *testing.T, q *query.Query, instanceID, processID, startUserID, status string) {
	t.Helper()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          instanceID,
		ProcessID:   processID,
		Name:        instanceID,
		Status:      status,
		StartUserID: startUserID,
		TenantID:    "t1",
		CreatedBy:   startUserID,
		CreatedAt:   time.Now(),
	}))
}

func actionPermSeedTask(t *testing.T, q *query.Query, taskID, instanceID, processID, assignee, variables string) {
	t.Helper()
	task := &model.WfTask{
		ID:                taskID,
		ProcessInstanceID: secFixStrPtr(instanceID),
		ProcessID:         processID,
		TaskDefKey:        "node-a",
		Name:              "审批",
		TaskType:          "user_task",
		Status:            string(enums.TaskStatusActive),
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          "t1",
		CreatedBy:         "system",
		CreatedAt:         time.Now(),
	}
	if assignee != "" {
		task.Assignee = secFixStrPtr(assignee)
	}
	if variables != "" {
		task.Variables = &variables
	}
	require.NoError(t, q.WfTask.Create(task))
}

func actionPermSeedProcess(t *testing.T, q *query.Query, processID, definitionJSON string) {
	t.Helper()
	now := time.Now()
	require.NoError(t, q.WfProcess.Create(&model.WfProcess{
		ID:             processID,
		ProcessKey:     processID,
		Name:           processID,
		Version:        1,
		DefinitionJSON: definitionJSON,
		Status:         "active",
		PublishTime:    now,
		Icon:           "",
		ProcessType:    "main",
		TenantID:       "t1",
		CreatedBy:      "tester",
		CreatedAt:      now,
	}))
}

func actionPermNewEngine(q *query.Query, defs map[string]string) *actionPermEngine {
	return &actionPermEngine{
		testEngineDouble: testEngineDouble{
			runtime: &recallRuntimeDouble{q: q},
		},
		proc:     actionPermProcessFake{defs: defs},
		internal: &recallInternalDouble{},
	}
}

func actionPermNewTaskSvc(q *query.Query, engine WorkflowEngine) *TaskServiceImpl {
	return &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		idGenerator:     DefaultIDGenerator,
		workflowEngine:  engine,
	}
}

func actionPermNewRuntimeSvc(q *query.Query, engine WorkflowEngine) *RuntimeServiceImpl {
	return &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: engine,
	}
}

func TestActivateTask_DesignerAwakenGate(t *testing.T) {
	q := secFixDB(t)
	defs := map[string]string{
		"proc-awaken-off":   actionPermNodeDef(t, map[string]interface{}{"awaken": false}),
		"proc-awaken-on":    actionPermNodeDef(t, map[string]interface{}{"awaken": true}),
		"proc-awaken-unset": actionPermNodeDef(t, nil),
		"proc-awaken-bad":   `{invalid`,
	}
	svc := actionPermNewTaskSvc(q, actionPermNewEngine(q, defs))
	actor := Actor{UserID: "worker", UserName: "W", TenantID: "t1"}

	cases := []struct {
		name      string
		procID    string
		wantErrIs error
		wantState string
	}{
		{name: "awaken=false 拒绝", procID: "proc-awaken-off", wantErrIs: ErrPermissionDenied, wantState: string(enums.TaskStatusSuspended)},
		{name: "awaken=true 放行", procID: "proc-awaken-on", wantState: string(enums.TaskStatusActive)},
		{name: "未配置放行", procID: "proc-awaken-unset", wantState: string(enums.TaskStatusActive)},
		{name: "定义解析失败 fail-closed", procID: "proc-awaken-bad", wantErrIs: ErrPermissionDenied, wantState: string(enums.TaskStatusSuspended)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			instID := "inst-" + tc.procID
			taskID := "task-" + tc.procID
			actionPermSeedInstance(t, q, instID, tc.procID, "starter", string(enums.InstanceStatusActive))
			actionPermSeedTask(t, q, taskID, instID, tc.procID, actor.UserID, `{}`)

			require.NoError(t, svc.SuspendTask(context.Background(), actor, taskID))

			err := svc.ActivateTask(context.Background(), actor, taskID)
			if tc.wantErrIs != nil {
				require.ErrorIs(t, err, tc.wantErrIs)
			} else {
				require.NoError(t, err)
			}
			task, gErr := svc.taskDAO.Get(context.Background(), taskID)
			require.NoError(t, gErr)
			require.Equal(t, tc.wantState, task.Status)
		})
	}
}

func TestProcessActionGate_StarterSuspendAndTerminate(t *testing.T) {
	q := secFixDB(t)
	defs := map[string]string{
		"proc-suspend-off":     actionPermDef(t, map[string]interface{}{"suspend": false}, nil),
		"proc-suspend-on":      actionPermDef(t, map[string]interface{}{"suspend": true}, nil),
		"proc-suspend-unset":   actionPermDef(t, nil, nil),
		"proc-terminate-off":   actionPermDef(t, map[string]interface{}{"terminate": false}, nil),
		"proc-terminate-on":    actionPermDef(t, map[string]interface{}{"terminate": true}, nil),
		"proc-terminate-unset": actionPermDef(t, nil, nil),
		"proc-gate-bad":        `{invalid`,
	}
	eng := actionPermNewEngine(q, defs)
	eng.listener = func(context.Context, TaskEvent) {}
	rs := actionPermNewRuntimeSvc(q, eng)
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}
	admin := Actor{UserID: "admin", UserName: "管理员", TenantID: "t1", WorkflowAdmin: true}

	t.Run("suspend=false 发起人被拒", func(t *testing.T) {
		instID := "inst-suspend-off"
		actionPermSeedInstance(t, q, instID, "proc-suspend-off", "starter", string(enums.InstanceStatusActive))
		err := rs.SuspendProcessInstance(context.Background(), starter, instID)
		require.ErrorIs(t, err, ErrPermissionDenied)
		inst, gErr := rs.instanceDAO.Get(context.Background(), instID)
		require.NoError(t, gErr)
		require.NotNil(t, inst)
		require.Equal(t, string(enums.InstanceStatusActive), inst.Status)
	})

	t.Run("suspend=true/未配置发起人放行", func(t *testing.T) {
		for _, procID := range []string{"proc-suspend-on", "proc-suspend-unset"} {
			instID := "inst-" + procID
			actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
			require.NoError(t, rs.SuspendProcessInstance(context.Background(), starter, instID))
			inst, gErr := rs.instanceDAO.Get(context.Background(), instID)
			require.NoError(t, gErr)
			require.NotNil(t, inst)
			require.Equal(t, string(enums.InstanceStatusSuspended), inst.Status)
		}
	})

	t.Run("suspend=false 非发起人管理员放行", func(t *testing.T) {
		instID := "inst-suspend-off-admin"
		actionPermSeedInstance(t, q, instID, "proc-suspend-off", "starter", string(enums.InstanceStatusActive))
		require.NoError(t, rs.SuspendProcessInstance(context.Background(), admin, instID))
		inst, gErr := rs.instanceDAO.Get(context.Background(), instID)
		require.NoError(t, gErr)
		require.NotNil(t, inst)
		require.Equal(t, string(enums.InstanceStatusSuspended), inst.Status)
	})

	t.Run("terminate=false 发起人被拒", func(t *testing.T) {
		instID := "inst-terminate-off"
		actionPermSeedInstance(t, q, instID, "proc-terminate-off", "starter", string(enums.InstanceStatusActive))
		err := rs.TerminateProcessInstance(context.Background(), starter, instID, "想终止")
		require.ErrorIs(t, err, ErrPermissionDenied)
		inst, gErr := rs.instanceDAO.Get(context.Background(), instID)
		require.NoError(t, gErr)
		require.NotNil(t, inst)
		require.Equal(t, string(enums.InstanceStatusActive), inst.Status)
	})

	t.Run("terminate=true/未配置发起人放行", func(t *testing.T) {
		for _, procID := range []string{"proc-terminate-on", "proc-terminate-unset"} {
			instID := "inst-" + procID
			actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
			require.NoError(t, rs.TerminateProcessInstance(context.Background(), starter, instID, "终止"))
			hi, gErr := q.WfHiInstance.WithContext(context.Background()).
				Where(q.WfHiInstance.ID.Eq(instID)).First()
			require.NoError(t, gErr)
			require.Equal(t, string(enums.InstanceStatusTerminated), hi.Status)
		}
	})

	t.Run("terminate=false 非发起人管理员放行", func(t *testing.T) {
		instID := "inst-terminate-off-admin"
		actionPermSeedInstance(t, q, instID, "proc-terminate-off", "starter", string(enums.InstanceStatusActive))
		require.NoError(t, rs.TerminateProcessInstance(context.Background(), admin, instID, "管理员终止"))
		hi, gErr := q.WfHiInstance.WithContext(context.Background()).
			Where(q.WfHiInstance.ID.Eq(instID)).First()
		require.NoError(t, gErr)
		require.Equal(t, string(enums.InstanceStatusTerminated), hi.Status)
	})

	t.Run("CallingModeInternal 内部级联不被拦", func(t *testing.T) {
		instID := "inst-terminate-internal"
		actionPermSeedInstance(t, q, instID, "proc-terminate-off", "starter", string(enums.InstanceStatusActive))
		ctx := WithInternalCallingMode(context.Background())
		// 携带真实发起人身份的驳回/失败级联同样必须放行
		require.NoError(t, rs.TerminateProcessInstance(ctx, starter, instID, "级联终止"))
		hi, gErr := q.WfHiInstance.WithContext(context.Background()).
			Where(q.WfHiInstance.ID.Eq(instID)).First()
		require.NoError(t, gErr)
		require.Equal(t, string(enums.InstanceStatusTerminated), hi.Status)
	})

	t.Run("流程定义解析失败 fail-closed", func(t *testing.T) {
		instID := "inst-gate-bad"
		actionPermSeedInstance(t, q, instID, "proc-gate-bad", "starter", string(enums.InstanceStatusActive))
		err := rs.SuspendProcessInstance(context.Background(), starter, instID)
		require.ErrorIs(t, err, ErrPermissionDenied)
		inst, gErr := rs.instanceDAO.Get(context.Background(), instID)
		require.NoError(t, gErr)
		require.NotNil(t, inst)
		require.Equal(t, string(enums.InstanceStatusActive), inst.Status)
	})
}

func actionPermVarsOf(t *testing.T, task *model.WfTask) map[string]interface{} {
	t.Helper()
	vars := map[string]interface{}{}
	if task != nil && task.Variables != nil && *task.Variables != "" {
		require.NoError(t, json.Unmarshal([]byte(*task.Variables), &vars))
	}
	return vars
}

func actionPermReloadTask(t *testing.T, q *query.Query, taskID string) *model.WfTask {
	t.Helper()
	task, err := q.WfTask.WithContext(context.Background()).Where(q.WfTask.ID.Eq(taskID)).First()
	require.NoError(t, err)
	return task
}

func TestSparseFormPermissions_CompleteAndVariableWrite(t *testing.T) {
	q := secFixDB(t)
	const (
		procSparse    = "proc-form-sparse" // {f_secret:'h'}
		procExplicitW = "proc-form-w"      // {f_secret:'h', f_keep:'w'}
		procLegacy    = "proc-form-legacy"
		procNoFP      = "proc-form-nofp"
	)
	actionPermSeedProcess(t, q, procSparse, actionPermFormDSL(t,
		map[string]interface{}{"f_secret": "h"}, true))
	actionPermSeedProcess(t, q, procExplicitW, actionPermFormDSL(t,
		map[string]interface{}{"f_secret": "h", "f_keep": "w"}, true))
	// 无内联 schema：保持只按显式 r/h 拦
	actionPermSeedProcess(t, q, procLegacy, actionPermFormDSL(t,
		map[string]interface{}{"reason": "r"}, false))
	// 有 schema 但权限表为空：不限制
	actionPermSeedProcess(t, q, procNoFP, actionPermFormDSL(t,
		map[string]interface{}{}, true))

	eng := actionPermNewEngine(q, map[string]string{})
	svc := actionPermNewTaskSvc(q, eng)
	approver := Actor{UserID: "approver", UserName: "审批人", TenantID: "t1"}
	ctx := context.Background()
	initialVars := `{"reason":"old","secret":"s0","amount":100,"keep":"k0"}`

	t.Run("稀疏权限表：未配置 schema 字段缺省只读", func(t *testing.T) {
		instID, taskID := "inst-sparse-complete", "task-sparse-complete"
		actionPermSeedInstance(t, q, instID, procSparse, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procSparse, approver.UserID, initialVars)

		err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables: map[string]interface{}{
				"reason":          "new",
				"amount":          200,
				"secret":          "s1",
				"keep":            "knew",
				"approved":        true,
				"comment":         "ok",
				"integration_key": "v1",
			},
		})
		require.NoError(t, err)

		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "old", vars["reason"], "未配置的 schema 字段应缺省只读")
		require.EqualValues(t, 100, vars["amount"], "未配置的 schema 字段应缺省只读")
		require.Equal(t, "s0", vars["secret"], "显式 h 字段不可覆盖")
		require.Equal(t, "k0", vars["keep"], "未配置的 schema 字段应缺省只读")
		require.Equal(t, true, vars["approved"], "非表单键不受表单权限限制")
		require.Equal(t, "ok", vars["comment"], "非表单键不受表单权限限制")
		require.Equal(t, "v1", vars["integration_key"], "集成变量不受表单权限限制")
	})

	t.Run("显式 w 字段可写，其余缺省只读", func(t *testing.T) {
		instID, taskID := "inst-sparse-w", "task-sparse-w"
		actionPermSeedInstance(t, q, instID, procExplicitW, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procExplicitW, approver.UserID, initialVars)

		err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables: map[string]interface{}{
				"reason": "new",
				"amount": 200,
				"secret": "s1",
				"keep":   "knew",
			},
		})
		require.NoError(t, err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "old", vars["reason"])
		require.EqualValues(t, 100, vars["amount"])
		require.Equal(t, "s0", vars["secret"])
		require.Equal(t, "knew", vars["keep"], "显式 w 字段应可覆盖")
	})

	t.Run("无内联 schema 保持按显式 r/h 拦", func(t *testing.T) {
		instID, taskID := "inst-legacy-complete", "task-legacy-complete"
		actionPermSeedInstance(t, q, instID, procLegacy, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procLegacy, approver.UserID, initialVars)

		err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables:      map[string]interface{}{"reason": "new", "amount": 200},
		})
		require.NoError(t, err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "old", vars["reason"], "显式 r 字段不可覆盖")
		require.EqualValues(t, 200, vars["amount"], "无 schema 时未配置字段不按缺省只读处理")
	})

	t.Run("空 formPermissions 不限制", func(t *testing.T) {
		instID, taskID := "inst-nofp-complete", "task-nofp-complete"
		actionPermSeedInstance(t, q, instID, procNoFP, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procNoFP, approver.UserID, initialVars)

		err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables:      map[string]interface{}{"reason": "new", "amount": 200},
		})
		require.NoError(t, err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "new", vars["reason"])
		require.EqualValues(t, 200, vars["amount"])
	})

	t.Run("变量接口写未配置 schema 字段返回 ErrValidation", func(t *testing.T) {
		instID, taskID := "inst-sparse-var", "task-sparse-var"
		actionPermSeedInstance(t, q, instID, procSparse, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procSparse, approver.UserID, initialVars)

		err := svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"reason": "hack"})
		require.True(t, errors.Is(err, ErrValidation), "未配置 schema 字段写入应返回 ErrValidation，got %v", err)
		err = svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"secret": "hack"})
		require.True(t, errors.Is(err, ErrValidation), "显式 h 字段写入应返回 ErrValidation，got %v", err)
		require.NoError(t, svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"integration_key": "v1"}))

		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "old", vars["reason"])
		require.Equal(t, "s0", vars["secret"])
		require.Equal(t, "v1", vars["integration_key"])
	})

	t.Run("变量接口显式 w 字段可写、未配置字段被拒", func(t *testing.T) {
		instID, taskID := "inst-sparse-w-var", "task-sparse-w-var"
		actionPermSeedInstance(t, q, instID, procExplicitW, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procExplicitW, approver.UserID, initialVars)

		require.NoError(t, svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"keep": "via-var"}))
		err := svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"reason": "hack"})
		require.True(t, errors.Is(err, ErrValidation), "未配置 schema 字段写入应返回 ErrValidation，got %v", err)

		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "via-var", vars["keep"])
		require.Equal(t, "old", vars["reason"])
	})
}
