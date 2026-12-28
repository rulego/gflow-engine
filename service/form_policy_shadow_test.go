package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// shadowEngine 在 spiPolicyEngine 之上注入指标监听与日志器，供 shadow 观测断言。
type shadowEngine struct {
	*spiPolicyEngine
	metrics MetricsListener
	logger  *logrus.Logger
}

func (e *shadowEngine) GetMetricsListener() MetricsListener { return e.metrics }
func (e *shadowEngine) GetLogger() *logrus.Logger {
	if e.logger != nil {
		return e.logger
	}
	return logrus.StandardLogger()
}

type metricCollector struct {
	mu     sync.Mutex
	events []MetricEvent
}

func (c *metricCollector) listener(_ context.Context, evt MetricEvent) {
	c.mu.Lock()
	c.events = append(c.events, evt)
	c.mu.Unlock()
}

func (c *metricCollector) byKind(kind MetricKind) []MetricEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []MetricEvent
	for _, e := range c.events {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func newShadowLogger(buf *strings.Builder) *logrus.Logger {
	logger := logrus.New()
	logger.SetOutput(buf)
	logger.SetLevel(logrus.WarnLevel)
	return logger
}

func TestFormPolicyShadowModeValidation(t *testing.T) {
	// shadow 漏注入策略拒绝
	_, err := NewWorkflowEngineBuilder().SetName("shadow-no-policy").SetFormPolicyMode(FormPolicyModeShadow).Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "FormPolicy must be injected")

	// shadow 注入策略通过
	engine, err := NewWorkflowEngineBuilder().SetName("shadow-ok").
		SetFormPolicy(&testFormPolicy{allowed: map[string]bool{}}).
		SetFormPolicyMode(FormPolicyModeShadow).Build()
	require.NoError(t, err)
	require.Equal(t, FormPolicyModeShadow, formPolicyModeOf(engine))
	require.True(t, formPolicyShadowMode(engine))
	require.False(t, spiFormPolicyMode(engine))
}

func TestShadow_FilterVariables_CompatResultKeptAndMismatchObserved(t *testing.T) {
	q := proxyAuditDB(t)
	const procID = "proc-shadow-filter"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "r", "f_keep": "w"}, true)
	actionPermSeedProcess(t, q, procID, def)
	logBuf := &strings.Builder{}
	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		filterFn: func(FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
			// 故意返回与 compat 不一致的结果
			return map[string]any{"reason": "policy-evil", "onlyPolicy": "x"}, nil, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	eng.mode = FormPolicyModeShadow
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener, logger: newShadowLogger(logBuf)}
	svc := actionPermNewTaskSvc(q, shadow)

	instID, taskID := "inst-shadow-f1", "task-shadow-f1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"reason":"old","keep":"v","memo":"x"}`)
	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}

	err := svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: taskID, ApprovalResult: enums.ApprovalResultApproved,
		Variables: map[string]any{"reason": "new", "keep": "v2", "memo": "x2", "secret": "s"},
	})
	require.NoError(t, err, "shadow 策略差异不得阻断业务")

	vars := parseTaskVariables(actionPermReloadTask(t, q, taskID).Variables)
	// compat: reason 显式 r 拦截、keep w 放行、memo 非 schema 放行、secret 未配置 schema 字段只读
	require.Equal(t, "old", vars["reason"])
	require.Equal(t, "v2", vars["keep"])
	require.Equal(t, "x2", vars["memo"])
	require.NotContains(t, vars, "secret")
	require.NotContains(t, vars, "onlyPolicy", "必须返回 compat 结果而非策略结果")

	events := collector.byKind(MetricKindFormPolicy)
	require.NotEmpty(t, events)
	var fv *MetricEvent
	for i := range events {
		if events[i].Method == "filter_variables" {
			fv = &events[i]
		}
	}
	require.NotNil(t, fv)
	require.Equal(t, FormPolicyModeShadow, fv.Mode)
	require.True(t, fv.Mismatch)
	require.Equal(t, "inst-shadow-f1", fv.InstanceID)
	require.Equal(t, "t1", fv.TenantID)

	// 日志仅含键名/计数，不含变量值
	logs := logBuf.String()
	require.Contains(t, logs, "form policy shadow mismatch")
	require.Contains(t, logs, "filter_variables")
	require.NotContains(t, logs, "policy-evil", "日志只记键名不记变量值")
}

// TestShadow_FilterVariableKeysReadonlyCountsBlocked 探针比对把 readonly 标记也视为
// 阻止：resubmit 下子表键保留在 filtered 但标了 readonly，不应误报 mismatch。
func TestShadow_FilterVariableKeysReadonlyCountsBlocked(t *testing.T) {
	q := proxyAuditDB(t)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			return vars, map[string]FieldAccess{"items": FieldAccessRead}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{}, policy, nil)
	eng.mode = FormPolicyModeShadow
	collector := &metricCollector{}
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener}
	in := FormPolicyInput{NodeID: "node-a", Action: "resubmit", Variables: map[string]any{"items": "<probe>"}}
	shadowFilterVariableKeys(context.Background(), shadow, in, map[string]bool{"items": false})
	events := collector.byKind(MetricKindFormPolicy)
	require.Len(t, events, 1)
	require.False(t, events[0].Mismatch, "readonly 标记的键应视为阻止，与 compatAllowed=false 一致")
}

// TestShadow_FilterVariableKeysDetectsPolicyLoosening 策略错误放行 compat 禁止的键时
// 必须报 mismatch（compatAllowed 缺省不含被拒键，比较器须覆盖完整探针键集合）。
func TestShadow_FilterVariableKeysDetectsPolicyLoosening(t *testing.T) {
	q := proxyAuditDB(t)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			return vars, nil, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{}, policy, nil)
	eng.mode = FormPolicyModeShadow
	collector := &metricCollector{}
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener}
	in := FormPolicyInput{NodeID: "node-a", Action: "variable-write",
		Variables: map[string]any{"allowed": "<probe>", "secret": "<probe>"}}
	shadowFilterVariableKeys(context.Background(), shadow, in, map[string]bool{"allowed": true})
	events := collector.byKind(MetricKindFormPolicy)
	require.Len(t, events, 1)
	require.True(t, events[0].Mismatch, "策略放行了 compat 拒绝的 secret 键，应报 mismatch")
	require.Equal(t, "filter_variables", events[0].Method)
}

func TestShadow_FilterVariables_MatchAndPanic(t *testing.T) {
	q := proxyAuditDB(t)
	const procID = "proc-shadow-match"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "r", "f_keep": "w"}, true)
	actionPermSeedProcess(t, q, procID, def)

	// 一致：Mismatch=false
	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, v := range vars {
				if k == "reason" || k == "secret" {
					continue
				}
				out[k] = v
			}
			return out, nil, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	eng.mode = FormPolicyModeShadow
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener}
	svc := actionPermNewTaskSvc(q, shadow)
	instID, taskID := "inst-shadow-m1", "task-shadow-m1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{}`)
	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}
	require.NoError(t, svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: taskID, ApprovalResult: enums.ApprovalResultApproved,
		Variables: map[string]any{"reason": "x", "keep": "v", "memo": "m"},
	}))
	var fv *MetricEvent
	for _, e := range collector.byKind(MetricKindFormPolicy) {
		if e.Method == "filter_variables" {
			ev := e
			fv = &ev
		}
	}
	require.NotNil(t, fv)
	require.False(t, fv.Mismatch, "一致时 Mismatch=false")

	// 策略 panic：业务成功、Mismatch=true、Err 记录
	collector2 := &metricCollector{}
	panicPolicy := &panicShadowPolicy{}
	eng2 := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, panicPolicy, nil)
	eng2.mode = FormPolicyModeShadow
	shadow2 := &shadowEngine{spiPolicyEngine: eng2, metrics: collector2.listener}
	svc2 := actionPermNewTaskSvc(q, shadow2)
	inst2, task2 := "inst-shadow-p1", "task-shadow-p1"
	actionPermSeedInstance(t, q, inst2, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, task2, inst2, procID, "yi", `{}`)
	require.NoError(t, svc2.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: task2, ApprovalResult: enums.ApprovalResultApproved,
		Variables: map[string]any{"keep": "v"},
	}))
	events := collector2.byKind(MetricKindFormPolicy)
	require.NotEmpty(t, events)
	require.True(t, events[0].Mismatch)
	require.Error(t, events[0].Err)
	require.Contains(t, events[0].Err.Error(), "panic")
}

// panicShadowPolicy 除 FilterVariables panic 外其余方法返回零值。
type panicShadowPolicy struct{ testFormPolicy }

func (p *panicShadowPolicy) FilterVariables(context.Context, FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
	panic("boom in shadow policy")
}

func TestShadow_AllowedActions_CompatResultKept(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-shadow-action"
	def := actionPermNodeDef(t, map[string]interface{}{"transfer": true})
	actionPermSeedProcess(t, q, procID, def)
	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"transfer": false}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	eng.mode = FormPolicyModeShadow
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener}
	svc := actionPermNewTaskSvc(q, shadow)
	instID := "inst-shadow-a1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	task := &model.WfTask{ID: "task-sa1", TaskDefKey: "node-a", TaskType: "userTask", ProcessInstanceID: &instID, Variables: strPtrLocal(`{}`)}

	require.NoError(t, svc.requireActionEnabled(context.Background(), task, "transfer"),
		"shadow 返回 compat 判定（transfer 允许）")
	events := collector.byKind(MetricKindFormPolicy)
	require.NotEmpty(t, events)
	require.Equal(t, "allowed_actions", events[0].Method)
	require.True(t, events[0].Mismatch)
}

func TestShadow_DetailReadonlyAndDiff_CompatResultKept(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-shadow-detail"
	def := detailPolicyDefinition()
	actionPermSeedProcess(t, q, procID, def)
	now := time.Now()
	mkTask := func(id, defKey, taskType, status, assignee, vars string, created, ended time.Time) {
		task := &model.WfTask{
			ID: id, ProcessInstanceID: secFixStrPtr("inst-shadow-detail"), ProcessID: procID,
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
	mkTask("st0", "start", "startTask", string(enums.TaskStatusCompleted), "starter", `{"amount":1,"memo":"x"}`, now.Add(-10*time.Minute), now.Add(-9*time.Minute))
	mkTask("st1", "prev", "userTask", string(enums.TaskStatusCompleted), "yi", `{"amount":2,"memo":"x"}`, now.Add(-8*time.Minute), now.Add(-7*time.Minute))
	mkTask("st2", "a", "userTask", string(enums.TaskStatusActive), "yi", `{"amount":2,"memo":"x"}`, now.Add(-6*time.Minute), time.Time{})
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-shadow-detail", ProcessID: procID, Name: "shadow-detail",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))

	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		allowedFn: func(in FormPolicyInput) (map[string]bool, error) {
			if in.Action == "detail-starter" {
				return map[string]bool{"withdraw": true}, nil // 与 compat(false) 不一致
			}
			return map[string]bool{"transfer": true, "return": false}, nil // compat transfer=false/return=true
		},
		readonlyFn: func(in FormPolicyInput) (map[string]FieldAccess, error) {
			return map[string]FieldAccess{"f_amount": FieldAccessHidden, "f_memo": FieldAccessHidden}, nil
		},
		diffFn: func(FormPolicyInput, map[string]any, map[string]any) []FieldChange {
			return []FieldChange{{Key: "a"}, {Key: "b"}} // compat count=1
		},
	}
	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	eng := &spiReadEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		policy:       policy,
	}
	shadow := &shadowReadEngine{spiReadEngine: eng, metrics: collector.listener}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: shadow,
	}
	eng.runtimeSvc = rs

	yiCtx := SetUserToCtx(ctx, &Actor{UserID: "yi", TenantID: "t1", UserName: "乙"})
	resp, err := rs.GetProcessInstanceDetail(yiCtx, Actor{UserID: "yi", TenantID: "t1"}, "inst-shadow-detail")
	require.NoError(t, err)
	// 详情 formPermissions / actionPermissions 返回 compat 结果
	require.NotContains(t, resp.ActionPermissions, "transfer")
	require.Equal(t, true, resp.ActionPermissions["return"])
	require.Equal(t, map[string]string{"f_amount": "r"}, resp.CurrentUserActivityTask.FormPermissions, "详情 formPermissions 保持 compat 结果")
	for i := range resp.Executions {
		if resp.Executions[i].TaskID == "st1" {
			require.True(t, resp.Executions[i].FormModified)
			require.Equal(t, 1, resp.Executions[i].FormChangedCount, "时间线标记保持 compat 计数（策略返回 2 不被采用）")
		}
	}
	// 发起人视角：流程级 actionPermissions 保持 compat（withdraw 禁用、urge 开放）
	stCtx := SetUserToCtx(ctx, &Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"})
	respSt, err := rs.GetProcessInstanceDetail(stCtx, Actor{UserID: "starter", TenantID: "t1"}, "inst-shadow-detail")
	require.NoError(t, err)
	require.NotContains(t, respSt.ActionPermissions, "withdraw", "流程级 actionPermissions 保持 compat")
	require.Equal(t, true, respSt.ActionPermissions["urge"])

	events := collector.byKind(MetricKindFormPolicy)
	methods := map[string]bool{}
	mismatches := map[string]bool{}
	for _, e := range events {
		methods[e.Method] = true
		if e.Mismatch {
			mismatches[e.Method] = true
		}
	}
	require.True(t, methods["allowed_actions"])
	require.True(t, methods["readonly_fields"])
	require.True(t, methods["diff_variables"])
	require.True(t, mismatches["allowed_actions"])
	require.True(t, mismatches["readonly_fields"])
	require.True(t, mismatches["diff_variables"])
}

// shadowReadEngine 给 spiReadEngine 补指标能力。
type shadowReadEngine struct {
	*spiReadEngine
	metrics MetricsListener
}

func (e *shadowReadEngine) GetMetricsListener() MetricsListener { return e.metrics }
func (e *shadowReadEngine) GetFormPolicyMode() string           { return FormPolicyModeShadow }

// shadowStartEngine 让 spiStartEngine 以 shadow 模式运行并上报指标。
type shadowStartEngine struct {
	*spiStartEngine
	metrics MetricsListener
}

func (e *shadowStartEngine) GetFormPolicyMode() string           { return FormPolicyModeShadow }
func (e *shadowStartEngine) GetMetricsListener() MetricsListener { return e.metrics }

func TestShadow_StartNormalizeFilterAndScope(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.idGenerator = DefaultIDGenerator
	const procID = "p_shadow_start"
	def := `{"ruleChain":{"id":"shadow_start","name":"shadow_start","root":true,"additionalInfo":{"form":{"fields":[{"id":"f_amount","field":"amount","type":"number"}]},"starterScope":{"type":"user","userIds":["u1"]}}},"metadata":{"nodes":[],"connections":[]}}`
	require.NoError(t, db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?, 'active', 't1', 'tester', 'main', '')`, procID, procID, procID, def).Error)

	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		normalizeFn: func(FormPolicyInput, map[string]any) (map[string]any, bool) {
			return map[string]any{"amount": 999.0}, true
		},
		filterFn: func(FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
			return map[string]any{"amount": 999.0}, nil, nil
		},
		startFn: func(in StartPolicyInput) error {
			if in.Actor.UserID == "u1" {
				return ErrPermissionDenied // 与 compat 允许不一致
			}
			return nil // 与 compat 拒绝不一致
		},
	}
	eng := &spiStartEngine{policy: policy}
	shadow := &shadowStartEngine{spiStartEngine: eng, metrics: collector.listener}
	rs.workflowEngine = shadow

	// u1 在 starterScope 内：compat 允许发起，结果保持 compat（amount=1500，不被策略 999 覆盖）
	instID, err := rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, procID, "", map[string]any{
		"amount": "1500", "keep": "v",
	}, WithDraft())
	require.NoError(t, err, "shadow 策略拒绝不得阻断 compat 允许的发起")
	inst, err := rs.instanceDAO.Get(context.Background(), instID)
	require.NoError(t, err)
	vars := parseTaskVariables(inst.Variables)
	require.Equal(t, float64(1500), vars["amount"], "保存 compat 归一结果")
	require.Equal(t, "v", vars["keep"])

	events := collector.byKind(MetricKindFormPolicy)
	methods := map[string]bool{}
	mismatch := map[string]bool{}
	for _, e := range events {
		methods[e.Method] = true
		if e.Mismatch {
			mismatch[e.Method] = true
		}
	}
	require.True(t, methods["normalize_start"])
	require.True(t, methods["filter_variables"])
	require.True(t, methods["check_start"])
	require.True(t, mismatch["normalize_start"])
	require.True(t, mismatch["filter_variables"])
	require.True(t, mismatch["check_start"])

	// u2 不在 starterScope：compat 拒绝，仍返回 compat 错误（策略 allow 不生效）
	_, err = rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u2", TenantID: "t1"}, procID, "", nil, WithDraft())
	require.ErrorIs(t, err, ErrPermissionDenied)
}

func TestShadow_AttachmentValidate_CompatResultKept(t *testing.T) {
	q := proxyAuditDB(t)
	def := attachmentUploadDefinition(true)
	attachmentSeedProcess(t, q, def)
	attachmentSeedInstance(t, q, "inst-shadow-att")
	attachmentSeedTask(t, q, "task-shadow-att", "inst-shadow-att", "a", string(enums.TaskStatusActive), "yi")

	collector := &metricCollector{}
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"uploadAttachment": true}, nil
		},
	}
	attachPolicy := &recordingAttachmentPolicy{fn: func(FormPolicyInput) error {
		return errors.New("policy rejects")
	}}
	eng := newSPIAttachmentEngine(q, def, policy, attachPolicy)
	eng.mode = FormPolicyModeShadow
	shadow := &shadowEngine{spiPolicyEngine: eng, metrics: collector.listener}
	svc := actionPermNewTaskSvc(q, shadow)

	err := attachmentApprove(svc, "task-shadow-att", "同意", []dto.ApprovalAttachment{attRef("a.pdf", "t1/approval/a.pdf", 10)})
	require.NoError(t, err, "shadow 策略拒绝不得阻断 compat 允许的附件提交")
	require.Len(t, attachmentCommentsOf(t, q, "task-shadow-att"), 1)
	var attEvt *MetricEvent
	for _, e := range collector.byKind(MetricKindFormPolicy) {
		if e.Method == "validate_attachment_refs" {
			ev := e
			attEvt = &ev
		}
	}
	require.NotNil(t, attEvt)
	require.True(t, attEvt.Mismatch)
}

func TestShadow_PolicyInputMutationIsolation(t *testing.T) {
	ctx := context.Background()
	compatFiltered := map[string]any{"keep": "v"}
	in := FormPolicyInput{
		TenantID:   "t1",
		Action:     "approve",
		Variables:  map[string]any{"keep": "v", "blocked": "b"},
		NodeConfig: map[string]any{"actionPermissions": map[string]any{"transfer": true}},
	}
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			// 恶意策略原地修改入参并返回同一 map
			vars["keep"] = "mutated"
			vars["injected"] = true
			delete(vars, "blocked")
			return vars, nil, nil
		},
	}
	engine, err := NewWorkflowEngineBuilder().SetName("shadow-mut").
		SetFormPolicy(policy).SetFormPolicyMode(FormPolicyModeShadow).Build()
	require.NoError(t, err)
	shadowFilterVariables(ctx, engine, in, compatFiltered)
	require.Equal(t, map[string]any{"keep": "v"}, compatFiltered, "compat 结果不得被策略入参修改污染")
	require.Equal(t, map[string]any{"keep": "v", "blocked": "b"}, in.Variables, "输入快照不得被策略修改污染")
	require.Equal(t, true, in.NodeConfig["actionPermissions"].(map[string]any)["transfer"])
}

func TestPolicyErrorSanitizedForTelemetry(t *testing.T) {
	raw := fmt.Errorf("字段 金额=99999 只读: %w", ErrPermissionDenied)
	sanitized := sanitizePolicyError(raw)
	require.ErrorIs(t, sanitized, ErrPermissionDenied, "脱敏后仍保留哨兵类型")
	require.NotContains(t, sanitized.Error(), "99999", "脱敏错误不得携带原始报错文本")
	require.ErrorIs(t, sanitizePolicyError(ErrValidation), ErrValidation)
	require.Nil(t, sanitizePolicyError(nil))
}
