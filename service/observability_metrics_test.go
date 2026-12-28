package service

import (
	"context"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

func TestFormPolicyMetrics_SPIAllMethods(t *testing.T) {
	rec := &metricRecorder{}
	engine, err := NewWorkflowEngineBuilder().SetName("fp-metrics").
		SetFormPolicy(&recordingFormPolicy{}).
		SetFormPolicyMode(FormPolicyModeSPI).
		SetMetricsListener(rec.record).
		Build()
	require.NoError(t, err)

	policy := &recordingFormPolicy{}
	in := FormPolicyInput{TenantID: "t1", InstanceID: "i1", TaskID: "tk1", NodeID: "n1", Action: "approve"}
	ctx := context.Background()
	_, err = policyAllowedActions(ctx, engine, policy, in)
	require.NoError(t, err)
	_, err = policyReadonlyFields(ctx, engine, policy, in)
	require.NoError(t, err)
	_, _, err = policyFilterVariables(ctx, engine, policy, in, map[string]any{"a": 1})
	require.NoError(t, err)
	_, _, _ = policyNormalizeStartVariables(ctx, engine, policy, in, map[string]any{"a": 1})
	err = policyCheckStartAllowed(ctx, engine, policy, StartPolicyInput{TenantID: "t1"})
	require.NoError(t, err)
	_ = policyDiffVariables(ctx, engine, policy, in, map[string]any{"a": 1}, map[string]any{"a": 2})

	methods := map[string]bool{}
	events := rec.byKind(MetricKindFormPolicy)
	require.Len(t, events, 6)
	for _, e := range events {
		methods[e.Method] = true
		require.Equal(t, FormPolicyModeSPI, e.Mode)
		require.False(t, e.Mismatch)
		require.Equal(t, "t1", e.TenantID)
		if e.Method == "check_start" {
			require.Empty(t, e.InstanceID, "StartPolicyInput 无实例/任务上下文")
		} else {
			require.Equal(t, "i1", e.InstanceID)
		}
		require.Empty(t, e.Err)
	}
	for _, want := range []string{
		"allowed_actions", "readonly_fields", "filter_variables",
		"normalize_start", "check_start", "diff_variables",
	} {
		require.True(t, methods[want], "missing metric method %s", want)
	}

	// SPI 策略报错：事件 Err 保留错误
	rec2 := &metricRecorder{}
	engineErr, err := NewWorkflowEngineBuilder().SetName("fp-metrics-err").
		SetFormPolicy(&recordingFormPolicy{
			allowedFn: func(FormPolicyInput) (map[string]bool, error) { return nil, ErrPermissionDenied },
		}).
		SetFormPolicyMode(FormPolicyModeSPI).SetMetricsListener(rec2.record).Build()
	require.NoError(t, err)
	_, err = policyAllowedActions(ctx, engineErr, &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) { return nil, ErrPermissionDenied },
	}, in)
	require.ErrorIs(t, err, ErrPermissionDenied)
	events = rec2.byKind(MetricKindFormPolicy)
	require.Len(t, events, 1)
	require.ErrorIs(t, events[0].Err, ErrPermissionDenied)
}

func TestFormPolicyMetrics_CompatEmitsNothing(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-compat-metrics"
	def := actionPermNodeDef(t, map[string]interface{}{"transfer": true})
	actionPermSeedProcess(t, q, procID, def)
	rec := &metricRecorder{}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, &recordingFormPolicy{}, nil)
	eng.mode = FormPolicyModeCompat
	engWithMetrics := &shadowEngine{spiPolicyEngine: eng, metrics: rec.record}
	svc := actionPermNewTaskSvc(q, engWithMetrics)
	instID := "inst-compat-m"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	task := &model.WfTask{ID: "task-cm", TaskDefKey: "node-a", TaskType: "userTask", ProcessInstanceID: &instID, Variables: strPtrLocal(`{}`)}
	require.NoError(t, svc.requireActionEnabled(context.Background(), task, "transfer"))
	require.Empty(t, rec.byKind(MetricKindFormPolicy), "compat 不调用策略、不产生策略样本")
}

func TestSPICallMetrics_ActionInterceptor(t *testing.T) {
	rec := &metricRecorder{}
	eng, err := NewWorkflowEngineBuilder().
		SetName("spi-metrics-interceptor").
		AddActionInterceptor(ActionInterceptorFunc(func(_ context.Context, _ *ActionInput) error { return nil })).
		SetMetricsListener(rec.record).
		Build()
	require.NoError(t, err)
	svc := &TaskServiceImpl{workflowEngine: eng}
	instID := "inst-int-1"
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "u1", TenantID: "t1"})
	in := &ActionInput{
		Action: TaskActionApprove,
		Task:   &model.WfTask{ID: "task-int-1", TenantID: "t1", ProcessInstanceID: &instID},
	}
	_, err = svc.interceptTaskAction(ctx, in)
	require.NoError(t, err)
	events := rec.byKind(MetricKindSPICall)
	require.Len(t, events, 1)
	require.Equal(t, "action_interceptor", events[0].Name)
	require.Equal(t, string(TaskActionApprove), events[0].Method)
	require.Equal(t, "t1", events[0].TenantID)
	require.Equal(t, "inst-int-1", events[0].InstanceID)
	require.Equal(t, "task-int-1", events[0].TaskID)
	require.NoError(t, events[0].Err)

	// 拦截器报错：Err 透传
	rec2 := &metricRecorder{}
	eng2, err := NewWorkflowEngineBuilder().SetName("spi-metrics-interceptor-err").
		AddActionInterceptor(ActionInterceptorFunc(func(context.Context, *ActionInput) error { return ErrActionBlocked })).
		SetMetricsListener(rec2.record).Build()
	require.NoError(t, err)
	svc2 := &TaskServiceImpl{workflowEngine: eng2}
	_, err = svc2.interceptTaskAction(ctx, in)
	require.ErrorIs(t, err, ErrActionBlocked)
	events2 := rec2.byKind(MetricKindSPICall)
	require.Len(t, events2, 1)
	require.ErrorIs(t, events2[0].Err, ErrActionBlocked)
}

func TestSPICallMetrics_AttachmentPolicy(t *testing.T) {
	q := proxyAuditDB(t)
	def := attachmentUploadDefinition(true)
	attachmentSeedProcess(t, q, def)
	attachmentSeedInstance(t, q, "inst-spi-att-m")
	attachmentSeedTask(t, q, "task-spi-att-m", "inst-spi-att-m", "a", string(enums.TaskStatusActive), "yi")
	rec := &metricRecorder{}
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"uploadAttachment": true}, nil
		},
	}
	eng := newSPIAttachmentEngine(q, def, policy, &recordingAttachmentPolicy{})
	eng.mode = FormPolicyModeSPI
	engWithMetrics := &shadowEngine{spiPolicyEngine: eng, metrics: rec.record}
	svc := actionPermNewTaskSvc(q, engWithMetrics)
	require.NoError(t, attachmentApprove(svc, "task-spi-att-m", "同意",
		[]dto.ApprovalAttachment{attRef("a.pdf", "t1/approval/a.pdf", 10)}))

	var attEvt *MetricEvent
	for _, e := range rec.byKind(MetricKindSPICall) {
		if e.Name == "attachment_policy" && e.Method == "validate_refs" {
			ev := e
			attEvt = &ev
		}
	}
	require.NotNil(t, attEvt)
	require.Equal(t, "t1", attEvt.TenantID)
	require.Equal(t, "inst-spi-att-m", attEvt.InstanceID)
	require.NoError(t, attEvt.Err)

	var fpEvt *MetricEvent
	for _, e := range rec.byKind(MetricKindFormPolicy) {
		if e.Method == "allowed_actions" {
			ev := e
			fpEvt = &ev
		}
	}
	require.NotNil(t, fpEvt)
	require.Equal(t, FormPolicyModeSPI, fpEvt.Mode)
}

func TestBuilderLoggerInjectionIsolationAndNoSensitiveValues(t *testing.T) {
	var buf1, buf2 strings.Builder
	l1 := logrus.New()
	l1.SetOutput(&buf1)
	l1.SetLevel(logrus.WarnLevel)
	l2 := logrus.New()
	l2.SetOutput(&buf2)
	l2.SetLevel(logrus.WarnLevel)

	policy := &recordingFormPolicy{
		filterFn: func(FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
			return map[string]any{"different": 1}, nil, nil
		},
	}
	e1, err := NewWorkflowEngineBuilder().SetName("logger-1").SetLogger(l1).
		SetFormPolicy(policy).SetFormPolicyMode(FormPolicyModeShadow).Build()
	require.NoError(t, err)
	e2, err := NewWorkflowEngineBuilder().SetName("logger-2").SetLogger(l2).Build()
	require.NoError(t, err)
	require.Same(t, l1, loggerOf(e1))
	require.Same(t, l2, loggerOf(e2))
	plain, err := NewWorkflowEngineBuilder().SetName("logger-default").Build()
	require.NoError(t, err)
	require.Same(t, logrus.StandardLogger(), loggerOf(plain))

	in := FormPolicyInput{TenantID: "t1", InstanceID: "i1", TaskID: "tk1", NodeID: "n1", Action: "approve",
		Variables: map[string]any{"sensitiveField": "SUPER-SECRET-VALUE"}}
	shadowFilterVariables(context.Background(), e1, in, map[string]any{"compat": "x"})
	out1 := buf1.String()
	require.Contains(t, out1, "form policy shadow mismatch")
	require.Contains(t, out1, "filter_variables")
	require.Contains(t, out1, "tenantId=t1")
	require.Contains(t, out1, "instanceId=i1")
	require.NotContains(t, out1, "SUPER-SECRET-VALUE", "日志不得输出变量值")
	require.Empty(t, buf2.String(), "其他引擎 logger 不被污染")
}
