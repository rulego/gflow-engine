package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
)

// panicFormPolicy compat 模式下绝不能被调用：任一方法被调用即 panic。
type panicFormPolicy struct{}

func (panicFormPolicy) FilterVariables(context.Context, FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
	panic("compat mode must not call FormPolicy.FilterVariables")
}
func (panicFormPolicy) NormalizeStartVariables(context.Context, FormPolicyInput, map[string]any) (map[string]any, bool) {
	panic("compat mode must not call FormPolicy.NormalizeStartVariables")
}
func (panicFormPolicy) AllowedActions(context.Context, FormPolicyInput) (map[string]bool, error) {
	panic("compat mode must not call FormPolicy.AllowedActions")
}
func (panicFormPolicy) ReadonlyFields(context.Context, FormPolicyInput) (map[string]FieldAccess, error) {
	panic("compat mode must not call FormPolicy.ReadonlyFields")
}
func (panicFormPolicy) CheckStartAllowed(context.Context, StartPolicyInput) error {
	panic("compat mode must not call FormPolicy.CheckStartAllowed")
}
func (panicFormPolicy) DiffVariables(context.Context, FormPolicyInput, map[string]any, map[string]any) []FieldChange {
	panic("compat mode must not call FormPolicy.DiffVariables")
}

func TestFormPolicyModeValidation(t *testing.T) {
	// 非法 mode 拒绝
	_, err := NewWorkflowEngineBuilder().SetName("bad-mode").SetFormPolicyMode("strict").Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid form policy mode")

	// spi 漏注入策略拒绝
	_, err = NewWorkflowEngineBuilder().SetName("spi-no-policy").SetFormPolicyMode(FormPolicyModeSPI).Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "FormPolicy must be injected")

	// spi 注入策略通过
	fp := &testFormPolicy{allowed: map[string]bool{"approve": true}}
	engine, err := NewWorkflowEngineBuilder().SetName("spi-ok").
		SetFormPolicy(fp).SetFormPolicyMode(FormPolicyModeSPI).Build()
	require.NoError(t, err)
	require.True(t, spiFormPolicyMode(engine))
	got, err := activeFormPolicy(engine)
	require.NoError(t, err)
	require.Same(t, fp, got)

	// compat 注入 panic 策略：不调用，mode 判定为 compat
	engine, err = NewWorkflowEngineBuilder().SetName("compat-panic").
		SetFormPolicy(panicFormPolicy{}).SetFormPolicyMode(FormPolicyModeCompat).Build()
	require.NoError(t, err)
	require.False(t, spiFormPolicyMode(engine))
	p, err := activeFormPolicy(engine)
	require.NoError(t, err)
	require.Nil(t, p)
	require.Equal(t, FormPolicyModeCompat, formPolicyModeOf(engine))

	// "" 与 compat 等价
	engine, err = NewWorkflowEngineBuilder().SetName("empty-mode").SetFormPolicy(panicFormPolicy{}).Build()
	require.NoError(t, err)
	require.False(t, spiFormPolicyMode(engine))
}

func testFormPolicyChain(t *testing.T) (*model.WfProcess, string) {
	t.Helper()
	def := `{
		"ruleChain": {
			"id": "rc1",
			"additionalInfo": {
				"form": {"fields": [{"id": "f1", "field": "amount", "type": "number"}]},
				"formKey": "tpl-1",
				"actionPermissions": {"withdraw": true, "resubmit": false}
			}
		},
		"metadata": {
			"nodes": [{
				"id": "n1",
				"type": "userTask",
				"additionalInfo": {
					"formPermissions": {"f1": "r"},
					"actionPermissions": {"transfer": false, "urge": true}
				}
			}]
		}
	}`
	return &model.WfProcess{ID: "proc-1", TenantID: "t1", DefinitionJSON: def}, def
}

func TestBuildFormPolicyInputShapeAndDeepCopy(t *testing.T) {
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "u1", UserName: "甲", TenantID: "t1"})
	procDef, def := testFormPolicyChain(t)
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	inst := &model.WfInstance{ID: "inst-1", ProcessID: "proc-1", TenantID: "t1"}
	vars := map[string]any{
		"amount": 100.0,
		"nested": map[string]any{"k": "v"},
	}

	in := buildFormPolicyInput(ctx, nil, nil, inst, procDef, rc, "n1", "task-1", "userTask", "approve", vars)

	require.Equal(t, "t1", in.TenantID)
	require.Equal(t, "u1", in.Actor.UserID)
	require.Equal(t, "proc-1", in.ProcessID)
	require.Equal(t, "inst-1", in.InstanceID)
	require.Equal(t, "n1", in.NodeID)
	require.Equal(t, "task-1", in.TaskID)
	require.Equal(t, "userTask", in.TaskType)
	require.Equal(t, "approve", in.Action)
	require.Equal(t, "tpl-1", in.FormKey)
	require.Equal(t, vars, in.Variables)

	// FormSchema 来自内联 schema
	var schema struct {
		Fields []map[string]any `json:"fields"`
	}
	require.NoError(t, json.Unmarshal(in.FormSchema, &schema))
	require.Len(t, schema.Fields, 1)
	require.Equal(t, "amount", schema.Fields[0]["field"])

	// NodeConfig / ProcessConfig 已填充
	require.Equal(t, false, in.NodeConfig["actionPermissions"].(map[string]any)["transfer"])
	require.Equal(t, true, in.ProcessConfig["actionPermissions"].(map[string]any)["withdraw"])

	// 深拷贝隔离：修改快照不影响原定义/入参
	in.NodeConfig["actionPermissions"].(map[string]any)["transfer"] = true
	in.ProcessConfig["actionPermissions"].(map[string]any)["withdraw"] = false
	in.Variables["nested"].(map[string]any)["k"] = "mutated"
	rc2, err := (&model.WfProcess{ID: "proc-1", TenantID: "t1", DefinitionJSON: def}).ToRuleChain()
	require.NoError(t, err)
	node, ok := rc2.GetNode("n1")
	require.True(t, ok)
	na, ok := node.GetAdditionalInfo("actionPermissions")
	require.True(t, ok)
	require.Equal(t, false, na.(map[string]interface{})["transfer"], "节点定义不得被快照修改")
	pa, ok := rc2.RuleChain.GetAdditionalInfo("actionPermissions")
	require.True(t, ok)
	require.Equal(t, true, pa.(map[string]interface{})["withdraw"], "流程定义不得被快照修改")
	require.Equal(t, "v", vars["nested"].(map[string]any)["k"], "入参变量不得被快照修改")
}

type fakeSchemaResolver struct {
	raw string
	ok  bool
}

func (f fakeSchemaResolver) GetFormSchemaJSON(context.Context, string, string) (string, bool) {
	return f.raw, f.ok
}

func TestBuildFormPolicyInputTemplateSchemaFromResolver(t *testing.T) {
	ctx := context.Background()
	def := `{
		"ruleChain": {"id": "rc2", "additionalInfo": {"formKey": "tpl-x"}},
		"metadata": {"nodes": [{"id": "n1", "type": "userTask", "additionalInfo": {}}]}
	}`
	procDef := &model.WfProcess{ID: "proc-2", TenantID: "t1", DefinitionJSON: def}
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)

	// 无 resolver：schema 为 nil
	in := buildFormPolicyInput(ctx, nil, nil, &model.WfInstance{ID: "i2", ProcessID: "proc-2", TenantID: "t1"},
		procDef, rc, "n1", "t", "userTask", "start", map[string]any{"a": 1})
	require.Nil(t, in.FormSchema)
	require.Equal(t, "tpl-x", in.FormKey)

	// 有 resolver：取回模板原文
	raw := `{"fields":[{"id":"f9","field":"title","type":"text"}]}`
	engine, err := NewWorkflowEngineBuilder().SetName("resolver-test").
		SetFormSchemaResolver(fakeSchemaResolver{raw: raw, ok: true}).Build()
	require.NoError(t, err)
	in = buildFormPolicyInput(ctx, engine, nil, &model.WfInstance{ID: "i2", ProcessID: "proc-2", TenantID: "t1"},
		procDef, rc, "n1", "t", "userTask", "start", map[string]any{"a": 1})
	require.JSONEq(t, raw, string(in.FormSchema))
}

// TestFormPolicyInputSchemaOptions 验证 schema 按需解析/预计算复用选项。
func TestFormPolicyInputSchemaOptions(t *testing.T) {
	ctx := context.Background()
	def := `{
		"ruleChain": {"id": "rc-opt", "additionalInfo": {"formKey": "tpl-opt"}},
		"metadata": {"nodes": [{"id": "n1", "type": "userTask", "additionalInfo": {}}]}
	}`
	procDef := &model.WfProcess{ID: "proc-opt", TenantID: "t1", DefinitionJSON: def}
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	raw := `{"fields":[{"id":"f1","field":"amount","type":"number"}]}`
	resolver := &countingSchemaResolver{raw: raw, ok: true}
	engine, err := NewWorkflowEngineBuilder().SetName("resolver-opt").
		SetFormSchemaResolver(resolver).Build()
	require.NoError(t, err)
	inst := &model.WfInstance{ID: "inst-opt", ProcessID: "proc-opt", TenantID: "t1"}

	// 显式跳过 schema：不查 resolver
	in := buildFormPolicyInput(ctx, engine, nil, inst, procDef, rc, "n1", "t", "userTask", "approve",
		map[string]any{"amount": "1"}, withoutFormSchema())
	require.Nil(t, in.FormSchema)
	require.Zero(t, resolver.calls)

	// 预计算字节：不查 resolver，原样使用
	prepared := []byte(`{"fields":[{"id":"f9","field":"x"}]}`)
	in = buildFormPolicyInput(ctx, engine, nil, inst, procDef, rc, "n1", "t", "userTask", "detail",
		map[string]any{"x": 1}, withFormSchemaBytes(prepared))
	require.Equal(t, prepared, in.FormSchema)
	require.Zero(t, resolver.calls)

	// 默认路径仍解析模板 schema
	in = buildFormPolicyInput(ctx, engine, nil, inst, procDef, rc, "n1", "t", "userTask", "approve",
		map[string]any{"amount": "1"})
	require.JSONEq(t, raw, string(in.FormSchema))
	require.Equal(t, 1, resolver.calls)
}

// TestNormalizeStartVariables_InlineSchemaOnlyMatchesCompat 数值归一只消费内联 schema
// （与 compat normalizeNumericFormVarsChanged 同口径）：模板引用型表单不因 SPI 默认
// 切换而被静默归一；同一次 prepare 的 FilterVariables 仍拿到模板解析后的 schema。
func TestNormalizeStartVariables_InlineSchemaOnlyMatchesCompat(t *testing.T) {
	ctx := context.Background()
	def := `{
		"ruleChain": {"id": "rc-tpl-norm", "additionalInfo": {"formKey": "tpl-norm"}},
		"metadata": {"nodes": [{"id": "n1", "type": "userTask", "additionalInfo": {}}]}
	}`
	procDef := &model.WfProcess{ID: "proc-tpl-norm", TenantID: "t1", DefinitionJSON: def}
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	raw := `{"fields":[{"id":"f_amount","field":"amount","type":"number"}]}`
	resolver := &countingSchemaResolver{raw: raw, ok: true}
	var normalizeIn, filterIn FormPolicyInput
	policy := &recordingFormPolicy{
		normalizeFn: func(in FormPolicyInput, vars map[string]any) (map[string]any, bool) {
			normalizeIn = in
			return vars, false
		},
		filterFn: func(in FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			filterIn = in
			return vars, nil, nil
		},
	}
	eng := &spiStartEngine{policy: policy, resolver: resolver}
	actor := Actor{UserID: "u1", TenantID: "t1"}

	_, _, err = normalizeStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1", actor, "start", map[string]any{"amount": "1500"})
	require.NoError(t, err)
	require.Empty(t, normalizeIn.FormSchema, "数值归一输入不得带模板 schema（保持 compat 内联口径）")
	require.Zero(t, resolver.calls, "数值归一不应查询模板 resolver")

	_, _, err = filterStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1", actor, "start", map[string]any{"amount": "1500"}, "")
	require.NoError(t, err)
	require.JSONEq(t, raw, string(filterIn.FormSchema), "过滤策略仍应拿到模板解析后的 schema")
	require.Equal(t, 1, resolver.calls)
}

type policyAdapterFake struct {
	allowed       map[string]bool
	readonly      map[string]FieldAccess
	allowedErr    error
	readonlyErr   error
	inputReceived FormPolicyInput
}

func (p *policyAdapterFake) FilterVariables(_ context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
	p.inputReceived = in
	return vars, nil, nil
}
func (p *policyAdapterFake) NormalizeStartVariables(_ context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	return vars, false
}
func (p *policyAdapterFake) AllowedActions(_ context.Context, in FormPolicyInput) (map[string]bool, error) {
	p.inputReceived = in
	return p.allowed, p.allowedErr
}
func (p *policyAdapterFake) ReadonlyFields(_ context.Context, in FormPolicyInput) (map[string]FieldAccess, error) {
	p.inputReceived = in
	return p.readonly, p.readonlyErr
}
func (p *policyAdapterFake) CheckStartAllowed(context.Context, StartPolicyInput) error { return nil }
func (p *policyAdapterFake) DiffVariables(context.Context, FormPolicyInput, map[string]any, map[string]any) []FieldChange {
	return nil
}

func TestPolicyAdapterHelpers(t *testing.T) {
	ctx := context.Background()
	fake := &policyAdapterFake{
		allowed:  map[string]bool{"transfer": false, "urge": true},
		readonly: map[string]FieldAccess{"f1": FieldAccessRead, "f2": FieldAccessHidden},
	}
	in := FormPolicyInput{Action: "approve"}

	actions, err := policyAllowedActions(ctx, nil, fake, in)
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"transfer": false, "urge": true}, actions)
	// 下游判定语义保持
	require.True(t, designerDisabled(actions, "transfer"))
	require.False(t, designerDisabled(actions, "urge"))
	// 非 bool 畸形配置按 fail-closed 禁用（与宿主控制器 actionDisabled 同口径）
	require.True(t, designerDisabled(map[string]interface{}{"transfer": "false"}, "transfer"))
	require.False(t, designerEnabled(map[string]interface{}{"transfer": "true"}, "transfer"))

	fields, err := policyReadonlyFields(ctx, nil, fake, in)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"f1": "r", "f2": "h"}, fields)

	// 错误透传
	fake.allowedErr = errors.New("boom")
	_, err = policyAllowedActions(ctx, nil, fake, in)
	require.ErrorIs(t, err, fake.allowedErr)
	fake.allowedErr = nil
	fake.readonlyErr = errors.New("read boom")
	_, err = policyReadonlyFields(ctx, nil, fake, in)
	require.ErrorIs(t, err, fake.readonlyErr)

	// nil 策略安全返回空表
	empty, err := policyAllowedActions(ctx, nil, nil, in)
	require.NoError(t, err)
	require.Empty(t, empty)
	emptyFields, err := policyReadonlyFields(ctx, nil, nil, in)
	require.NoError(t, err)
	require.Empty(t, emptyFields)
}

// 续流数值归一 SPI 策略 panic/策略缺失必须返回错误（fail-closed），不得静默沿用旧变量。
func TestNormalizeStartVariables_SPIPolicyPanicFailsClosed(t *testing.T) {
	ctx := context.Background()
	procDef, def := testFormPolicyChain(t)
	procDef.TenantID = "t1"
	procDef.DefinitionJSON = def
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	eng := &spiStartEngine{policy: panicFormPolicy{}}
	actor := Actor{UserID: "u1", TenantID: "t1"}

	_, _, err = normalizeStartVariablesWithPolicy(ctx, eng, procDef, rc, "t1", actor, "start", map[string]any{"amount": "1500"})
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "panic")

	_, err = normalizeFlowVariablesWithPolicy(ctx, eng, procDef, rc, "t1", actor, "resubmit", map[string]any{"amount": "1500"})
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "panic")
}

// 事务前预热的请求级 schema 缓存命中时不再查宿主的 FormSchemaResolver。
func TestBuildFormPolicySchemaBytesUsesPrewarmCache(t *testing.T) {
	ctx := context.Background()
	def := `{
		"ruleChain": {"id": "rc-cache", "additionalInfo": {"formKey": "tpl-cache"}},
		"metadata": {"nodes": [{"id": "n1", "type": "userTask", "additionalInfo": {}}]}
	}`
	procDef := &model.WfProcess{ID: "proc-cache", TenantID: "t1", DefinitionJSON: def}
	rc, err := procDef.ToRuleChain()
	require.NoError(t, err)
	raw := `{"fields":[{"id":"f1","field":"amount","type":"number"}]}`
	resolver := &countingSchemaResolver{raw: raw, ok: true}
	engine, err := NewWorkflowEngineBuilder().SetName("prewarm-cache").SetFormSchemaResolver(resolver).Build()
	require.NoError(t, err)

	// 未预热：走 resolver
	require.JSONEq(t, raw, string(buildFormPolicySchemaBytes(ctx, engine, "t1", rc)))
	require.Equal(t, 1, resolver.calls)

	// 预热缓存命中：不再查询 resolver
	cache := &formSchemaPrefetchCache{}
	cached := []byte(`{"fields":[{"id":"f-cache","field":"cached"}]}`)
	cache.entries.Store(formSchemaCacheKey("t1", rc), cached)
	prewarmedCtx := context.WithValue(ctx, formSchemaPrefetchKey{}, cache)
	require.Equal(t, cached, buildFormPolicySchemaBytes(prewarmedCtx, engine, "t1", rc))
	require.Equal(t, 1, resolver.calls, "缓存命中不得再次查询 resolver")
}
