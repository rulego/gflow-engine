package service

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// FormPolicy 运行时适配层：把引擎内部状态整理成纯数据快照交给宿主
// FormPolicy，并在 spi 模式下把策略结果转回既有内部口径。
//
// 约束：
//   - compat 模式下不调用任何 FormPolicy 方法，全部走 1.x 内置逻辑（默认行为不变）；
//   - 构造 FormPolicyInput 时完成所有 IO（schema resolver 等），SPI 调用本身纯函数；
//   - 快照里的 NodeConfig/ProcessConfig/Variables 均深拷贝，SPI 修改不影响引擎内部定义。

// spiFormPolicyMode 判断当前是否走 SPI 接管（FormPolicyMode=spi）。
func spiFormPolicyMode(engine WorkflowEngine) bool {
	return formPolicyModeOf(engine) == FormPolicyModeSPI
}

// formPolicyActionForApprovalResult 把审批结果映射为 FormPolicyInput.Action：
// approved→approve、rejected→reject、其余→complete。
func formPolicyActionForApprovalResult(result enums.ApprovalResult) string {
	switch result {
	case enums.ApprovalResultApproved:
		return "approve"
	case enums.ApprovalResultRejected:
		return "reject"
	default:
		return "complete"
	}
}

// activeFormPolicy spi/shadow 模式下取注入的 FormPolicy；compat 返回 (nil, nil)。
// 需要策略的模式下缺失按 fail-closed 拒绝，避免“配置了 spi/shadow 但漏注入”静默失效。
func activeFormPolicy(engine WorkflowEngine) (FormPolicy, error) {
	if !spiFormPolicyMode(engine) && !formPolicyShadowMode(engine) {
		return nil, nil
	}
	if p, ok := engine.(formPolicyProvider); ok {
		if policy := p.GetFormPolicy(); policy != nil {
			return policy, nil
		}
	}
	return nil, fmt.Errorf("form policy mode is %q but FormPolicy is not injected: %w", formPolicyModeOf(engine), ErrPermissionDenied)
}

// policyInputOption 控制 FormPolicyInput 的 schema 解析方式。每次构造输入默认
// 经 FormSchemaResolver 解析有效 schema；不需要 schema 的策略方法（AllowedActions
// 等）可跳过 resolver 查询（避免事务内 tx 逃逸与详情 N+1 查询），调用方已持有
// 解析结果的场景可直接传入预计算字节复用。
type policyInputOption func(*policyInputOptions)

type policyInputOptions struct {
	skipSchema  bool
	schemaSet   bool
	schemaBytes []byte
}

// withoutFormSchema 跳过 FormSchemaResolver 解析，FormSchema 保持 nil。
func withoutFormSchema() policyInputOption {
	return func(o *policyInputOptions) {
		o.skipSchema = true
	}
}

// withFormSchemaBytes 使用预解析/预计算的 schema 字节，不再调用 resolver。
func withFormSchemaBytes(b []byte) policyInputOption {
	return func(o *policyInputOptions) {
		o.skipSchema = true
		o.schemaSet = true
		o.schemaBytes = b
	}
}

// buildFormPolicyInput 从已加载/scope 数据构造纯数据输入快照。
// formSchemaBytes：内联 schema 或宿主 resolver 取回的模板 schema JSON（可 nil）。
// 注意：构造过程可以使用 ctx/engine 读定义或宿主 schema resolver；返回后 SPI 调用不得再 IO。
func buildFormPolicyInput(ctx context.Context, engine WorkflowEngine, scope *InstanceScope,
	instance *model.WfInstance, procDef *model.WfProcess, rc *types.RuleChain,
	nodeID, taskID, taskType, action string, vars map[string]any, opts ...policyInputOption) FormPolicyInput {
	_ = scope // 定义/实例由调用方预加载；保留参数供后续 scope 内读取扩展
	cfg := policyInputOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	in := FormPolicyInput{
		Actor:     ActorFromCtx(ctx),
		NodeID:    nodeID,
		TaskID:    taskID,
		TaskType:  taskType,
		Action:    action,
		Variables: deepCopyPolicyMap(vars),
	}
	if instance != nil {
		in.TenantID = instance.TenantID
		in.InstanceID = instance.ID
		in.ProcessID = instance.ProcessID
	}
	if procDef != nil {
		if in.TenantID == "" {
			in.TenantID = procDef.TenantID
		}
		if in.ProcessID == "" {
			in.ProcessID = procDef.ID
		}
	}
	if rc != nil {
		if ai := rc.RuleChain.AdditionalInfo; len(ai) > 0 {
			in.ProcessConfig = deepCopyPolicyMap(ai)
		}
		if nodeID != "" {
			if node, ok := rc.GetNode(nodeID); ok && len(node.AdditionalInfo) > 0 {
				in.NodeConfig = deepCopyPolicyMap(node.AdditionalInfo)
			}
		} else if initiatorScopePolicyAction(action) {
			// 发起 / 实例变量 / 发起人详情没有任务节点：NodeConfig 取 startTask 节点的
			// additionalInfo，宿主策略从中读 formPermissions
			if node := startTaskNodeOf(rc); node != nil && len(node.AdditionalInfo) > 0 {
				in.NodeConfig = deepCopyPolicyMap(node.AdditionalInfo)
			}
		}
		in.FormKey = formKeyOfRuleChain(rc)
		if fk, ok := in.NodeConfig["formKey"].(string); ok && strings.TrimSpace(fk) != "" {
			in.FormKey = strings.TrimSpace(fk)
		}
		switch {
		case cfg.schemaSet:
			in.FormSchema = cfg.schemaBytes
		case !cfg.skipSchema:
			in.FormSchema = buildFormPolicySchemaBytes(ctx, engine, in.TenantID, rc)
		}
	}
	return in
}

// formSchemaPrefetchKey 请求级上下文缓存键：在进入实例行锁事务前预热模板 schema。
type formSchemaPrefetchKey struct{}

// formSchemaPrefetchCache 请求级 schema 字节缓存（并发安全：按请求 ctx 传递）。
type formSchemaPrefetchCache struct {
	entries sync.Map // key: tenantID|ruleChainID -> []byte
}

func formSchemaCacheKey(tenantID string, rc *types.RuleChain) string {
	if rc == nil || rc.RuleChain.ID == "" {
		return ""
	}
	return tenantID + "|" + rc.RuleChain.ID
}

// prewarmFormPolicySchemaForInstance 在进入实例行锁事务前解析宿主 FormSchemaResolver
// 并写入请求级 ctx 缓存：事务内 buildFormPolicyInput 命中缓存，不再通过全局连接查
// 模板表（防单写库/同表锁场景的事务内自锁与长锁）。
// 委托/内网系统等上下文无租户权限或解析失败时静默回退（保持原有行为）。
func prewarmFormPolicySchemaForInstance(ctx context.Context, engine WorkflowEngine, instanceID string) context.Context {
	if instanceID == "" || engine == nil || (!spiFormPolicyMode(engine) && !formPolicyShadowMode(engine)) {
		return ctx
	}
	resolver := formSchemaResolverOf(engine)
	if resolver == nil {
		return ctx // 仅内联 schema，无 IO 可预热
	}
	instance, procDef, rc, err := loadPolicyDefinitionFromEngine(ctx, engine, instanceID)
	if err != nil || instance == nil || procDef == nil || rc == nil {
		return ctx
	}
	tenantID := instance.TenantID
	if tenantID == "" {
		tenantID = procDef.TenantID
	}
	key := formSchemaCacheKey(tenantID, rc)
	if key == "" {
		return ctx
	}
	var cache *formSchemaPrefetchCache
	if existing, ok := ctx.Value(formSchemaPrefetchKey{}).(*formSchemaPrefetchCache); ok && existing != nil {
		cache = existing
	} else {
		cache = &formSchemaPrefetchCache{}
		ctx = context.WithValue(ctx, formSchemaPrefetchKey{}, cache)
	}
	fields, raw := resolveFormSchemaForRuleChain(ctx, resolver, tenantID, rc)
	b := formPolicySchemaBytesFromResolved(fields, raw)
	// nil 值也写入：表示该流程确认无 schema，避免事务内重复解析
	cache.entries.Store(key, b)
	return ctx
}

// buildFormPolicySchemaBytes 取有效表单 schema 字节：请求级预热缓存优先；模板 resolver
// 原文优先，内联 schema 用 {"fields": fields} 重新序列化；无 schema 返回 nil。
func buildFormPolicySchemaBytes(ctx context.Context, engine WorkflowEngine, tenantID string, rc *types.RuleChain) []byte {
	if rc == nil {
		return nil
	}
	if cache, ok := ctx.Value(formSchemaPrefetchKey{}).(*formSchemaPrefetchCache); ok && cache != nil {
		if b, hit := cache.entries.Load(formSchemaCacheKey(tenantID, rc)); hit {
			if bytes, _ := b.([]byte); bytes != nil {
				return bytes
			}
			return nil
		}
	}
	fields, raw := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(engine), tenantID, rc)
	return formPolicySchemaBytesFromResolved(fields, raw)
}

// formPolicySchemaBytesFromResolved 由已解析的 schema 字段与模板原文构造策略输入字节，
// 口径与 buildFormPolicySchemaBytes 一致（调用方已调用 effectiveFormSchema 时复用，
// 避免同一请求重复查询 resolver）。
func formPolicySchemaBytesFromResolved(fields []interface{}, raw string) []byte {
	if strings.TrimSpace(raw) != "" {
		return []byte(raw)
	}
	if len(fields) > 0 {
		if b, err := json.Marshal(map[string]interface{}{"fields": fields}); err == nil {
			return b
		}
	}
	return nil
}

// inlineFormSchemaBytes 仅取流程定义内联 form schema（ruleChain.additionalInfo.form）。
// 数值归一的 compat 旧口径只消费内联 schema，不消费模板 resolver；SPI 默认切换保持
// 同口径，避免存量模板引用型流程的数值字段提交值类型静默变化。
func inlineFormSchemaBytes(rc *types.RuleChain) []byte {
	fields := formSchemaFields(rc)
	return formPolicySchemaBytesFromResolved(fields, "")
}

// loadPolicyDefinitionFromScope 在事务 scope 内加载实例、流程定义与链定义（spi 写路径用）。
func loadPolicyDefinitionFromScope(ctx context.Context, scope *InstanceScope, instanceID string) (*model.WfInstance, *model.WfProcess, *types.RuleChain, error) {
	if scope == nil {
		return nil, nil, nil, fmt.Errorf("instance scope is nil")
	}
	if instanceID == "" {
		return nil, nil, nil, fmt.Errorf("instance id is empty")
	}
	instance, err := scope.Instances().Get(ctx, instanceID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get instance: %w", err)
	}
	if instance == nil || instance.ProcessID == "" {
		return nil, nil, nil, fmt.Errorf("instance not found")
	}
	procDef, err := scope.Processes().Get(ctx, instance.ProcessID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get process: %w", err)
	}
	if procDef == nil {
		return nil, nil, nil, fmt.Errorf("process not found")
	}
	rc, err := procDef.ToRuleChain()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parse rule chain: %w", err)
	}
	if rc == nil {
		return nil, nil, nil, fmt.Errorf("rule chain is nil")
	}
	return instance, procDef, rc, nil
}

// loadPolicyDefinitionFromEngine 事务外经引擎服务加载实例、流程定义与链定义。
func loadPolicyDefinitionFromEngine(ctx context.Context, engine WorkflowEngine, instanceID string) (*model.WfInstance, *model.WfProcess, *types.RuleChain, error) {
	if instanceID == "" || engine == nil {
		return nil, nil, nil, fmt.Errorf("invalid instance/engine")
	}
	runtimeService := engine.GetRuntimeService()
	if runtimeService == nil {
		return nil, nil, nil, fmt.Errorf("runtime service not injected")
	}
	instance, err := runtimeService.GetProcessInstance(ctx, ActorFromCtx(ctx), instanceID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get instance: %w", err)
	}
	if instance == nil || instance.ProcessID == "" {
		return nil, nil, nil, fmt.Errorf("instance not found")
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return nil, nil, nil, fmt.Errorf("process service not injected")
	}
	procDef, err := processService.Get(ctx, instance.ProcessID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get process: %w", err)
	}
	if procDef == nil {
		return nil, nil, nil, fmt.Errorf("process not found")
	}
	rc, err := procDef.ToRuleChain()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parse rule chain: %w", err)
	}
	if rc == nil {
		return nil, nil, nil, fmt.Errorf("rule chain is nil")
	}
	return instance, procDef, rc, nil
}

// policyAllowedActions 调用 SPI AllowedActions 并转成现有 map[string]interface{} 口径，
// 供 designerDisabled/designerEnabled 复用；错误透传，同时上报 FormPolicy 指标。
func policyAllowedActions(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput) (out map[string]interface{}, err error) {
	if policy == nil {
		return map[string]interface{}{}, nil
	}
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("form policy AllowedActions panic: %v: %w", r, ErrPermissionDenied)
		}
		emitFormPolicyMetric(ctx, engine, "allowed_actions", FormPolicyModeSPI, in, time.Since(start), err, false)
	}()
	allowed, aerr := policy.AllowedActions(ctx, in)
	if aerr != nil {
		err = aerr
		return nil, err
	}
	out = make(map[string]interface{}, len(allowed))
	for k, v := range allowed {
		out[k] = v
	}
	return out, nil
}

// policyReadonlyFields 调用 SPI ReadonlyFields 并转 map[string]string 供详情 DTO；同时上报指标。
func policyReadonlyFields(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput) (map[string]string, error) {
	return policyReadonlyFieldsWithMetric(ctx, engine, policy, in, true)
}

// policyReadonlyFieldsWithMetric 同 policyReadonlyFields；shadow 内部复用策略时传 emit=false，
// 避免误以 Mode=spi 重复上报（由外层 shadowRun 统一上报 shadow 样本）。
func policyReadonlyFieldsWithMetric(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput, emit bool) (out map[string]string, err error) {
	if policy == nil {
		return map[string]string{}, nil
	}
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("form policy ReadonlyFields panic: %v: %w", r, ErrPermissionDenied)
		}
		if emit {
			emitFormPolicyMetric(ctx, engine, "readonly_fields", FormPolicyModeSPI, in, time.Since(start), err, false)
		}
	}()
	fields, ferr := policy.ReadonlyFields(ctx, in)
	if ferr != nil {
		err = ferr
		return nil, err
	}
	out = make(map[string]string, len(fields))
	for k, v := range fields {
		out[k] = string(v)
	}
	return out, nil
}

// policyFilterVariables SPI 模式 FilterVariables 调用封装（统一上报指标）。
func policyFilterVariables(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput, vars map[string]any) (filtered map[string]any, readonly map[string]FieldAccess, err error) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("form policy FilterVariables panic: %v: %w", r, ErrPermissionDenied)
		}
		emitFormPolicyMetric(ctx, engine, "filter_variables", FormPolicyModeSPI, in, time.Since(start), err, false)
	}()
	return policy.FilterVariables(ctx, in, vars)
}

// policyNormalizeStartVariables SPI 模式 NormalizeStartVariables 调用封装。
// panic 转为错误（fail-closed），调用方不得静默沿用未归一变量。
func policyNormalizeStartVariables(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput, vars map[string]any) (normalized map[string]any, changed bool, err error) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("form policy NormalizeStartVariables panic: %v: %w", r, ErrPermissionDenied)
			normalized, changed = nil, false
		}
		emitFormPolicyMetric(ctx, engine, "normalize_start", FormPolicyModeSPI, in, time.Since(start), err, false)
	}()
	normalized, changed = policy.NormalizeStartVariables(ctx, in, vars)
	return normalized, changed, nil
}

// policyCheckStartAllowed SPI 模式 CheckStartAllowed 调用封装。
func policyCheckStartAllowed(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in StartPolicyInput) (err error) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("form policy CheckStartAllowed panic: %v: %w", r, ErrPermissionDenied)
		}
		pin := FormPolicyInput{
			TenantID: in.TenantID, Actor: in.Actor, ProcessID: in.ProcessID, Action: "start",
			ProcessConfig: in.ProcessConfig, Variables: in.Variables,
		}
		emitFormPolicyMetric(ctx, engine, "check_start", FormPolicyModeSPI, pin, time.Since(start), err, false)
	}()
	return policy.CheckStartAllowed(ctx, in)
}

// policyDiffVariables SPI 模式 DiffVariables 调用封装。
func policyDiffVariables(ctx context.Context, engine WorkflowEngine, policy FormPolicy, in FormPolicyInput, prev, cur map[string]any) (changes []FieldChange) {
	start := time.Now()
	defer func() {
		r := recover()
		var perr error
		if r != nil {
			perr = fmt.Errorf("form policy DiffVariables panic: %v", r)
			changes = nil
		}
		emitFormPolicyMetric(ctx, engine, "diff_variables", FormPolicyModeSPI, in, time.Since(start), perr, false)
	}()
	return policy.DiffVariables(ctx, in, prev, cur)
}

// policyInputForStart 构造发起/重提阶段的 FormPolicyInput（无实例行，TenantID/Actor
// 由调用方传入；ProcessID 取流程定义 ID）。
func policyInputForStart(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any, opts ...policyInputOption) FormPolicyInput {
	var inst *model.WfInstance
	if procDef != nil || tenantID != "" {
		inst = &model.WfInstance{TenantID: tenantID}
		if procDef != nil {
			inst.ProcessID = procDef.ID
		}
	}
	in := buildFormPolicyInput(ctx, engine, nil, inst, procDef, rc, "", "", "", action, vars, opts...)
	if tenantID != "" {
		in.TenantID = tenantID
	}
	in.Actor = actor
	return in
}

// startPolicyInputForNormalize 数值归一输入的 schema 口径与 compat 旧逻辑一致：
// 只消费内联 form schema，不解析模板 formKey（避免切换 spi 后存量模板引用型流程
// 的数值字段提交值类型发生静默变化）。
func startPolicyInputForNormalize(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any) FormPolicyInput {
	return policyInputForStart(ctx, engine, procDef, rc, tenantID, actor, action, vars,
		withFormSchemaBytes(inlineFormSchemaBytes(rc)))
}

// normalizeStartVariablesWithPolicy 发起/重提前数值归一：
// compat 走 normalizeStartFormVarsChanged（旧逻辑）；spi 调 FormPolicy.NormalizeStartVariables。
func normalizeStartVariablesWithPolicy(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any) (map[string]any, bool, error) {
	if !spiFormPolicyMode(engine) {
		out, changed := normalizeStartFormVarsChanged(vars, procDef)
		if formPolicyShadowMode(engine) {
			in := startPolicyInputForNormalize(ctx, engine, procDef, rc, tenantID, actor, action, vars)
			shadowNormalizeStartVariables(ctx, engine, in, out, changed)
		}
		return out, changed, nil
	}
	policy, err := activeFormPolicy(engine)
	if err != nil {
		return nil, false, err
	}
	if policy == nil {
		return vars, false, nil
	}
	in := startPolicyInputForNormalize(ctx, engine, procDef, rc, tenantID, actor, action, vars)
	normalized, changed, perr := policyNormalizeStartVariables(ctx, engine, policy, in, deepCopyPolicyMap(vars))
	if perr != nil {
		return nil, false, perr
	}
	if changed && normalized != nil {
		return normalized, true, nil
	}
	return vars, false, nil
}

// filterStartVariablesWithPolicy 发起/重提阶段剔除发起人不可填字段（发起人节点表
// r/h）：compat 走内置规则（startDefKey 为待修改任务节点，发起传空按 startTask 节点
// 定位）；spi 调 FormPolicy.FilterVariables。
func filterStartVariablesWithPolicy(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any, startDefKey string) (map[string]any, bool, error) {
	if !spiFormPolicyMode(engine) {
		if rc == nil {
			if formPolicyShadowMode(engine) {
				in := policyInputForStart(ctx, engine, procDef, rc, tenantID, actor, action, vars)
				shadowFilterVariables(ctx, engine, in, vars)
			}
			return vars, false, nil
		}
		filtered, changed := filterInitiatorFormVars(vars, initiatorFormRulesFor(ctx, engine, tenantID, rc, startDefKey))
		if formPolicyShadowMode(engine) {
			in := policyInputForStart(ctx, engine, procDef, rc, tenantID, actor, action, vars)
			shadowFilterVariables(ctx, engine, in, filtered)
		}
		return filtered, changed, nil
	}
	policy, err := activeFormPolicy(engine)
	if err != nil {
		return nil, false, err
	}
	if policy == nil {
		return vars, false, nil
	}
	in := policyInputForStart(ctx, engine, procDef, rc, tenantID, actor, action, vars)
	filtered, _, err := policyFilterVariables(ctx, engine, policy, in, deepCopyPolicyMap(vars))
	if err != nil {
		return nil, false, err
	}
	if filtered == nil {
		filtered = map[string]any{}
	}
	return filtered, !mapsEqualPolicy(filtered, vars), nil
}

// prepareStartVariablesWithPolicy 发起/重提前归一 + 字段过滤统一入口。
// includeFilter=false 仅归一（子流程继承/续流等豁免剔除的场景）；startDefKey 为
// 重提任务所在节点（发起传空）；changed 报告是否发生任何键改动（供调用方决定
// 是否重写持久化 JSON）。
func prepareStartVariablesWithPolicy(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any, includeFilter bool, startDefKey string) (map[string]any, bool, error) {
	out := vars
	changed := false
	if procDef != nil {
		n, nchanged, err := normalizeStartVariablesWithPolicy(ctx, engine, procDef, rc, tenantID, actor, action, out)
		if err != nil {
			return nil, false, err
		}
		if nchanged {
			out = n
			changed = true
		}
	}
	if includeFilter {
		f, fchanged, err := filterStartVariablesWithPolicy(ctx, engine, procDef, rc, tenantID, actor, action, out, startDefKey)
		if err != nil {
			return nil, false, err
		}
		if fchanged {
			out = f
			changed = true
		}
	}
	return out, changed, nil
}

// normalizeFlowVariablesWithPolicy 续流前对合并快照做一次数值归一（存量字符串数值）：
// compat 走 normalizeNumericFormVars；spi 调 NormalizeStartVariables，策略缺失/
// panic 失败时返回错误（fail-closed），由调用方拒绝本次续流。
func normalizeFlowVariablesWithPolicy(ctx context.Context, engine WorkflowEngine, procDef *model.WfProcess, rc *types.RuleChain,
	tenantID string, actor Actor, action string, vars map[string]any) (map[string]any, error) {
	if !spiFormPolicyMode(engine) {
		out, changed := normalizeNumericFormVarsChanged(vars, rc)
		if formPolicyShadowMode(engine) {
			in := startPolicyInputForNormalize(ctx, engine, procDef, rc, tenantID, actor, action, vars)
			shadowNormalizeStartVariables(ctx, engine, in, out, changed)
		}
		return out, nil
	}
	policy, err := activeFormPolicy(engine)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return vars, nil
	}
	in := startPolicyInputForNormalize(ctx, engine, procDef, rc, tenantID, actor, action, vars)
	normalized, changed, perr := policyNormalizeStartVariables(ctx, engine, policy, in, deepCopyPolicyMap(vars))
	if perr != nil {
		return nil, perr
	}
	if changed && normalized != nil {
		return normalized, nil
	}
	return vars, nil
}

// resolveCCFormPermissionsWithPolicy spi 模式下抄送人字段权限：对用户所属每个
// ccTask 行以其 TaskDefKey 构造输入（Action=cc）调用 ReadonlyFields，按 strictnessRank
// 合并（w 归一 r，h > r > w）；无任何节点返回权限表时返回 nil。
func resolveCCFormPermissionsWithPolicy(ctx context.Context, engine WorkflowEngine, policy FormPolicy,
	instance *model.WfInstance, procDef *model.WfProcess, rc *types.RuleChain,
	tasks []*model.WfTask, userID string, opts ...policyInputOption) (map[string]string, error) {
	if rc == nil || userID == "" || policy == nil {
		return nil, nil
	}
	merged := map[string]string{}
	found := false
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeCCTask ||
			t.Assignee == nil || *t.Assignee != userID || t.TaskDefKey == "" {
			continue
		}
		in := buildFormPolicyInput(ctx, engine, nil, instance, procDef, rc,
			t.TaskDefKey, t.ID, t.TaskType, "cc", parseTaskVariables(t.Variables), opts...)
		fields, err := policyReadonlyFieldsWithMetric(ctx, engine, policy, in, !formPolicyShadowMode(engine))
		if err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		found = true
		for k, p := range fields {
			if p == "w" {
				p = "r"
			}
			if prev, has := merged[k]; has && strictnessRank(prev) >= strictnessRank(p) {
				continue
			}
			merged[k] = p
		}
	}
	if !found {
		return nil, nil
	}
	return merged, nil
}

// mapsEqualPolicy 比较两个 JSON 风格 map 是否等价（用于判断策略是否改动了变量）。
func mapsEqualPolicy(a, b map[string]any) bool {
	return reflect.DeepEqual(a, b)
}

// deepCopyPolicyMap 深拷贝 JSON 风格 map/list 结构：SPI 拿到的快照与引擎内部定义隔离。
func deepCopyPolicyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = deepCopyPolicyValue(v)
	}
	return out
}

// deepCopyPolicyValue 递归复制 map[string]any / []any 等可变容器。
func deepCopyPolicyValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		return deepCopyPolicyMap(val)
	case map[string]string:
		out := make(map[string]string, len(val))
		for k, s := range val {
			out[k] = s
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = deepCopyPolicyValue(item)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(val))
		for i, item := range val {
			out[i] = deepCopyPolicyMap(item)
		}
		return out
	default:
		return v
	}
}
