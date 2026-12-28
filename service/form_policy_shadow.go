package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/rulego/api/types"
)

// FormPolicyMode=shadow 影子比对：业务仍执行 compat 旧逻辑并返回 compat 结果；
// 这里在相同输入上同步调用注入策略并归一化比较，差异/错误/panic 只上报
// MetricKindFormPolicy 与结构化日志（仅键名/计数，不打印变量值），不阻断业务。

// clonePolicyInputForShadow 为每次策略调用准备独立深拷贝快照：策略原地修改
// NodeConfig/ProcessConfig/Variables 不会污染调用方/兼容路径状态。
func clonePolicyInputForShadow(in FormPolicyInput) FormPolicyInput {
	out := in
	out.FormSchema = append([]byte(nil), in.FormSchema...)
	out.Variables = deepCopyPolicyMap(in.Variables)
	out.NodeConfig = deepCopyPolicyMap(in.NodeConfig)
	out.ProcessConfig = deepCopyPolicyMap(in.ProcessConfig)
	return out
}

// formPolicyShadowMode 判断当前是否走 shadow 影子比对模式。
func formPolicyShadowMode(engine WorkflowEngine) bool {
	return formPolicyModeOf(engine) == FormPolicyModeShadow
}

// shadowRun 统一执行 shadow 策略调用：
//   - 捕获 panic 与 error，视为 mismatch；
//   - compare 返回 mismatch 与差异键名（只用于日志，不含值）；
//   - 每次调用派发 MetricKindFormPolicy，mismatch 时写结构化 Warn 日志。
func shadowRun(ctx context.Context, engine WorkflowEngine, method string, in FormPolicyInput,
	compare func(policy FormPolicy) (mismatch bool, keys []string, err error)) {
	if !formPolicyShadowMode(engine) {
		return
	}
	start := time.Now()
	policy, perr := activeFormPolicy(engine)
	if perr != nil {
		dur := time.Since(start)
		emitFormPolicyMetric(ctx, engine, method, FormPolicyModeShadow, in, dur, perr, true)
		logFormPolicyShadowMismatch(engine, ctx, method, in, nil, perr)
		return
	}
	var mismatch bool
	var keys []string
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				// 不保留 panic 值原文：可能夹带字段值/变量内容，仅标记 panic 类别。
				err = errFormPolicyPanic
				mismatch = true
			}
		}()
		mismatch, keys, err = compare(policy)
	}()
	if err != nil {
		mismatch = true
	}
	dur := time.Since(start)
	emitFormPolicyMetric(ctx, engine, method, FormPolicyModeShadow, in, dur, err, mismatch)
	if mismatch {
		logFormPolicyShadowMismatch(engine, ctx, method, in, keys, err)
	}
}

func emitFormPolicyMetric(ctx context.Context, engine WorkflowEngine, method, mode string, in FormPolicyInput,
	dur time.Duration, err error, mismatch bool) {
	listener := metricsListenerOf(engine)
	if listener == nil {
		return
	}
	emitMetric(listener, ctx, MetricEvent{
		Kind:       MetricKindFormPolicy,
		Name:       method,
		Method:     method,
		Mode:       mode,
		Mismatch:   mismatch,
		TenantID:   in.TenantID,
		InstanceID: in.InstanceID,
		TaskID:     in.TaskID,
		NodeID:     in.NodeID,
		Duration:   dur,
		Err:        sanitizePolicyError(err),
	})
}

var errFormPolicyPanic = errors.New("form policy panic")

// policyErrorKind 把策略错误归为安全类别，避免原始报错文本（可能含字段值或变量
// 内容）进入结构化日志与指标通道。
func policyErrorKind(err error) string {
	switch {
	case errors.Is(err, ErrPermissionDenied):
		return "permission_denied"
	case errors.Is(err, ErrValidation):
		return "validation"
	case errors.Is(err, errFormPolicyPanic):
		return "panic"
	default:
		return fmt.Sprintf("%T", err)
	}
}

// sanitizePolicyError 指标/日志通道使用的脱敏错误：只保留类别与哨兵类型，丢弃
// 可能拼入字段值/变量内容的原始报错文本。
func sanitizePolicyError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, ErrPermissionDenied):
		return fmt.Errorf("policy error: %w", ErrPermissionDenied)
	case errors.Is(err, ErrValidation):
		return fmt.Errorf("policy error: %w", ErrValidation)
	default:
		return errors.New(policyErrorKind(err))
	}
}

// shadowSetupError 影子模式构造策略输入失败（如定义读取失败）：上报 mismatch 样本与日志。
func shadowSetupError(ctx context.Context, engine WorkflowEngine, method string, in FormPolicyInput, err error) {
	if !formPolicyShadowMode(engine) {
		return
	}
	emitFormPolicyMetric(ctx, engine, method, FormPolicyModeShadow, in, 0, err, true)
	logFormPolicyShadowMismatch(engine, ctx, method, in, nil, err)
}

func logFormPolicyShadowMismatch(engine WorkflowEngine, ctx context.Context, method string, in FormPolicyInput, keys []string, err error) {
	fields := logrus.Fields{
		"method":     method,
		"tenantId":   in.TenantID,
		"instanceId": in.InstanceID,
		"taskId":     in.TaskID,
		"nodeId":     in.NodeID,
		"action":     in.Action,
	}
	if len(keys) > 0 {
		fields["keys"] = strings.Join(keys, ",")
		fields["keyCount"] = len(keys)
	}
	if err != nil {
		// 策略报错文本可能拼入字段值/变量内容；影子日志只记错误类别，不落原始报错。
		fields["errorKind"] = policyErrorKind(err)
	}
	loggerOf(engine).WithFields(fields).Warn("form policy shadow mismatch")
}

// ---- 归一化比较工具 ----

func policyMapsEqual(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !policyValuesEqual(av, bv) {
			return false
		}
	}
	return true
}

// policyValuesEqual 比较两个 JSON 风格值（序列化后比较，数字/嵌套结构归一）。
func policyValuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return string(snapshotValueBytes(a)) == string(snapshotValueBytes(b))
}

// shadowMapDiffKeys 返回两侧不一致的键名（排序，仅键名不含值）。
func shadowMapDiffKeys(a, b map[string]any) []string {
	seen := map[string]struct{}{}
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	var keys []string
	for k := range seen {
		av, aok := a[k]
		bv, bok := b[k]
		if !aok || !bok || !policyValuesEqual(av, bv) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func policyStringMapsEqual(a, b map[string]string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func policyStringMapDiffKeys(a, b map[string]string) []string {
	seen := map[string]struct{}{}
	for k := range a {
		seen[k] = struct{}{}
	}
	for k := range b {
		seen[k] = struct{}{}
	}
	var keys []string
	for k := range seen {
		av, aok := a[k]
		bv, bok := b[k]
		if !aok || !bok || av != bv {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func policyBoolMapsEqual(a, b map[string]bool) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// compatActionPermissionsBool 归一 compat 原始 actionPermissions：只取 bool 值。
func compatActionPermissionsBool(ap map[string]interface{}) map[string]bool {
	out := make(map[string]bool, len(ap))
	for k, v := range ap {
		if b, ok := v.(bool); ok {
			out[k] = b
		}
	}
	return out
}

func fieldAccessMapToString(m map[string]FieldAccess) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = string(v)
	}
	return out
}

// ---- 各策略方法阴影比对 ----

// shadowFilterVariables 比较 FilterVariables 过滤结果（nil 与空 map 等价）。
func shadowFilterVariables(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatFiltered map[string]any) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	shadowRun(ctx, engine, "filter_variables", in, func(policy FormPolicy) (bool, []string, error) {
		filtered, _, err := policy.FilterVariables(ctx, in, deepCopyPolicyMap(in.Variables))
		if err != nil {
			return false, nil, err
		}
		if policyMapsEqual(filtered, compatFiltered) {
			return false, nil, nil
		}
		return true, shadowMapDiffKeys(compatFiltered, filtered), nil
	})
}

// shadowFilterVariableKeys 变量接口探针比对：比较每个键在 compat 与策略下是否放行。
func shadowFilterVariableKeys(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatAllowed map[string]bool) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	shadowRun(ctx, engine, "filter_variables", in, func(policy FormPolicy) (bool, []string, error) {
		filtered, readonly, err := policy.FilterVariables(ctx, in, deepCopyPolicyMap(in.Variables))
		if err != nil {
			return false, nil, err
		}
		// 比较完整探针键集合：compatAllowed 仅列出 compat 放行的键（被拒键缺省 false），
		// 必须并入 in.Variables 的键才能发现「策略放行了 compat 禁止的键」这类高风险差异。
		allKeys := make(map[string]struct{}, len(compatAllowed)+len(in.Variables))
		for k := range compatAllowed {
			allKeys[k] = struct{}{}
		}
		for k := range in.Variables {
			allKeys[k] = struct{}{}
		}
		var keys []string
		for k := range allKeys {
			want := compatAllowed[k]
			_, ok := filtered[k]
			if ok {
				// readonly 标记写接口不可改写的键（如 resubmit 探针下含仅审批人列的子表键）
				if _, ro := readonly[k]; ro {
					ok = false
				}
			}
			if ok != want {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			return false, nil, nil
		}
		sort.Strings(keys)
		return true, keys, nil
	})
}

// shadowNormalizeStartVariables 比较 NormalizeStartVariables 结果与 changed。
func shadowNormalizeStartVariables(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatOut map[string]any, compatChanged bool) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	shadowRun(ctx, engine, "normalize_start", in, func(policy FormPolicy) (bool, []string, error) {
		normalized, changed := policy.NormalizeStartVariables(ctx, in, deepCopyPolicyMap(in.Variables))
		if changed != compatChanged {
			return true, []string{"changed"}, nil
		}
		if policyMapsEqual(normalized, compatOut) {
			return false, nil, nil
		}
		return true, shadowMapDiffKeys(compatOut, normalized), nil
	})
}

// shadowAllowedActions 比较 AllowedActions（仅 bool 显式配置；空 map 等价）。
func shadowAllowedActions(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatAP map[string]interface{}) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	compatBool := compatActionPermissionsBool(compatAP)
	shadowRun(ctx, engine, "allowed_actions", in, func(policy FormPolicy) (bool, []string, error) {
		allowed, err := policy.AllowedActions(ctx, in)
		if err != nil {
			return false, nil, err
		}
		if policyBoolMapsEqual(compatBool, allowed) {
			return false, nil, nil
		}
		var keys []string
		seen := map[string]struct{}{}
		for k := range compatBool {
			seen[k] = struct{}{}
		}
		for k := range allowed {
			seen[k] = struct{}{}
		}
		for k := range seen {
			if compatBool[k] != allowed[k] {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		return true, keys, nil
	})
}

// shadowReadonlyFields 比较 ReadonlyFields 结果（nil 与空 map 等价）。
func shadowReadonlyFields(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatFields map[string]string) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	shadowRun(ctx, engine, "readonly_fields", in, func(policy FormPolicy) (bool, []string, error) {
		fields, err := policy.ReadonlyFields(ctx, in)
		if err != nil {
			return false, nil, err
		}
		spi := fieldAccessMapToString(fields)
		if policyStringMapsEqual(compatFields, spi) {
			return false, nil, nil
		}
		return true, policyStringMapDiffKeys(compatFields, spi), nil
	})
}

// shadowCheckStartAllowed 比较「允许/拒绝」布尔；错误文本不比较。
func shadowCheckStartAllowed(ctx context.Context, engine WorkflowEngine, in StartPolicyInput, compatAllowed bool) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in.ProcessConfig = deepCopyPolicyMap(in.ProcessConfig)
	in.Variables = deepCopyPolicyMap(in.Variables)
	pin := FormPolicyInput{
		TenantID:      in.TenantID,
		Actor:         in.Actor,
		ProcessID:     in.ProcessID,
		Action:        "start",
		Variables:     deepCopyPolicyMap(in.Variables),
		ProcessConfig: deepCopyPolicyMap(in.ProcessConfig),
	}
	shadowRun(ctx, engine, "check_start", pin, func(policy FormPolicy) (bool, []string, error) {
		err := policy.CheckStartAllowed(ctx, in)
		spiAllowed := err == nil
		if spiAllowed != compatAllowed {
			return true, nil, err
		}
		// 两侧都拒绝时策略 error 属预期，不视为 mismatch
		return false, nil, nil
	})
}

// shadowDiffVariables 比较 DiffVariables 变化计数与 compat countFormSnapshotChange。
func shadowDiffVariables(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, prev, cur map[string]any, compatCount int) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	shadowRun(ctx, engine, "diff_variables", in, func(policy FormPolicy) (bool, []string, error) {
		changes := policy.DiffVariables(ctx, in, deepCopyPolicyMap(prev), deepCopyPolicyMap(cur))
		if len(changes) == compatCount {
			return false, nil, nil
		}
		keys := make([]string, 0, len(changes))
		for _, c := range changes {
			keys = append(keys, c.Key)
		}
		sort.Strings(keys)
		return true, keys, nil
	})
}

// shadowAttachmentValidate 比较附件引用校验「放行/拒绝」结果；错误文本不比较。
func shadowAttachmentValidate(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, refs []dto.ApprovalAttachment, compatErr error) {
	if !formPolicyShadowMode(engine) {
		return
	}
	in = clonePolicyInputForShadow(in)
	compatAllowed := compatErr == nil
	shadowRun(ctx, engine, "validate_attachment_refs", in, func(_ FormPolicy) (bool, []string, error) {
		err := attachmentPolicyOf(engine).ValidateRefs(ctx, in, refs)
		spiAllowed := err == nil
		if spiAllowed != compatAllowed {
			return true, nil, err
		}
		// 两侧结论一致（特别是都拒绝）不算 mismatch
		return false, nil, nil
	})
}

// shadowCCReadonlyFields 抄送人字段权限影子比对：策略按各 ccTask 节点分别取
// ReadonlyFields(Action=cc) 并按 strictnessRank 合并后与 compat 合并结果比较。
func shadowCCReadonlyFields(ctx context.Context, engine WorkflowEngine, in FormPolicyInput, compatCC map[string]string,
	tasks []*model.WfTask, userID string, instance *model.WfInstance, procDef *model.WfProcess, rc *types.RuleChain,
	opts ...policyInputOption) {
	if !formPolicyShadowMode(engine) {
		return
	}
	shadowRun(ctx, engine, "readonly_fields", in, func(policy FormPolicy) (bool, []string, error) {
		spiCC, err := resolveCCFormPermissionsWithPolicy(ctx, engine, policy, instance, procDef, rc, tasks, userID, opts...)
		if err != nil {
			return false, nil, err
		}
		if policyStringMapsEqual(compatCC, spiCC) {
			return false, nil, nil
		}
		return true, policyStringMapDiffKeys(compatCC, spiCC), nil
	})
}

// ---- TaskService 影子调用辅助（构建 FormPolicyInput 后调用对应 shadow helper） ----

func (s *TaskServiceImpl) shadowTaskInput(ctx context.Context, scope *InstanceScope, task *model.WfTask,
	action string, vars map[string]any, opts ...policyInputOption) (FormPolicyInput, bool) {
	if !formPolicyShadowMode(s.workflowEngine) || task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return FormPolicyInput{}, false
	}
	var (
		instance *model.WfInstance
		procDef  *model.WfProcess
		rc       *types.RuleChain
		err      error
	)
	if scope != nil {
		instance, procDef, rc, err = loadPolicyDefinitionFromScope(ctx, scope, *task.ProcessInstanceID)
	} else {
		instance, procDef, rc, err = loadPolicyDefinitionFromEngine(ctx, s.workflowEngine, *task.ProcessInstanceID)
	}
	if err != nil {
		shadowSetupError(ctx, s.workflowEngine, shadowMethodForAction(action), FormPolicyInput{
			TaskID: task.ID, NodeID: task.TaskDefKey, Action: action,
		}, err)
		return FormPolicyInput{}, false
	}
	return buildFormPolicyInput(ctx, s.workflowEngine, scope, instance, procDef, rc,
		task.TaskDefKey, task.ID, task.TaskType, action, vars, opts...), true
}

// shadowMethodForAction 把调用动作映射为 shadow 指标方法名（仅日志/指标标签）。
func shadowMethodForAction(action string) string {
	switch action {
	case "detail", "detail-resubmit", "cc":
		return "readonly_fields"
	case "uploadAttachment", "approve", "reject", "complete", "transfer", "return",
		"delegate", "addSign", "reduceSign", "urge", "awaken", "reassign", "withdraw":
		return "allowed_actions"
	default:
		return "filter_variables"
	}
}

func (s *TaskServiceImpl) shadowFilterTaskVars(ctx context.Context, scope *InstanceScope, task *model.WfTask,
	action string, inputVars, compatFiltered map[string]any) {
	in, ok := s.shadowTaskInput(ctx, scope, task, action, inputVars)
	if !ok {
		return
	}
	shadowFilterVariables(ctx, s.workflowEngine, in, compatFiltered)
}

func (s *TaskServiceImpl) shadowFilterTaskKeys(ctx context.Context, scope *InstanceScope, task *model.WfTask,
	action string, probe map[string]any, compatAllowed map[string]bool) {
	in, ok := s.shadowTaskInput(ctx, scope, task, action, probe)
	if !ok {
		return
	}
	shadowFilterVariableKeys(ctx, s.workflowEngine, in, compatAllowed)
}

func (s *TaskServiceImpl) shadowAllowedTaskActions(ctx context.Context, scope *InstanceScope, task *model.WfTask,
	actionKey string, compatAP map[string]interface{}) {
	if !formPolicyShadowMode(s.workflowEngine) {
		return
	}
	in, ok := s.shadowTaskInput(ctx, scope, task, actionKey, parseTaskVariables(task.Variables), withoutFormSchema())
	if !ok {
		return
	}
	shadowAllowedActions(ctx, s.workflowEngine, in, compatAP)
}

func (s *TaskServiceImpl) shadowAllowedProcessActions(ctx context.Context, processID, actionKey string, compatAP map[string]interface{}) {
	if !formPolicyShadowMode(s.workflowEngine) {
		return
	}
	processService := s.workflowEngine.GetProcessService()
	if processService == nil {
		return
	}
	procDef, err := processService.Get(ctx, processID)
	if err != nil || procDef == nil {
		shadowSetupError(ctx, s.workflowEngine, "allowed_actions", FormPolicyInput{ProcessID: processID, Action: actionKey}, fmt.Errorf("get process: %v", err))
		return
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		shadowSetupError(ctx, s.workflowEngine, "allowed_actions", FormPolicyInput{ProcessID: processID, Action: actionKey}, fmt.Errorf("parse rule chain: %v", err))
		return
	}
	in := buildFormPolicyInput(ctx, s.workflowEngine, nil, nil, procDef, rc, "", "", "", actionKey, nil, withoutFormSchema())
	shadowAllowedActions(ctx, s.workflowEngine, in, compatAP)
}
