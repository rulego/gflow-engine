// This file centralizes actionPermissions parsing + the service-layer action
// gates and Return target validation for TaskServiceImpl.
//
// 节点配置解析抽成 resolveNodeActionPermissions，既供 GetProcessInstanceDetail
// 装配（前端按钮显隐），也供五个 service 入口
// （transfer/delegate/return/addSign/reduceSign）强制校验设计器显式 false。

package service

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// resolveNodeActionPermissions 返回某节点 additionalInfo.actionPermissions。
// lenient 版：任一加载/解析步骤失败都返回空 map，仅供 UI 装配等展示场景
// （GetProcessInstanceDetail 详情按钮显隐）；安全校验走 resolveNodeActionPermissionsStrict。
//
// 服务未注入（嵌入式半装配场景）同样返回空 map 降级，不允许 panic。
func resolveNodeActionPermissions(ctx context.Context, engine WorkflowEngine, instanceID, taskDefKey string) map[string]interface{} {
	if instanceID == "" || taskDefKey == "" || engine == nil {
		return map[string]interface{}{}
	}
	runtimeService := engine.GetRuntimeService()
	if runtimeService == nil {
		return map[string]interface{}{}
	}
	instance, err := runtimeService.GetProcessInstance(ctx, ActorFromCtx(ctx), instanceID)
	if err != nil || instance == nil {
		return map[string]interface{}{}
	}
	if instance.ProcessID == "" {
		return map[string]interface{}{}
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return map[string]interface{}{}
	}
	procDef, err := processService.Get(ctx, instance.ProcessID)
	if err != nil || procDef == nil {
		return map[string]interface{}{}
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return map[string]interface{}{}
	}
	node, ok := rc.GetNode(taskDefKey)
	if !ok {
		return map[string]interface{}{}
	}
	ap, ok := node.GetAdditionalInfo("actionPermissions")
	if !ok {
		return map[string]interface{}{}
	}
	v, ok := ap.(map[string]interface{})
	if !ok {
		return map[string]interface{}{}
	}
	return v
}

// resolveProcessActionPermissions 读取流程级 actionPermissions
// （ruleChain.additionalInfo，即设计器「高级设置」面板写入的发起人/审批人开关）。
// 附带返回解析后的链定义，供收回路径守卫复用，避免二次解析。
func resolveProcessActionPermissions(ctx context.Context, engine WorkflowEngine, processID string) (map[string]interface{}, *types.RuleChain, error) {
	if engine == nil || processID == "" {
		return nil, nil, fmt.Errorf("resolve process action permissions: invalid engine/process")
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return nil, nil, fmt.Errorf("resolve process action permissions: process service not injected")
	}
	procDef, err := processService.Get(ctx, processID)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve process action permissions: get process: %w", err)
	}
	if procDef == nil {
		return nil, nil, fmt.Errorf("resolve process action permissions: process not found")
	}
	rc, err := procDef.ToRuleChain()
	if err != nil {
		return nil, nil, fmt.Errorf("resolve process action permissions: parse rule chain: %w", err)
	}
	if rc == nil {
		return nil, nil, fmt.Errorf("resolve process action permissions: rule chain is nil")
	}
	if ap, ok := rc.RuleChain.GetAdditionalInfo("actionPermissions"); ok {
		if v, ok := ap.(map[string]interface{}); ok {
			return v, rc, nil
		}
		return nil, nil, fmt.Errorf("resolve process action permissions: invalid actionPermissions type")
	}
	return map[string]interface{}{}, rc, nil
}

// resolveNodeActionPermissionsStrict 与上方的 lenient 版同源，但解析失败返回 error
// 而非空 map。仅供 requireActionEnabled 做 fail-closed 校验：解析不出来说明无法判断
// 设计器是否显式禁用了某动作，此时拒绝执行，避免解析失败绕过设计器的显式 disable。
//
// 返回值语义：
//   - (nil, nil)：节点解析成功但未配置 actionPermissions 键 → 无显式禁用，放行；
//   - (map, nil)：解析出 actionPermissions；
//   - (nil, err)：实例/定义不存在、服务未注入、规则链解析失败、配置类型错误等。
func resolveNodeActionPermissionsStrict(ctx context.Context, engine WorkflowEngine, instanceID, taskDefKey string) (map[string]interface{}, error) {
	if instanceID == "" || taskDefKey == "" || engine == nil {
		return nil, fmt.Errorf("resolve action permissions: invalid instance/defKey/engine")
	}
	runtimeService := engine.GetRuntimeService()
	if runtimeService == nil {
		return nil, fmt.Errorf("resolve action permissions: runtime service not injected")
	}
	instance, err := runtimeService.GetProcessInstance(ctx, ActorFromCtx(ctx), instanceID)
	if err != nil {
		return nil, fmt.Errorf("resolve action permissions: get instance: %w", err)
	}
	if instance == nil {
		return nil, fmt.Errorf("resolve action permissions: instance not found")
	}
	if instance.ProcessID == "" {
		return nil, fmt.Errorf("resolve action permissions: instance has no process")
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return nil, fmt.Errorf("resolve action permissions: process service not injected")
	}
	procDef, err := processService.Get(ctx, instance.ProcessID)
	if err != nil {
		return nil, fmt.Errorf("resolve action permissions: get process: %w", err)
	}
	if procDef == nil {
		return nil, fmt.Errorf("resolve action permissions: process not found")
	}
	rc, err := procDef.ToRuleChain()
	if err != nil {
		return nil, fmt.Errorf("resolve action permissions: parse rule chain: %w", err)
	}
	if rc == nil {
		return nil, fmt.Errorf("resolve action permissions: rule chain is nil")
	}
	node, ok := rc.GetNode(taskDefKey)
	if !ok {
		return nil, fmt.Errorf("resolve action permissions: node %s not found", taskDefKey)
	}
	ap, ok := node.GetAdditionalInfo("actionPermissions")
	if !ok {
		return nil, nil
	}
	v, ok := ap.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("resolve action permissions: actionPermissions has wrong type")
	}
	return v, nil
}

// policyActionPermissionsForTaskSPI spi 模式下解析节点动作权限：加载实例/定义/链后
// 调用宿主 AllowedActions（Action=调用动作 key，NodeID=任务节点）；错误透传由调用方
// 包装为 fail-closed 拒绝。
func (s *TaskServiceImpl) policyActionPermissionsForTaskSPI(ctx context.Context, scope *InstanceScope, task *model.WfTask, actionKey string) (map[string]interface{}, error) {
	if task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" || task.TaskDefKey == "" {
		return nil, fmt.Errorf("resolve action permissions: invalid instance/defKey")
	}
	policy, err := activeFormPolicy(s.workflowEngine)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return map[string]interface{}{}, nil
	}
	var instance *model.WfInstance
	var procDef *model.WfProcess
	var rc *types.RuleChain
	if scope != nil {
		instance, procDef, rc, err = loadPolicyDefinitionFromScope(ctx, scope, *task.ProcessInstanceID)
	} else {
		instance, procDef, rc, err = loadPolicyDefinitionFromEngine(ctx, s.workflowEngine, *task.ProcessInstanceID)
	}
	if err != nil {
		return nil, err
	}
	// 与 compat 的 resolveNodeActionPermissionsStrict/requireActionEnabledInScope 对齐：
	// 节点在当前定义中不存在时 fail-closed 拒绝，不能落到空 AllowedActions 放行。
	if rc == nil {
		return nil, fmt.Errorf("resolve action permissions: rule chain is nil")
	}
	if _, ok := rc.GetNode(task.TaskDefKey); !ok {
		return nil, fmt.Errorf("resolve action permissions: node %s not found", task.TaskDefKey)
	}
	in := buildFormPolicyInput(ctx, s.workflowEngine, scope, instance, procDef, rc,
		task.TaskDefKey, task.ID, task.TaskType, actionKey, parseTaskVariables(task.Variables), withoutFormSchema())
	return policyAllowedActions(ctx, s.workflowEngine, policy, in)
}

// policyProcessActionPermissionsSPI spi 模式下解析流程级动作权限（NodeID="" 表示
// 流程级 ProcessConfig 口径，与详情 detail-starter 一致）。
func (s *TaskServiceImpl) policyProcessActionPermissionsSPI(ctx context.Context, processID, actionKey string) (map[string]interface{}, error) {
	return policyProcessActionPermissionsSPI(ctx, s.workflowEngine, processID, actionKey)
}

// policyProcessActionPermissionsSPI 流程级动作权限 SPI 解析（NodeID="" 口径），
// 供 TaskService 与 RuntimeService 的流程级动作门禁共用。
func policyProcessActionPermissionsSPI(ctx context.Context, engine WorkflowEngine, processID, actionKey string) (map[string]interface{}, error) {
	policy, err := activeFormPolicy(engine)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return map[string]interface{}{}, nil
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return nil, fmt.Errorf("process service not injected")
	}
	procDef, err := processService.Get(ctx, processID)
	if err != nil || procDef == nil {
		return nil, fmt.Errorf("get process: %w", err)
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return nil, fmt.Errorf("parse rule chain: %w", err)
	}
	in := buildFormPolicyInput(ctx, engine, nil, nil, procDef, rc, "", "", "", actionKey, nil, withoutFormSchema())
	return policyAllowedActions(ctx, engine, policy, in)
}

// resolveNodeFormPermissions 返回某节点 additionalInfo.formPermissions，
// 键已按提交变量口径（数据键）对齐；同时返回当前流程表单 schema 的数据键集合。
// 必须传入事务 scope：本函数在 WithInstanceTx 回调内调用，若走全局连接，
// SQLite 等单写锁数据库会与外层事务互等形成死锁。
//
// 键口径：设计器权限表以字段 id 为键，提交变量以数据键为键——经 form
// schema（ruleChain.additionalInfo.form）的 id→数据键映射换算归一，id 条目
// 与存量数据键条目指向同一字段时 id 层为准（与渲染器查找同口径）；映射
// 未命中的键视为已是数据键原样保留。无 form schema（外部表单等）时原样
// 返回，存量数据键配置行为不变。
func (s *TaskServiceImpl) resolveNodeFormPermissions(ctx context.Context, scope *InstanceScope, instanceID, taskDefKey string) (map[string]interface{}, map[string]struct{}, error) {
	emptyFP := map[string]interface{}{}
	emptySet := map[string]struct{}{}
	if scope == nil || instanceID == "" || taskDefKey == "" {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: invalid scope/instance/defKey: %w", ErrPermissionDenied)
	}
	instance, err := scope.Instances().Get(ctx, instanceID)
	if err != nil {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: get instance: %w", err)
	}
	if instance == nil || instance.ProcessID == "" {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: instance or process missing: %w", ErrPermissionDenied)
	}
	procDef, err := scope.Processes().Get(ctx, instance.ProcessID)
	if err != nil {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: get process: %w", err)
	}
	if procDef == nil {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: process not found: %w", ErrPermissionDenied)
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return emptyFP, emptySet, fmt.Errorf("resolve form permissions: parse rule chain: %v: %w", err, ErrPermissionDenied)
	}
	fields := s.effectiveFormSchemaFields(ctx, instance.TenantID, rc)
	dataKeys := formSchemaDataKeysFromFields(fields)
	node, ok := rc.GetNode(taskDefKey)
	if !ok || node == nil {
		return emptyFP, dataKeys, fmt.Errorf("resolve form permissions: node %s not found: %w", taskDefKey, ErrPermissionDenied)
	}
	fp, ok := node.GetAdditionalInfo("formPermissions")
	if !ok {
		return emptyFP, dataKeys, nil
	}
	v, ok := fp.(map[string]interface{})
	if !ok {
		return emptyFP, dataKeys, fmt.Errorf("resolve form permissions: formPermissions has wrong type: %w", ErrPermissionDenied)
	}
	if len(v) == 0 {
		return emptyFP, dataKeys, nil
	}
	for k, val := range v {
		perm, ok := val.(string)
		if !ok || (perm != "r" && perm != "w" && perm != "h") {
			return emptyFP, dataKeys, fmt.Errorf("resolve form permissions: formPermissions[%q] has invalid value: %w", k, ErrPermissionDenied)
		}
	}
	if len(fields) == 0 && formKeyOfRuleChain(rc) != "" {
		return emptyFP, dataKeys, fmt.Errorf("resolve form permissions: form schema unresolved for formKey %q: %w", formKeyOfRuleChain(rc), ErrPermissionDenied)
	}
	return normalizeFormPermissionKeys(v, formSchemaFieldKeyMapFromFields(fields)), dataKeys, nil
}

// initiatorFormRulesInScope 事务内按实例绑定定义收集发起人节点权限规则
// （defKey 为待修改任务的 TaskDefKey）。实例 / 定义读取失败返回错误
// （fail-closed，与 resolveNodeFormPermissions 同口径）；权限表缺失或畸形
// 降级为空规则——规则只用于剔除发起侧入参值，不因配置问题阻断业务。
func (s *TaskServiceImpl) initiatorFormRulesInScope(ctx context.Context, scope *InstanceScope, instanceID, defKey string) (initiatorFormRules, error) {
	if scope == nil || instanceID == "" {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: invalid scope/instance: %w", ErrPermissionDenied)
	}
	instance, err := scope.Instances().Get(ctx, instanceID)
	if err != nil {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: get instance: %w", err)
	}
	if instance == nil || instance.ProcessID == "" {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: instance or process missing: %w", ErrPermissionDenied)
	}
	procDef, err := scope.Processes().Get(ctx, instance.ProcessID)
	if err != nil {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: get process: %w", err)
	}
	if procDef == nil {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: process not found: %w", ErrPermissionDenied)
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return initiatorFormRules{}, fmt.Errorf("resolve initiator form rules: parse rule chain: %v: %w", err, ErrPermissionDenied)
	}
	fields := s.effectiveFormSchemaFields(ctx, instance.TenantID, rc)
	return collectInitiatorFormRules(fields, rc, defKey), nil
}

// formSchemaFields 取 ruleChain.additionalInfo.form 的顶层字段树；无 form 返回 nil。
func formSchemaFields(rc *types.RuleChain) []interface{} {
	if rc == nil {
		return nil
	}
	ai, ok := rc.RuleChain.GetAdditionalInfo("form")
	if !ok {
		return nil
	}
	m, ok := ai.(map[string]interface{})
	if !ok {
		return nil
	}
	fields, _ := m["fields"].([]interface{})
	return fields
}

// formSchemaFieldKeyMapFromFields 从字段树提取 field.id → field.field（数据键）映射。
// 递归下钻 grid.columns/card.fields/tabs.tabs/subFields，与设计器 flattenFormFields 同构。
func formSchemaFieldKeyMapFromFields(fields []interface{}) map[string]string {
	idToField := map[string]string{}
	collectFormSchemaKeys(fields, idToField)
	return idToField
}

// formSchemaFieldKeyMap 从 ruleChain.additionalInfo.form 的字段树提取 id→数据键映射。
func formSchemaFieldKeyMap(rc *types.RuleChain) map[string]string {
	return formSchemaFieldKeyMapFromFields(formSchemaFields(rc))
}

// formSchemaDataKeysFromFields 从字段树收集所有非空 field（数据键）。
func formSchemaDataKeysFromFields(fields []interface{}) map[string]struct{} {
	dataKeys := map[string]struct{}{}
	collectFormSchemaDataKeys(fields, dataKeys)
	return dataKeys
}

// formSchemaDataKeys 从 ruleChain.additionalInfo.form 的字段树收集数据键。
func formSchemaDataKeys(rc *types.RuleChain) map[string]struct{} {
	return formSchemaDataKeysFromFields(formSchemaFields(rc))
}

// walkFormSchemaFields 递归遍历字段树；容器（栅格列/卡片/页签/子表列）与叶子
// 同构处理，非对象条目跳过，每个对象条目回调 visit(id, field)。
func walkFormSchemaFields(fields []interface{}, visit func(id, field string)) {
	for _, f := range fields {
		m, ok := f.(map[string]interface{})
		if !ok {
			continue
		}
		id, _ := m["id"].(string)
		field, _ := m["field"].(string)
		visit(id, field)
		if cols, ok := m["columns"].([]interface{}); ok {
			for _, c := range cols {
				cm, ok := c.(map[string]interface{})
				if !ok {
					continue
				}
				if sub, ok := cm["fields"].([]interface{}); ok {
					walkFormSchemaFields(sub, visit)
				}
			}
		}
		if sub, ok := m["fields"].([]interface{}); ok {
			walkFormSchemaFields(sub, visit)
		}
		if tabs, ok := m["tabs"].([]interface{}); ok {
			for _, t := range tabs {
				tm, ok := t.(map[string]interface{})
				if !ok {
					continue
				}
				if sub, ok := tm["fields"].([]interface{}); ok {
					walkFormSchemaFields(sub, visit)
				}
			}
		}
		if sub, ok := m["subFields"].([]interface{}); ok {
			walkFormSchemaFields(sub, visit)
		}
	}
}

// collectFormSchemaKeys 收集字段树的 id→数据键映射；缺 id 或 field 的条目跳过。
func collectFormSchemaKeys(fields []interface{}, idToField map[string]string) {
	walkFormSchemaFields(fields, func(id, field string) {
		if id != "" && field != "" {
			idToField[id] = field
		}
	})
}

// collectFormSchemaDataKeys 收集字段树的所有非空数据键。
func collectFormSchemaDataKeys(fields []interface{}, dataKeys map[string]struct{}) {
	walkFormSchemaFields(fields, func(_, field string) {
		if field != "" {
			dataKeys[field] = struct{}{}
		}
	})
}

// normalizeFormPermissionKeys 把权限表键按 id→数据键映射归一到提交变量口径：
// 未命中的键原样保留，id 命中的条目换算为数据键并覆盖同名存量条目（id 层
// 为准）。两遍写入保证覆盖方向确定（map 遍历无序，单遍做不到）。映射为空
// 时原样返回（无 schema 或存量数据键表）。
func normalizeFormPermissionKeys(fp map[string]interface{}, idToField map[string]string) map[string]interface{} {
	if len(idToField) == 0 || len(fp) == 0 {
		return fp
	}
	out := make(map[string]interface{}, len(fp))
	for k, val := range fp {
		if _, ok := idToField[k]; ok {
			continue
		}
		out[k] = val
	}
	for k, val := range fp {
		if field, ok := idToField[k]; ok {
			out[field] = val
		}
	}
	return out
}

// normalizeDetailFormPermissions 详情出口的权限表归一：键换算回字段 id 口径
// （渲染器查找 id 键优先），存量数据键条目换算到对应字段 id，同字段 id 与
// 数据键条目并存时 id 层为准；既非字段 id、也换算不到 id 的键（已删字段的
// 陈旧配置）剔除——前端拿到干净表，数据键改名桥接不再在陈旧键上扩散。
// 映射为空（DSL 未内联 schema 的引用型表单/外部表单）时键换算无从进行，
// 退化为仅过滤非字符串值的原样透出，权限位不得因缺 schema 丢失。
func normalizeDetailFormPermissions(fp map[string]interface{}, idToField map[string]string) map[string]string {
	fieldToID := make(map[string]string, len(idToField))
	for id, field := range idToField {
		if _, dup := fieldToID[field]; !dup {
			fieldToID[field] = id
		}
	}
	out := make(map[string]string, len(fp))
	for k, val := range fp {
		s, ok := val.(string)
		if !ok {
			continue
		}
		if len(idToField) == 0 {
			out[k] = s
			continue
		}
		if _, isID := idToField[k]; isID {
			out[k] = s
			continue
		}
		if id, mapped := fieldToID[k]; mapped {
			// id 条目后到也不被数据键换算值盖回（map 遍历无序，双向都成立）
			if _, has := out[id]; !has {
				out[id] = s
			}
		}
	}
	return out
}

// resolveCCFormPermissions 抄送人视角的字段权限：从用户所在的 ccTask 行定位
// 抄送节点，取其 additionalInfo.formPermissions 归一后合并。抄送是只读知会，
// 'w' 无意义归一为 'r'；同一字段多节点配置不一致取最严（h > r）。
// tasks 须含历史行（CC 行创建即完成、活态实例也只在历史表可见）。
func resolveCCFormPermissions(rc *types.RuleChain, tasks []*model.WfTask, userID string) map[string]string {
	return resolveCCFormPermissionsWithFields(rc, formSchemaFields(rc), tasks, userID)
}

// resolveCCFormPermissionsWithFields 同 resolveCCFormPermissions，按给定字段树归一
// （供详情出口传入含模板 schema 的有效字段树）。
func resolveCCFormPermissionsWithFields(rc *types.RuleChain, fields []interface{}, tasks []*model.WfTask, userID string) map[string]string {
	if rc == nil || userID == "" {
		return nil
	}
	idToField := formSchemaFieldKeyMapFromFields(fields)
	merged := map[string]string{}
	found := false
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeCCTask ||
			t.Assignee == nil || *t.Assignee != userID || t.TaskDefKey == "" {
			continue
		}
		node, ok := rc.GetNode(t.TaskDefKey)
		if !ok {
			continue
		}
		ap, ok := node.GetAdditionalInfo("formPermissions")
		if !ok {
			continue
		}
		v, ok := ap.(map[string]interface{})
		if !ok || len(v) == 0 {
			continue
		}
		found = true
		for k, p := range normalizeDetailFormPermissions(v, idToField) {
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
		return nil
	}
	return merged
}

// strictnessRank 权限位收紧序：h(2) > r(1) > w(0)，合并多节点配置取更严者。
func strictnessRank(p string) int {
	switch p {
	case "h":
		return 2
	case "r":
		return 1
	default:
		return 0
	}
}

// requireActionEnabled 校验流程设计器是否在 actionPermissions 中显式禁用了某动作。
// 解析失败一律 fail-closed 拒绝：解析不出即无法证明设计器未禁用，放行等于绕过显式 disable。
// 仅供事务外调用（各入口在进锁前的校验段）；事务内调用走 requireActionEnabledInScope。
func (s *TaskServiceImpl) requireActionEnabled(ctx context.Context, task *model.WfTask, actionKey string) error {
	if task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return nil
	}
	if spiFormPolicyMode(s.workflowEngine) {
		ap, err := s.policyActionPermissionsForTaskSPI(ctx, nil, task, actionKey)
		if err != nil {
			return fmt.Errorf("cannot resolve action permissions for action %q: %v: %w", actionKey, err, ErrPermissionDenied)
		}
		if designerDisabled(ap, actionKey) {
			return fmt.Errorf("action %q disabled by designer on node %s: %w",
				actionKey, task.TaskDefKey, ErrPermissionDenied)
		}
		return nil
	}
	ap, err := resolveNodeActionPermissionsStrict(ctx, s.workflowEngine, *task.ProcessInstanceID, task.TaskDefKey)
	if err != nil {
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	if formPolicyShadowMode(s.workflowEngine) {
		s.shadowAllowedTaskActions(ctx, nil, task, actionKey, ap)
	}
	if designerDisabled(ap, actionKey) {
		return fmt.Errorf("action %q disabled by designer on node %s: %w",
			actionKey, task.TaskDefKey, ErrPermissionDenied)
	}
	return nil
}

// requireActionEnabledInScope 节点级动作开关校验的事务内版本：实例与流程定义
// 读取走 scope 连接——WithInstanceTx 回调内经默认连接读 wf_instance/wf_process
// 属于 tx 逃逸（单写库与外层事务互等）。判定口径与 requireActionEnabled 一致：
// 解析不出即 fail-closed 拒绝，节点未配置 actionPermissions 视为无显式禁用。
func (s *TaskServiceImpl) requireActionEnabledInScope(ctx context.Context, scope *InstanceScope, task *model.WfTask, actionKey string) error {
	if task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return nil
	}
	if scope == nil {
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	if spiFormPolicyMode(s.workflowEngine) {
		ap, err := s.policyActionPermissionsForTaskSPI(ctx, scope, task, actionKey)
		if err != nil {
			return fmt.Errorf("cannot resolve action permissions for action %q: %v: %w", actionKey, err, ErrPermissionDenied)
		}
		if designerDisabled(ap, actionKey) {
			return fmt.Errorf("action %q disabled by designer on node %s: %w",
				actionKey, task.TaskDefKey, ErrPermissionDenied)
		}
		return nil
	}
	instance, err := scope.Instances().Get(ctx, *task.ProcessInstanceID)
	if err != nil || instance == nil || instance.ProcessID == "" {
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	procDef, err := scope.Processes().Get(ctx, instance.ProcessID)
	if err != nil || procDef == nil {
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	node, ok := rc.GetNode(task.TaskDefKey)
	if !ok {
		return fmt.Errorf("cannot resolve action permissions for action %q: node %s not found: %w",
			actionKey, task.TaskDefKey, ErrPermissionDenied)
	}
	ap, ok := node.GetAdditionalInfo("actionPermissions")
	if !ok {
		if formPolicyShadowMode(s.workflowEngine) {
			s.shadowAllowedTaskActions(ctx, scope, task, actionKey, nil)
		}
		return nil
	}
	v, ok := ap.(map[string]interface{})
	if !ok {
		return fmt.Errorf("cannot resolve action permissions for action %q: actionPermissions has wrong type: %w",
			actionKey, ErrPermissionDenied)
	}
	if formPolicyShadowMode(s.workflowEngine) {
		s.shadowAllowedTaskActions(ctx, scope, task, actionKey, v)
	}
	if designerDisabled(v, actionKey) {
		return fmt.Errorf("action %q disabled by designer on node %s: %w",
			actionKey, task.TaskDefKey, ErrPermissionDenied)
	}
	return nil
}

// requireProcessActionEnabled 流程级动作开关：设计器把撤回等实例级动作的开关写在
// ruleChain.additionalInfo.actionPermissions，节点级配置里不存在，节点级校验拦不住。
// 须在实例行锁事务外调用——流程定义读取走默认连接，锁内调用属于 tx 逃逸（单写库
// 与外层事务互等）。解析失败记录根因后拒绝（fail-closed）。
func (s *TaskServiceImpl) requireProcessActionEnabled(ctx context.Context, processID, actionKey string) error {
	if spiFormPolicyMode(s.workflowEngine) {
		ap, err := s.policyProcessActionPermissionsSPI(ctx, processID, actionKey)
		if err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"process_id": processID,
				"action":     actionKey,
			}).Warn("resolve process action permissions failed")
			return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
		}
		if designerDisabled(ap, actionKey) {
			return fmt.Errorf("action %q disabled by designer: %w", actionKey, ErrPermissionDenied)
		}
		return nil
	}
	ap, _, err := resolveProcessActionPermissions(ctx, s.workflowEngine, processID)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"process_id": processID,
			"action":     actionKey,
		}).Warn("resolve process action permissions failed")
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	if formPolicyShadowMode(s.workflowEngine) {
		s.shadowAllowedProcessActions(ctx, processID, actionKey, ap)
	}
	if designerDisabled(ap, actionKey) {
		return fmt.Errorf("action %q disabled by designer: %w", actionKey, ErrPermissionDenied)
	}
	return nil
}

// formFieldWriteBlocked 判断字段是否被节点字段权限拦截：显式 r/h，或权限表
// 非空时 schema 内未配置的表单字段（缺省只读）。空权限表不限制任何字段。
func formFieldWriteBlocked(fp map[string]interface{}, formDataKeys map[string]struct{}, key string) bool {
	if len(fp) == 0 {
		return false
	}
	if perm, ok := fp[key].(string); ok && (perm == "r" || perm == "h") {
		return true
	}
	if _, isFormField := formDataKeys[key]; isFormField {
		if _, configured := fp[key]; !configured {
			return true
		}
	}
	return false
}

// filterVariablesByFormPermissions 按节点 formPermissions 过滤审批人提交的变量：
// 显式 r/h 与未配置的 schema 字段拦截，显式 w 与非表单键放行，空权限表不限制。
// spi 模式下由宿主 FormPolicy.FilterVariables 接管（Action=approve/reject/complete），
// 错误透传且保留哨兵；compat 走原内置逻辑。
func (s *TaskServiceImpl) filterVariablesByFormPermissions(ctx context.Context, scope *InstanceScope, task *model.WfTask, action string, vars map[string]interface{}) (map[string]interface{}, error) {
	if len(vars) == 0 || task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return vars, nil
	}
	if spiFormPolicyMode(s.workflowEngine) {
		policy, err := activeFormPolicy(s.workflowEngine)
		if err != nil {
			return nil, err
		}
		instance, procDef, rc, err := loadPolicyDefinitionFromScope(ctx, scope, *task.ProcessInstanceID)
		if err != nil {
			return nil, fmt.Errorf("form policy: resolve definition: %w", err)
		}
		if _, ok := rc.GetNode(task.TaskDefKey); !ok {
			return nil, fmt.Errorf("form policy: node %s not found: %w", task.TaskDefKey, ErrPermissionDenied)
		}
		in := buildFormPolicyInput(ctx, s.workflowEngine, scope, instance, procDef, rc,
			task.TaskDefKey, task.ID, task.TaskType, action, vars)
		filtered, _, err := policyFilterVariables(ctx, s.workflowEngine, policy, in, deepCopyPolicyMap(vars))
		if err != nil {
			return nil, fmt.Errorf("form policy: %w", err)
		}
		if filtered == nil {
			filtered = map[string]interface{}{}
		}
		return filtered, nil
	}
	fp, formDataKeys, fpErr := s.resolveNodeFormPermissions(ctx, scope, *task.ProcessInstanceID, task.TaskDefKey)
	if fpErr != nil {
		return nil, fpErr
	}
	if len(fp) == 0 {
		if formPolicyShadowMode(s.workflowEngine) {
			s.shadowFilterTaskVars(ctx, scope, task, action, vars, vars)
		}
		return vars, nil
	}
	filtered := make(map[string]interface{}, len(vars))
	for k, v := range vars {
		if formFieldWriteBlocked(fp, formDataKeys, k) {
			continue
		}
		filtered[k] = v
	}
	if formPolicyShadowMode(s.workflowEngine) {
		s.shadowFilterTaskVars(ctx, scope, task, action, vars, filtered)
	}
	return filtered, nil
}

// rejectFormPermissionWrite 变量接口的字段权限校验：只读/隐藏字段不允许办理人
// 经 SetTaskVariables/SetTaskVariable/RemoveTaskVariable 改写或删除——complete
// 提交侧已过滤，独立端点不设防会变成绕过通道。无配置不限制。
// 发起人的「待修改」任务（挂在开始节点）按发起人节点表拦 r/h 键。
func (s *TaskServiceImpl) rejectFormPermissionWrite(ctx context.Context, scope *InstanceScope, task *model.WfTask, keys ...string) error {
	if task == nil || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" || len(keys) == 0 {
		return nil
	}
	if spiFormPolicyMode(s.workflowEngine) {
		policy, err := activeFormPolicy(s.workflowEngine)
		if err != nil {
			return err
		}
		instance, procDef, rc, err := loadPolicyDefinitionFromScope(ctx, scope, *task.ProcessInstanceID)
		if err != nil {
			return fmt.Errorf("form policy: resolve definition: %w", ErrPermissionDenied)
		}
		if !IsStarterResubmitTask(task) {
			if _, ok := rc.GetNode(task.TaskDefKey); !ok {
				return fmt.Errorf("form policy: node %s not found: %w", task.TaskDefKey, ErrPermissionDenied)
			}
		}
		action := "variable-write"
		if IsStarterResubmitTask(task) {
			action = "resubmit"
		}
		probe := make(map[string]any, len(keys))
		for _, k := range keys {
			probe[k] = "<probe>"
		}
		in := buildFormPolicyInput(ctx, s.workflowEngine, scope, instance, procDef, rc,
			task.TaskDefKey, task.ID, task.TaskType, action, probe)
		filtered, readonly, err := policyFilterVariables(ctx, s.workflowEngine, policy, in, deepCopyPolicyMap(probe))
		if err != nil {
			return fmt.Errorf("form policy: %w", err)
		}
		for _, k := range keys {
			if _, ok := filtered[k]; !ok {
				return fmt.Errorf("variable %q is readonly by form permission: %w", k, ErrValidation)
			}
			// readonly 是写接口的权威拦截口径：resubmit 阶段宿主对含受限列的子表
			// 只剥离列（真实提交值）而保留键，探针字符串无法触发按列剥离，但会标记
			// readonly——这里必须一并检查，否则变量接口可整块改写子表越权（parity with compat）。
			if _, ro := readonly[k]; ro {
				return fmt.Errorf("variable %q is readonly by form permission: %w", k, ErrValidation)
			}
		}
		return nil
	}
	if IsStarterResubmitTask(task) {
		rules, err := s.initiatorFormRulesInScope(ctx, scope, *task.ProcessInstanceID, task.TaskDefKey)
		if err != nil {
			return err
		}
		if formPolicyShadowMode(s.workflowEngine) {
			probe := make(map[string]any, len(keys))
			compatAllowed := make(map[string]bool, len(keys))
			for _, k := range keys {
				probe[k] = "<probe>"
				_, blockedKey := rules.blockedKeys[k]
				_, blockedCols := rules.blockedCols[k]
				compatAllowed[k] = !blockedKey && !blockedCols
			}
			s.shadowFilterTaskKeys(ctx, scope, task, "resubmit", probe, compatAllowed)
		}
		return rules.rejectInitiatorBlockedVarKeys(keys...)
	}
	fp, formDataKeys, fpErr := s.resolveNodeFormPermissions(ctx, scope, *task.ProcessInstanceID, task.TaskDefKey)
	if fpErr != nil {
		return fpErr
	}
	if formPolicyShadowMode(s.workflowEngine) {
		probe := make(map[string]any, len(keys))
		compatAllowed := make(map[string]bool, len(keys))
		for _, k := range keys {
			probe[k] = "<probe>"
			compatAllowed[k] = len(fp) == 0 || !formFieldWriteBlocked(fp, formDataKeys, k)
		}
		s.shadowFilterTaskKeys(ctx, scope, task, "variable-write", probe, compatAllowed)
	}
	for _, k := range keys {
		if formFieldWriteBlocked(fp, formDataKeys, k) {
			return fmt.Errorf("variable %q is readonly by form permission: %w", k, ErrValidation)
		}
	}
	return nil
}

// hasCompletedTaskAtNode 判断实例中某节点是否存在已完成的 userTask 任务。
// 只查运行表：活跃实例的终态任务在实例归档前留在运行表，而 Return 仅对
// active 实例的任务可用，历史表查询在这里不可达也无必要。
func (s *TaskServiceImpl) hasCompletedTaskAtNode(ctx context.Context, scope *InstanceScope, instanceID, taskDefKey string) (bool, error) {
	wt := scope.Tx().WfTask
	var task model.WfTask
	err := wt.WithContext(ctx).
		Where(wt.ProcessInstanceID.Eq(instanceID)).
		Where(wt.TaskDefKey.Eq(taskDefKey)).
		Where(wt.TaskType.Eq(constants.TaskTypeUserTask)).
		Where(wt.Status.Eq(string(enums.TaskStatusCompleted))).
		Limit(1).
		Scan(&task)
	if err != nil {
		return false, fmt.Errorf("failed to query completed tasks at node %s: %w", taskDefKey, err)
	}
	return task.ID != "", nil
}

// requireReturnTarget 校验 Return 目标与操作人：
//   - 操作人须为当前任务受理人或候选人（scope 内判定）；
//   - 目标须为图内 userTask 节点、当前节点的拓扑上游且非当前节点自身，重执行
//     区域（target→self）不得穿过并行网关——与驳回回跳的部署期/运行期守卫同口径
//     （重入 fork 会向各分支重复派发任务，重入 join 会因兄弟分支消息不再到来而
//     永久等待）；
//   - 目标在本实例中已有完成的 userTask 任务（只退回已经运行过的节点）。
func (s *TaskServiceImpl) requireReturnTarget(ctx context.Context, scope *InstanceScope, graph *ChainGraph, task *model.WfTask, targetActivityID, userID string) error {
	if task == nil || task.ProcessInstanceID == nil {
		return nil
	}
	instanceID := *task.ProcessInstanceID
	selfDefKey := task.TaskDefKey

	// 1. 操作人须为当前任务受理人或候选人
	if !s.isReturnOperator(ctx, scope, task, userID) {
		return fmt.Errorf("return by non-assignee/non-candidate %s: %w", userID, ErrPermissionDenied)
	}

	// 2. 目标须为图内 userTask 节点
	if targetActivityID == "" || !graph.HasNode(targetActivityID) {
		return fmt.Errorf("return target %q is not in the process definition: %w", targetActivityID, ErrValidation)
	}
	if graph.NodeTypes[targetActivityID] != constants.NodeTypeUserTask {
		return fmt.Errorf("return target %q is not a user task node: %w", targetActivityID, ErrValidation)
	}

	// 3. 目标须为当前节点的上游且非当前节点自身
	if targetActivityID == selfDefKey {
		return fmt.Errorf("return target %q is the current node itself: %w", targetActivityID, ErrValidation)
	}
	if !graph.UpstreamReachable(selfDefKey, targetActivityID) {
		return fmt.Errorf("return target %q is not upstream of current node %q: %w", targetActivityID, selfDefKey, ErrValidation)
	}

	// 4. 重执行区域不得穿过并行网关
	if graph.RollbackRegionForked(targetActivityID, selfDefKey) {
		return fmt.Errorf("return path from %q to %q crosses a parallel gateway: %w", selfDefKey, targetActivityID, ErrValidation)
	}

	// 5. 目标在本实例中已有完成的任务
	exists, err := s.hasCompletedTaskAtNode(ctx, scope, instanceID, targetActivityID)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instanceID).
			Warn("failed to check completed tasks at return target")
		return fmt.Errorf("failed to resolve return target: %w", ErrPermissionDenied)
	}
	if !exists {
		return fmt.Errorf("return target %q has no completed task to return to: %w", targetActivityID, ErrValidation)
	}
	return nil
}

// returnTargetGraph 加载任务所属流程的规则链并构建拓扑视图，供回退目标校验与
// 重执行区域计算使用。定义缺失/解析失败返回错误（fail-closed）——无法证明目标
// 合法性时放行等于绕过流程约束。须在进入实例事务之前调用：事务内走非 tx 连接
// 读流程表，单写锁数据库会与外层事务互等。
func (s *TaskServiceImpl) returnTargetGraph(ctx context.Context, task *model.WfTask) (*ChainGraph, error) {
	const failReason = "cannot resolve process graph for return"
	if task == nil || task.ProcessID == "" || s.workflowEngine == nil {
		return nil, fmt.Errorf("%s: %w", failReason, ErrPermissionDenied)
	}
	procDef, err := s.workflowEngine.GetProcessService().Get(ctx, task.ProcessID)
	if err != nil || procDef == nil {
		return nil, fmt.Errorf("%s: %w", failReason, ErrPermissionDenied)
	}
	rc, err := procDef.ToRuleChain()
	if err != nil || rc == nil {
		return nil, fmt.Errorf("%s: %w", failReason, ErrPermissionDenied)
	}
	return BuildChainGraph(rc), nil
}

// returnRegionNodes 计算回退需要清理任务的重执行区域：从 target 正向可达、且能
// 到达 self 的审批节点与 AI 节点（含 target 与 self 自身），与驳回回跳的
// rejectResetNodes（components 层）同口径。AI 节点名下挂着人工兜底票，不清会让
// 重入沿旧的人工结论放行。区域外节点（如另一条并行分支）不在回流路径上，
// 其任务——尤其是仍在办理中的——必须保持原状，否则汇合点永远凑不齐。
// graph 为 nil 时退化为只返回两者自身。输出按节点 ID 排序保证确定性。
func returnRegionNodes(g *ChainGraph, target, self string) []string {
	if g == nil {
		out := make([]string, 0, 2)
		if target != "" {
			out = append(out, target)
		}
		if self != "" && self != target {
			out = append(out, self)
		}
		return out
	}
	return returnRegionNodesOf(g, target, self, func(nodeType string) bool {
		// waitTask 旧行不清，重走时会被旧 completed 行静默跳过
		return nodeType == constants.NodeTypeUserTask || nodeType == constants.NodeTypeAIAgent ||
			nodeType == constants.NodeTypeWaitTask
	})
}

// returnRegionSubProcessNodes 重执行区域内的子流程节点。重走会再次经过这些节点，
// 上一轮的子实例要先作废，否则重入时被当作已完成而跳过。
func returnRegionSubProcessNodes(g *ChainGraph, target, self string) []string {
	if g == nil {
		return nil
	}
	return returnRegionNodesOf(g, target, self, func(nodeType string) bool {
		return nodeType == constants.NodeTypeSubProcess
	})
}

// returnRegionNodesOf 取重执行区域（target 正向可达 ∩ self 反向可达，含两端）内
// 类型命中 keep 的节点，按节点 ID 排序。
func returnRegionNodesOf(g *ChainGraph, target, self string, keep func(nodeType string) bool) []string {
	reachableFromTarget := map[string]bool{target: true}
	queue := []string{target}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, next := range g.Forward[cur] {
			if !reachableFromTarget[next] {
				reachableFromTarget[next] = true
				queue = append(queue, next)
			}
		}
	}
	reachesSelf := map[string]bool{self: true}
	queue = []string{self}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, prev := range g.Backward[cur] {
			if !reachesSelf[prev] {
				reachesSelf[prev] = true
				queue = append(queue, prev)
			}
		}
	}
	seen := make(map[string]bool, 4)
	out := make([]string, 0, 4)
	add := func(id string) {
		if id == "" || seen[id] || !keep(g.NodeTypes[id]) {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	add(target)
	add(self)
	for id := range reachableFromTarget {
		if reachesSelf[id] {
			add(id)
		}
	}
	sort.Strings(out)
	return out
}

// buildReturnableNodes 装配当前办理人的可回退目标节点：从本实例已有完成任务的
// userTask 节点中，过滤出当前节点的拓扑上游、非当前节点自身、且重执行区域不穿
// 并行网关的节点，按最近完成在前排序。与 requireReturnTarget 写路径校验同口径，
// 前端回退弹窗据此直出选项，不再从 executions 自行推断。仅当前节点存在可办
// 任务且 return 按钮可见时调用。
func buildReturnableNodes(chain *types.RuleChain, tasks []*model.WfTask, selfDefKey string) []dto.ReturnableNode {
	if chain == nil || selfDefKey == "" {
		return nil
	}
	g := BuildChainGraph(chain)
	// 每节点取最近一次完成记录（按 defKey 去重，名称取最近一轮的任务名）
	type nodeLatest struct {
		name    string
		endedAt time.Time
	}
	latest := make(map[string]*nodeLatest, len(tasks))
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeUserTask || t.TaskDefKey == "" ||
			t.TaskDefKey == selfDefKey || t.Status != string(enums.TaskStatusCompleted) {
			continue
		}
		ended := time.Time{}
		if t.EndedAt != nil {
			ended = *t.EndedAt
		}
		cur, ok := latest[t.TaskDefKey]
		if !ok || ended.After(cur.endedAt) {
			latest[t.TaskDefKey] = &nodeLatest{name: t.Name, endedAt: ended}
		}
	}
	keys := make([]string, 0, len(latest))
	for k := range latest {
		keys = append(keys, k)
	}
	// 最近完成在前；同一时刻按 ID 兜底排序保证输出稳定
	sort.Slice(keys, func(i, j int) bool {
		if !latest[keys[i]].endedAt.Equal(latest[keys[j]].endedAt) {
			return latest[keys[i]].endedAt.After(latest[keys[j]].endedAt)
		}
		return keys[i] < keys[j]
	})
	out := make([]dto.ReturnableNode, 0, len(keys))
	for _, k := range keys {
		if !g.HasNode(k) || g.NodeTypes[k] != constants.NodeTypeUserTask {
			continue
		}
		if !g.UpstreamReachable(selfDefKey, k) {
			continue
		}
		if g.RollbackRegionForked(k, selfDefKey) {
			continue
		}
		out = append(out, dto.ReturnableNode{Key: k, Name: latest[k].name})
	}
	return out
}

// isReturnOperator 判断 userID 是否为当前任务的受理人或候选人。
// 候选池经 scope（tx-bound）读取——requireReturnTarget 在 WithInstanceTx 回调内执行，
// 若走默认 DAO（s.taskAssigneeDAO）会 tx 逃逸，SQLite 等单写锁数据库与外层事务互等死锁。
func (s *TaskServiceImpl) isReturnOperator(ctx context.Context, scope *InstanceScope, task *model.WfTask, userID string) bool {
	if userID == "" {
		return false
	}
	if task.Assignee != nil && *task.Assignee == userID {
		return true
	}
	if task.ProcessInstanceID == nil {
		return false
	}
	return s.isUserCandidateInScope(ctx, scope, task, userID)
}

// isUserCandidateInScope 在事务内展开候选池判断 userID 是否为候选人。
// role/department 经 identity 展开；identity 缺失或展开失败按非候选处理（fail-closed，
// 返回 false → 拒绝 return）。
func (s *TaskServiceImpl) isUserCandidateInScope(ctx context.Context, scope *InstanceScope, task *model.WfTask, userID string) bool {
	if scope == nil || task == nil || task.ProcessInstanceID == nil {
		return false
	}
	// 按当前任务行取候选池：同实例同节点重入/会签父子共享 TaskDefKey 时，
	// 历史任务的候选行仍在表里，按实例+节点聚合会把旧候选人算进本任务的资格。
	rows, err := scope.TaskAssignees().GetByTaskID(ctx, task.TenantID, task.ID)
	if err != nil {
		logrus.WithError(err).WithField("taskDefKey", task.TaskDefKey).
			Warn("failed to query task candidates in tx for return operator check; treating as non-candidate")
		return false
	}
	identity := s.workflowEngine.GetIdentityService()
	for _, c := range rows {
		if c == nil {
			continue
		}
		for _, m := range expandCandidateMembers(ctx, identity, task.TenantID, c.EntityType, c.EntityID) {
			if m == userID {
				return true
			}
		}
	}
	return false
}
