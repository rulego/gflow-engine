package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// FormSchemaResolver 表单模板 schema 解析器（宿主可选注入）。
// 流程定义只存 formKey 不内联 schema 时，引擎按租户 + 模板 code 取模板 schema JSON
// （gform FormSchema：{"fields":[...]}）；返回 false 按无 schema 降级。
type FormSchemaResolver interface {
	GetFormSchemaJSON(ctx context.Context, tenantID, formKey string) (string, bool)
}

type formSchemaResolverProvider interface {
	GetFormSchemaResolver() FormSchemaResolver
}

func formSchemaResolverOf(engine WorkflowEngine) FormSchemaResolver {
	if engine == nil {
		return nil
	}
	if p, ok := engine.(formSchemaResolverProvider); ok {
		return p.GetFormSchemaResolver()
	}
	return nil
}

// 发起人节点（startTask）additionalInfo.formPermissions：键为字段 id 或数据键，
// 只认显式 r/h——都表示发起人不可填；h 另表示发起人在详情 / 我的申请里看不到该值。
// 未列出的键一律放行（含不在表单 schema 里的外部键），w 与未知值忽略。

// initiatorFormRules 发起人节点权限表抽出的规则集（数据键口径）。
type initiatorFormRules struct {
	// 发起 / 重提 / 草稿阶段必须剔除的顶层数据键（r/h，含整子表单受限）
	blockedKeys map[string]struct{}
	// 子表单数据键 → 受限列的数据键集（容器未受限、列 r/h：按列剔除行内值）
	blockedCols map[string]map[string]struct{}
	// 发起人详情不可见的顶层数据键（仅 h）
	hiddenKeys map[string]struct{}
	// 子表单数据键 → 详情隐藏列的数据键集（仅 h）
	hiddenCols map[string]map[string]struct{}
}

func (r initiatorFormRules) hasRules() bool {
	return len(r.blockedKeys) > 0 || len(r.blockedCols) > 0 ||
		len(r.hiddenKeys) > 0 || len(r.hiddenCols) > 0
}

// initiatorFormPerm 取权限表中数据键的权限位：只认 r/h；w 不限制；非字符串与
// 未知值忽略（debug 日志），规则收集不因畸形条目失败。
func initiatorFormPerm(fp map[string]interface{}, key string) string {
	if key == "" {
		return ""
	}
	v, ok := fp[key]
	if !ok {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		logrus.WithField("key", key).Debug("initiator formPermissions entry is not a string; ignored")
		return ""
	}
	switch s {
	case "r", "h":
		return s
	case "w":
		return ""
	default:
		logrus.WithField("key", key).WithField("value", s).
			Debug("initiator formPermissions entry is invalid; ignored")
		return ""
	}
}

// startTaskNodeOf 取 type=startTask 的发起人节点；链里没有返回 nil。
func startTaskNodeOf(rc *types.RuleChain) *types.RuleNode {
	if rc == nil {
		return nil
	}
	for i := range rc.Metadata.Nodes {
		if rc.Metadata.Nodes[i].Type != constants.TaskTypeStartTask {
			continue
		}
		if node, ok := rc.GetNode(rc.Metadata.Nodes[i].Id); ok {
			return node
		}
		return nil
	}
	return nil
}

// initiatorScopePolicyAction 没有任务节点、按发起人节点表判定的策略动作
// （重提动作带任务节点时走节点分支，这里兜住不带节点的直连重提）。
func initiatorScopePolicyAction(action string) bool {
	switch action {
	case "start", "resubmit", "instance-variable", "detail-starter":
		return true
	}
	return false
}

// startTaskFormPermissionsOf 取发起人节点的 additionalInfo.formPermissions：
// defKey 非空（待修改任务的 TaskDefKey）按节点定位，节点不存在时回退到
// type=startTask 的节点；都取不到返回 nil。
func startTaskFormPermissionsOf(rc *types.RuleChain, defKey string) map[string]interface{} {
	if rc == nil {
		return nil
	}
	node := startTaskNodeOf(rc)
	if defKey != "" {
		if hit, ok := rc.GetNode(defKey); ok {
			node = hit
		}
	}
	if node == nil {
		return nil
	}
	if fp, ok := node.GetAdditionalInfo("formPermissions"); ok {
		if v, ok := fp.(map[string]interface{}); ok {
			return v
		}
	}
	return nil
}

// collectInitiatorFormRules 从发起人节点权限表收集规则（compat 口径）。
// 键经 id→数据键映射归一（与审批节点同口径）：id 条目换算为数据键，id 与数据键
// 条目并存时 id 层为准；映射未命中的键视为已是数据键。schema 解析不到时
// （内联表单缺失 / 模板解析失败）表里的 r/h 键按数据键直接生效。
func collectInitiatorFormRules(fields []interface{}, rc *types.RuleChain, defKey string) initiatorFormRules {
	raw := startTaskFormPermissionsOf(rc, defKey)
	if len(fields) == 0 {
		return initiatorRulesFromRawKeys(raw)
	}
	normalized := normalizeFormPermissionKeys(raw, formSchemaFieldKeyMapFromFields(fields))
	return collectInitiatorFormRulesFromPerm(fields, func(key string) string {
		return initiatorFormPerm(normalized, key)
	})
}

// initiatorRulesFromRawKeys 无 schema 时按权限表原始键生成规则：键直接当数据键
// （r/h 剔整键，h 另记隐藏）；表里也可能混有字段 id，命中不到字段时无害。
func initiatorRulesFromRawKeys(raw map[string]interface{}) initiatorFormRules {
	rules := initiatorFormRules{
		blockedKeys: map[string]struct{}{},
		blockedCols: map[string]map[string]struct{}{},
		hiddenKeys:  map[string]struct{}{},
		hiddenCols:  map[string]map[string]struct{}{},
	}
	for key := range raw {
		switch initiatorFormPerm(raw, key) {
		case "r":
			rules.blockedKeys[key] = struct{}{}
		case "h":
			rules.blockedKeys[key] = struct{}{}
			rules.hiddenKeys[key] = struct{}{}
		}
	}
	return rules
}

// collectInitiatorFormRulesFromPerm 按数据键权限位函数遍历字段树收集规则。
// 子表单容器受限登记整表；容器未受限时受限列按列登记（列数据键不进顶层键集）。
// 四个集合恒非 nil，调用方可直接判等或遍历。
func collectInitiatorFormRulesFromPerm(fields []interface{}, permOf func(dataKey string) string) initiatorFormRules {
	rules := initiatorFormRules{
		blockedKeys: map[string]struct{}{},
		blockedCols: map[string]map[string]struct{}{},
		hiddenKeys:  map[string]struct{}{},
		hiddenCols:  map[string]map[string]struct{}{},
	}
	var walk func(nodes []interface{}, inSubform bool)
	walk = func(nodes []interface{}, inSubform bool) {
		for _, raw := range nodes {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			field, _ := m["field"].(string)
			if field != "" && !inSubform {
				if perm := permOf(field); perm != "" {
					rules.blockedKeys[field] = struct{}{}
					if perm == "h" {
						rules.hiddenKeys[field] = struct{}{}
					}
				}
			}
			if subFields, ok := m["subFields"].([]interface{}); ok && field != "" && !inSubform {
				for _, sraw := range subFields {
					sm, ok := sraw.(map[string]interface{})
					if !ok {
						continue
					}
					sf, _ := sm["field"].(string)
					if sf == "" {
						continue
					}
					perm := permOf(sf)
					if perm == "" {
						continue
					}
					if rules.blockedCols[field] == nil {
						rules.blockedCols[field] = map[string]struct{}{}
					}
					rules.blockedCols[field][sf] = struct{}{}
					if perm == "h" {
						if rules.hiddenCols[field] == nil {
							rules.hiddenCols[field] = map[string]struct{}{}
						}
						rules.hiddenCols[field][sf] = struct{}{}
					}
				}
			}
			if cols, ok := m["columns"].([]interface{}); ok {
				for _, c := range cols {
					cm, ok := c.(map[string]interface{})
					if !ok {
						continue
					}
					if sub, ok := cm["fields"].([]interface{}); ok {
						walk(sub, inSubform)
					}
				}
			}
			if sub, ok := m["fields"].([]interface{}); ok {
				walk(sub, inSubform)
			}
			if tabs, ok := m["tabs"].([]interface{}); ok {
				for _, t := range tabs {
					tm, ok := t.(map[string]interface{})
					if !ok {
						continue
					}
					if sub, ok := tm["fields"].([]interface{}); ok {
						walk(sub, inSubform)
					}
				}
			}
		}
	}
	walk(fields, false)
	return rules
}

// initiatorHiddenRulesFromDetailPerms 由隐藏权限表构造详情剔值规则：表键是字段 id
// （宿主按 id 归一）时映到数据键，未命中 id 映射的键按数据键直接生效（无 id 字段、
// 外部表单、schema 不可用时宿主只能给数据键）；schema 完全不可用时整表键都按数据键
// 处理。子表单列按容器归组。
func initiatorHiddenRulesFromDetailPerms(fields []interface{}, hiddenByID map[string]string) initiatorFormRules {
	if len(hiddenByID) == 0 {
		return initiatorFormRules{}
	}
	if len(fields) == 0 {
		raw := make(map[string]interface{}, len(hiddenByID))
		for k, v := range hiddenByID {
			raw[k] = v
		}
		return initiatorRulesFromRawKeys(raw)
	}
	idToField := formSchemaFieldKeyMapFromFields(fields)
	dataKeys := formSchemaDataKeysFromFields(fields)
	hidden := make(map[string]struct{}, len(hiddenByID))
	for key := range hiddenByID {
		if field, ok := idToField[key]; ok && field != "" {
			hidden[field] = struct{}{}
			continue
		}
		if _, isDataKey := dataKeys[key]; isDataKey {
			hidden[key] = struct{}{}
		}
	}
	return collectInitiatorFormRulesFromPerm(fields, func(key string) string {
		if _, ok := hidden[key]; ok {
			return "h"
		}
		return ""
	})
}

// initiatorFormRulesFor 取流程定义的发起人节点规则：schema 走内联或宿主模板解析。
func initiatorFormRulesFor(ctx context.Context, engine WorkflowEngine, tenantID string, rc *types.RuleChain, defKey string) initiatorFormRules {
	if rc == nil {
		return initiatorFormRules{}
	}
	fields, _ := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(engine), tenantID, rc)
	return collectInitiatorFormRules(fields, rc, defKey)
}

// filterInitiatorFormVars 发起 / 重提 / 草稿阶段剔除发起人不可填字段的值：
//   - 顶层键受限（含整子表单 r/h）：删键；
//   - 子表单部分列受限：按列剔除每一行中的列值，保留其余列。
//
// 返回新 map 与是否发生变更；未命中规则时原样返回入参。
func filterInitiatorFormVars(vars map[string]interface{}, rules initiatorFormRules) (map[string]interface{}, bool) {
	if len(vars) == 0 || (len(rules.blockedKeys) == 0 && len(rules.blockedCols) == 0) {
		return vars, false
	}
	out := make(map[string]interface{}, len(vars))
	changed := false
	for k, v := range vars {
		if _, blocked := rules.blockedKeys[k]; blocked {
			changed = true
			continue
		}
		if cols, ok := rules.blockedCols[k]; ok {
			if filtered, rowChanged := stripSubformColumns(v, cols); rowChanged {
				out[k] = filtered
				changed = true
				continue
			}
		}
		out[k] = v
	}
	if !changed {
		return vars, false
	}
	return out, true
}

// stripHiddenKeysForStarter 发起人详情剔值：删 h 顶层键，子表单按列剔除 h 列。
// 原地修改入参（调用方持有本次请求独立解析的 map），返回是否发生剔除。
func stripHiddenKeysForStarter(vars map[string]interface{}, rules initiatorFormRules) (map[string]interface{}, bool) {
	if len(vars) == 0 || (len(rules.hiddenKeys) == 0 && len(rules.hiddenCols) == 0) {
		return vars, false
	}
	changed := false
	for k := range rules.hiddenKeys {
		if _, exists := vars[k]; exists {
			delete(vars, k)
			changed = true
		}
	}
	for k, cols := range rules.hiddenCols {
		if v, ok := vars[k]; ok {
			if filtered, rowChanged := stripSubformColumns(v, cols); rowChanged {
				vars[k] = filtered
				changed = true
			}
		}
	}
	return vars, changed
}

// stripSubformColumns 从子表单行数组里剔除指定列，不改入参。
func stripSubformColumns(v interface{}, cols map[string]struct{}) (interface{}, bool) {
	stripRow := func(row map[string]interface{}) (map[string]interface{}, bool) {
		var copied map[string]interface{}
		for col := range cols {
			if _, exists := row[col]; !exists {
				continue
			}
			if copied == nil {
				copied = make(map[string]interface{}, len(row))
				for k, val := range row {
					copied[k] = val
				}
			}
			delete(copied, col)
		}
		if copied == nil {
			return row, false
		}
		return copied, true
	}

	switch rows := v.(type) {
	case []interface{}:
		changed := false
		out := make([]interface{}, len(rows))
		for i, raw := range rows {
			row, ok := raw.(map[string]interface{})
			if !ok {
				out[i] = raw
				continue
			}
			if filtered, rowChanged := stripRow(row); rowChanged {
				out[i] = filtered
				changed = true
			} else {
				out[i] = raw
			}
		}
		if !changed {
			return v, false
		}
		return out, true
	case []map[string]interface{}:
		changed := false
		out := make([]map[string]interface{}, len(rows))
		for i, row := range rows {
			if filtered, rowChanged := stripRow(row); rowChanged {
				out[i] = filtered
				changed = true
			} else {
				out[i] = row
			}
		}
		if !changed {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

// rejectInitiatorBlockedVarKeys 写键校验：顶层受限键或含受限列的子表单键即拒。
func (r initiatorFormRules) rejectInitiatorBlockedVarKeys(keys ...string) error {
	for _, k := range keys {
		if _, blocked := r.blockedKeys[k]; blocked {
			return fmt.Errorf("variable %q is readonly by form permission (initiator restricted): %w", k, ErrValidation)
		}
		if _, hasCols := r.blockedCols[k]; hasCols {
			return fmt.Errorf("variable %q contains initiator-restricted subform column: %w", k, ErrValidation)
		}
	}
	return nil
}

// formKeyOfRuleChain 取 ruleChain.additionalInfo.formKey（模板引用型表单）。
func formKeyOfRuleChain(rc *types.RuleChain) string {
	if rc == nil {
		return ""
	}
	if ai, ok := rc.RuleChain.GetAdditionalInfo("formKey"); ok {
		if s, ok := ai.(string); ok {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

// resolveFormSchemaForRuleChain 取流程定义的有效表单字段树：内联 schema 优先，
// 无内联时按 formKey 调宿主解析器取模板 schema。第二个返回值为模板 schema 原文
// （内联命中时为空串，调用方沿用自己提取的 schema JSON）。
func resolveFormSchemaForRuleChain(ctx context.Context, resolver FormSchemaResolver, tenantID string, rc *types.RuleChain) ([]interface{}, string) {
	if fields := formSchemaFields(rc); len(fields) > 0 {
		return fields, ""
	}
	if resolver == nil || rc == nil {
		return nil, ""
	}
	formKey := formKeyOfRuleChain(rc)
	if formKey == "" {
		return nil, ""
	}
	raw, ok := resolver.GetFormSchemaJSON(ctx, tenantID, formKey)
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, ""
	}
	var schema map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, ""
	}
	fields, _ := schema["fields"].([]interface{})
	return fields, raw
}

func (s *RuntimeServiceImpl) effectiveFormSchemaFields(ctx context.Context, tenantID string, rc *types.RuleChain) []interface{} {
	fields, _ := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(s.workflowEngine), tenantID, rc)
	return fields
}

func (s *RuntimeServiceImpl) effectiveFormSchema(ctx context.Context, tenantID string, rc *types.RuleChain) ([]interface{}, string) {
	return resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(s.workflowEngine), tenantID, rc)
}

func (s *TaskServiceImpl) effectiveFormSchemaFields(ctx context.Context, tenantID string, rc *types.RuleChain) []interface{} {
	fields, _ := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(s.workflowEngine), tenantID, rc)
	return fields
}

// propagateSubformPermissions 子表单容器显式配 w 时，列内未显式配置的字段继承 w。
// 稀疏权限表缺省只读的语义下，整表可写必须让列也落到可写，否则列渲染成值文本。
func propagateSubformPermissions(fields []interface{}, out map[string]string) {
	var walk func(nodes []interface{})
	walk = func(nodes []interface{}) {
		for _, raw := range nodes {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			if subFields, ok := m["subFields"].([]interface{}); ok {
				id, _ := m["id"].(string)
				field, _ := m["field"].(string)
				containerKey := id
				if containerKey == "" {
					containerKey = field
				}
				if containerKey != "" && out[containerKey] == "w" {
					for _, sraw := range subFields {
						sm, ok := sraw.(map[string]interface{})
						if !ok {
							continue
						}
						sid, _ := sm["id"].(string)
						sf, _ := sm["field"].(string)
						subKey := sid
						if subKey == "" {
							subKey = sf
						}
						if subKey != "" {
							if _, exists := out[subKey]; !exists {
								out[subKey] = "w"
							}
						}
					}
				}
			}
			if cols, ok := m["columns"].([]interface{}); ok {
				for _, c := range cols {
					if cm, ok := c.(map[string]interface{}); ok {
						if sub, ok := cm["fields"].([]interface{}); ok {
							walk(sub)
						}
					}
				}
			}
			if sub, ok := m["fields"].([]interface{}); ok {
				walk(sub)
			}
			if tabs, ok := m["tabs"].([]interface{}); ok {
				for _, t := range tabs {
					if tm, ok := t.(map[string]interface{}); ok {
						if sub, ok := tm["fields"].([]interface{}); ok {
							walk(sub)
						}
					}
				}
			}
		}
	}
	walk(fields)
}

// processDefRuleChain 解析流程定义内联 ruleChain（失败/空定义返回 nil）。
func processDefRuleChain(processDef *model.WfProcess) *types.RuleChain {
	if processDef == nil {
		return nil
	}
	rc, err := processDef.ToRuleChain()
	if err != nil {
		return nil
	}
	return rc
}

// authorizeInstanceVarWrite 实例变量写接口前置：实例存在性、租户、属主与发起人
// 不可填字段一次校验（事务外执行，避免锁内再读流程定义）。
func (s *RuntimeServiceImpl) authorizeInstanceVarWrite(ctx context.Context, processInstanceID string, keys ...string) error {
	instance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return err
	}
	// 属主校验：实例变量写入与生命周期级变更同口径（发起人/管理员/系统），
	// 引擎内部级联经 CallingModeInternal 跳过。
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return err
	}
	return s.rejectInitiatorBlockedVarWrites(ctx, instance, keys...)
}

// rejectInitiatorBlockedVarWrites 实例变量写接口守卫：外部 API 不得改写发起人
// 不可填字段（r/h，或含受限列的子表单键）；内部调用模式（节点产物 / 自动化回写）放行。
func (s *RuntimeServiceImpl) rejectInitiatorBlockedVarWrites(ctx context.Context, instance *model.WfInstance, keys ...string) error {
	if instance == nil || instance.ProcessID == "" || len(keys) == 0 {
		return nil
	}
	if GetCallingMode(ctx) == CallingModeInternal || s.processDAO == nil {
		return nil
	}
	processDef, err := s.processDAO.Get(ctx, instance.ProcessID)
	if err != nil || processDef == nil {
		return nil
	}
	rc := processDefRuleChain(processDef)
	if rc == nil {
		return nil
	}
	if spiFormPolicyMode(s.workflowEngine) {
		policy, err := activeFormPolicy(s.workflowEngine)
		if err != nil {
			return err
		}
		probe := make(map[string]any, len(keys))
		for _, k := range keys {
			probe[k] = "<probe>"
		}
		in := buildFormPolicyInput(ctx, s.workflowEngine, nil, instance, processDef, rc,
			"", "", "", "instance-variable", probe)
		filtered, readonly, err := policyFilterVariables(ctx, s.workflowEngine, policy, in, deepCopyPolicyMap(probe))
		if err != nil {
			return fmt.Errorf("form policy: %w", err)
		}
		for _, k := range keys {
			if _, ok := filtered[k]; !ok {
				return fmt.Errorf("variable %q is readonly by form permission: %w", k, ErrValidation)
			}
			if _, ro := readonly[k]; ro {
				return fmt.Errorf("variable %q is readonly by form permission: %w", k, ErrValidation)
			}
		}
		return nil
	}
	rules := initiatorFormRulesFor(ctx, s.workflowEngine, instance.TenantID, rc, "")
	if formPolicyShadowMode(s.workflowEngine) {
		probe := make(map[string]any, len(keys))
		compatAllowed := make(map[string]bool, len(keys))
		for _, k := range keys {
			probe[k] = "<probe>"
			_, blockedKey := rules.blockedKeys[k]
			_, blockedCols := rules.blockedCols[k]
			compatAllowed[k] = !blockedKey && !blockedCols
		}
		in := buildFormPolicyInput(ctx, s.workflowEngine, nil, instance, processDef, rc,
			"", "", "", "instance-variable", probe)
		shadowFilterVariableKeys(ctx, s.workflowEngine, in, compatAllowed)
	}
	return rules.rejectInitiatorBlockedVarKeys(keys...)
}

// starterHiddenRulesForInstance 发起人视角隐藏剔值规则（实例 / 任务 / 历史读出口
// 共用，与详情同口径）：compat 按实例绑定定义的发起人节点表；SPI 走宿主
// detail-starter 只读表（仅取 h）。loaded=false 表示定义 / 策略不可用，读出口
// 放行不剔（详情主路径 fail-closed，辅助读出口不因单次解析故障整体不可用）。
func starterHiddenRulesForInstance(ctx context.Context, engine WorkflowEngine, tenantID, processID string) (initiatorFormRules, bool) {
	if engine == nil || processID == "" {
		return initiatorFormRules{}, false
	}
	processService := engine.GetProcessService()
	if processService == nil {
		return initiatorFormRules{}, false
	}
	procDef, err := processService.Get(ctx, processID)
	if err != nil || procDef == nil {
		return initiatorFormRules{}, false
	}
	rc := processDefRuleChain(procDef)
	if rc == nil {
		return initiatorFormRules{}, false
	}
	if spiFormPolicyMode(engine) {
		policy, perr := activeFormPolicy(engine)
		if perr != nil {
			logrus.WithError(perr).WithField("processId", processID).
				Warn("resolve form policy for starter hidden fields failed; skip stripping")
			return initiatorFormRules{}, false
		}
		fields, _ := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(engine), tenantID, rc)
		in := buildFormPolicyInput(ctx, engine, nil, nil, procDef, rc, "", "", "", "detail-starter", nil)
		fp, ferr := policyReadonlyFields(ctx, engine, policy, in)
		if ferr != nil {
			logrus.WithError(ferr).WithField("processId", processID).
				Warn("form policy readonly fields for starter hidden fields failed; skip stripping")
			return initiatorFormRules{}, false
		}
		hidden := map[string]string{}
		for k, v := range fp {
			if v == "h" {
				hidden[k] = "h"
			}
		}
		return initiatorHiddenRulesFromDetailPerms(fields, hidden), true
	}
	fields, _ := resolveFormSchemaForRuleChain(ctx, formSchemaResolverOf(engine), tenantID, rc)
	return collectInitiatorFormRules(fields, rc, ""), true
}

// starterViewsRestricted 发起人且名下无在办审批任务（自审豁免）：实例 / 任务 / 历史
// 读出口按发起人节点表剔 h 值的前提。tasks 为实例运行表任务全集（终态 / 草稿实例
// 无在办任务，传 nil）。
func starterViewsRestricted(instance *model.WfInstance, userID string, tasks []*model.WfTask) bool {
	if instance == nil || userID == "" {
		return false
	}
	if instance.StartUserID == userID {
		return !holdsActiveApprovalTask(tasks, userID)
	}
	// 待修改任务被改派给代理：代理人按发起人视角查看
	for _, t := range tasks {
		if t == nil || t.Assignee == nil || *t.Assignee != userID {
			continue
		}
		if IsStarterResubmitTask(t) && t.Status != string(enums.TaskStatusPending) {
			return true
		}
	}
	return false
}

// starterViewRestrictedFor 读出口的发起人视角判定：先按发起人身份短路，非发起人
// 且未持有待修改任务的用户不加载任务全集。store 为 nil 或实例不在办时无任务。
func starterViewRestrictedFor(ctx context.Context, store TaskStore, instance *model.WfInstance, userID string) bool {
	if instance == nil || userID == "" {
		return false
	}
	if instance.StartUserID == userID {
		return !holdsActiveApprovalTask(starterViewTasksFromStore(ctx, store, instance, userID), userID)
	}
	return starterViewsRestricted(instance, userID, starterViewTasksFromStore(ctx, store, instance, userID))
}

// holdsActiveApprovalTask userID 名下是否存在在办审批任务（active/suspended 且非
// 「待修改」）：发起人兼审批人时正以审批人身份办事，按审批节点表查看。
func holdsActiveApprovalTask(tasks []*model.WfTask, userID string) bool {
	for _, t := range tasks {
		if t == nil || t.Assignee == nil || *t.Assignee != userID || IsStarterResubmitTask(t) {
			continue
		}
		if t.Status == string(enums.TaskStatusActive) || t.Status == string(enums.TaskStatusSuspended) {
			return true
		}
	}
	return false
}

// starterViewTasksFromStore 在办实例（active/suspended）里指派给 userID 的运行表任务；
// 判定只看 Assignee=userID 的行（在办审批/待修改任务），不再加载整实例全部历史任务。
// store 为 nil 或实例不在办时返回 nil；查询失败按无在办任务处理（剔值方向安全）。
func starterViewTasksFromStore(ctx context.Context, store TaskStore, instance *model.WfInstance, userID string) []*model.WfTask {
	if store == nil || instance == nil || userID == "" ||
		(instance.Status != string(enums.InstanceStatusActive) && instance.Status != string(enums.InstanceStatusSuspended)) {
		return nil
	}
	tasks, err := listAllTasks(ctx, store, &dto.TaskQuery{
		InstanceID: &instance.ID,
		Assignee:   userID,
	})
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instance.ID).
			Warn("list tasks for starter view check failed; treat as no active approval task")
		return nil
	}
	return tasks
}
