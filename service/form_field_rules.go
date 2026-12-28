package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rulego/gflow-engine/model"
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

// 字段级「填写人」规则（form schema 字段 fillableBy = "approver"，仅审批人填写）：
// 发起 / 退回重提不可写；审批节点缺省可写（节点显式 r/h 优先）；容器规则向后代继承。

// formFieldRules 从表单 schema 字段树抽出的字段级填写人规则集。
type formFieldRules struct {
	// 发起 / 重提阶段必须剔除的顶层数据键（整字段或整子表单仅审批人）
	initiatorBlockedKeys map[string]struct{}
	// 审批阶段缺省可写（w）的顶层数据键：仅审批人字段 + 含仅审批人列的子表单键
	approverDefaultWritableKeys map[string]struct{}
	// 详情权限表补 w 的键集合：字段 id 优先，缺 id 回退数据键
	approverOnlyFieldKeys map[string]struct{}
	// 子表单数据键 → 仅审批人列的数据键集合（部分列仅审批人时按列剔除）
	subApproverOnlyCols map[string]map[string]struct{}
}

func newFormFieldRules() formFieldRules {
	return formFieldRules{
		initiatorBlockedKeys:        map[string]struct{}{},
		approverDefaultWritableKeys: map[string]struct{}{},
		approverOnlyFieldKeys:       map[string]struct{}{},
		subApproverOnlyCols:         map[string]map[string]struct{}{},
	}
}

func (r formFieldRules) hasInitiatorRules() bool {
	return len(r.initiatorBlockedKeys) > 0 || len(r.subApproverOnlyCols) > 0
}

// collectFormFieldRulesFromFields 从字段树收集填写人规则（容器 fillableBy 向后代继承）。
func collectFormFieldRulesFromFields(fields []interface{}) formFieldRules {
	rules := newFormFieldRules()
	var walk func(nodes []interface{}, inheritedApproverOnly, inSubform bool)
	walk = func(nodes []interface{}, inheritedApproverOnly, inSubform bool) {
		for _, raw := range nodes {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			id, _ := m["id"].(string)
			field, _ := m["field"].(string)
			fillableBy, _ := m["fillableBy"].(string)
			approverOnly := inheritedApproverOnly || fillableBy == "approver"

			if approverOnly {
				detailKey := id
				if detailKey == "" {
					detailKey = field
				}
				if detailKey != "" {
					rules.approverOnlyFieldKeys[detailKey] = struct{}{}
				}
				if field != "" && !inSubform {
					rules.initiatorBlockedKeys[field] = struct{}{}
					rules.approverDefaultWritableKeys[field] = struct{}{}
				}
			}

			if subFields, ok := m["subFields"].([]interface{}); ok {
				// 子表单容器：扫描列级仅审批人配置
				cols := map[string]struct{}{}
				for _, sraw := range subFields {
					sm, ok := sraw.(map[string]interface{})
					if !ok {
						continue
					}
					sf, _ := sm["field"].(string)
					sFillable, _ := sm["fillableBy"].(string)
					sApproverOnly := approverOnly || sFillable == "approver"
					if sApproverOnly && sf != "" {
						cols[sf] = struct{}{}
					}
				}
				if field != "" && !approverOnly && len(cols) > 0 {
					// 子表单本体不整体受限，但含仅审批人列：发起阶段按列剔除；
					// 审批阶段该子表单键缺省可写，避免被稀疏节点权限表整块拦掉
					rules.approverDefaultWritableKeys[field] = struct{}{}
					rules.subApproverOnlyCols[field] = cols
				}
				// 递归子表列（登记列字段 id 到 approverOnlyFieldKeys；inSubform 防止
				// 列数据键被误登记为顶层数据键）
				walk(subFields, approverOnly, true)
			}

			if cols, ok := m["columns"].([]interface{}); ok {
				for _, c := range cols {
					cm, ok := c.(map[string]interface{})
					if !ok {
						continue
					}
					if sub, ok := cm["fields"].([]interface{}); ok {
						walk(sub, approverOnly, inSubform)
					}
				}
			}
			if sub, ok := m["fields"].([]interface{}); ok {
				walk(sub, approverOnly, inSubform)
			}
			if tabs, ok := m["tabs"].([]interface{}); ok {
				for _, t := range tabs {
					tm, ok := t.(map[string]interface{})
					if !ok {
						continue
					}
					if sub, ok := tm["fields"].([]interface{}); ok {
						walk(sub, approverOnly, inSubform)
					}
				}
			}
		}
	}
	walk(fields, false, false)
	return rules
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

// filterInitiatorApproverOnlyVarsWithRules 发起 / 退回重提阶段剔除「仅审批人填写」字段值：
//   - 整字段 / 整子表单仅审批人：删顶层键；
//   - 子表单仅部分列仅审批人：按列剔除每一行中的列值，保留其余列。
//
// 返回新 map 与是否发生变更；未命中规则或无需变更时原样返回入参。
func filterInitiatorApproverOnlyVarsWithRules(vars map[string]interface{}, rules formFieldRules) (map[string]interface{}, bool) {
	if len(vars) == 0 || !rules.hasInitiatorRules() {
		return vars, false
	}
	out := make(map[string]interface{}, len(vars))
	changed := false
	for k, v := range vars {
		if _, blocked := rules.initiatorBlockedKeys[k]; blocked {
			changed = true
			continue
		}
		if cols, ok := rules.subApproverOnlyCols[k]; ok {
			if filtered, rowChanged := stripApproverOnlySubformCols(v, cols); rowChanged {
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

// stripApproverOnlySubformCols 从子表单行数组里剔除指定列，不改入参。
func stripApproverOnlySubformCols(v interface{}, cols map[string]struct{}) (interface{}, bool) {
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

// approvalNodeFormPermissionsFromFields 审批节点详情下发的字段权限表：
// 在节点 formPermissions（归一化到字段 id 键）基础上，对未显式配置的
// 「仅审批人填写」字段补 'w'（缺省可编辑）；显式 r/h 仍尊重节点配置。
// 子表单整表配 w 时列内字段缺省继承 w（列显式配置优先）。
func approvalNodeFormPermissionsFromFields(fields []interface{}, rawFP map[string]interface{}, hasRawFP bool) map[string]string {
	idToField := formSchemaFieldKeyMapFromFields(fields)
	out := map[string]string{}
	if hasRawFP && len(rawFP) > 0 {
		out = normalizeDetailFormPermissions(rawFP, idToField)
	}
	rules := collectFormFieldRulesFromFields(fields)
	for key := range rules.approverOnlyFieldKeys {
		if _, exists := out[key]; exists {
			continue
		}
		// 节点显式配置了该字段（原表可能以数据键落盘）则尊重显式配置
		if hasRawFP {
			if _, ok := rawFP[key]; ok {
				continue
			}
			if dataKey, ok := idToField[key]; ok {
				if _, ok := rawFP[dataKey]; ok {
					continue
				}
			}
		}
		out[key] = "w"
	}
	propagateSubformPermissions(fields, out)
	return out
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

// authorizeInstanceVarWrite 实例变量写接口前置：实例存在性、租户、属主与字段级
// 仅审批人规则一次校验（事务外执行，避免锁内再读流程定义）。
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
	return s.rejectApproverOnlyInstanceVarWrites(ctx, instance, keys...)
}

// rejectApproverOnlyInstanceVarWrites 实例变量写接口守卫：外部 API 不得改写
// 仅审批人字段（或含仅审批人列的子表单键）；内部调用模式（节点产物 / 自动化回写）放行。
func (s *RuntimeServiceImpl) rejectApproverOnlyInstanceVarWrites(ctx context.Context, instance *model.WfInstance, keys ...string) error {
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
				return fmt.Errorf("variable %q is readonly by form permission (approver-only field): %w", k, ErrValidation)
			}
			if _, ro := readonly[k]; ro {
				return fmt.Errorf("variable %q is readonly by form permission (approver-only field): %w", k, ErrValidation)
			}
		}
		return nil
	}
	fields := s.effectiveFormSchemaFields(ctx, instance.TenantID, rc)
	if formPolicyShadowMode(s.workflowEngine) {
		probe := make(map[string]any, len(keys))
		for _, k := range keys {
			probe[k] = "<probe>"
		}
		in := buildFormPolicyInput(ctx, s.workflowEngine, nil, instance, processDef, rc,
			"", "", "", "instance-variable", probe)
		rules := collectFormFieldRulesFromFields(fields)
		compatAllowed := make(map[string]bool, len(keys))
		for _, k := range keys {
			_, blocked := rules.initiatorBlockedKeys[k]
			_, hasCols := rules.subApproverOnlyCols[k]
			if !blocked && !hasCols {
				compatAllowed[k] = true
			}
		}
		shadowFilterVariableKeys(ctx, s.workflowEngine, in, compatAllowed)
	}
	return rejectApproverOnlyVarKeys(fields, keys...)
}

// rejectApproverOnlyVarKeys 按字段树规则校验写键：命中仅审批人字段或含仅审批人列的子表单键即拒。
func rejectApproverOnlyVarKeys(fields []interface{}, keys ...string) error {
	rules := collectFormFieldRulesFromFields(fields)
	for _, k := range keys {
		if _, blocked := rules.initiatorBlockedKeys[k]; blocked {
			return fmt.Errorf("variable %q is readonly by form permission (approver-only field): %w", k, ErrValidation)
		}
		if _, hasCols := rules.subApproverOnlyCols[k]; hasCols {
			return fmt.Errorf("variable %q contains approver-only subform field: %w", k, ErrValidation)
		}
	}
	return nil
}
