package service

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/rulego/api/types"
)

// 发起变量的数值归一：条件表达式里数值字面量不加引号（设计器对纯数字条件值直接
// 输出数值），变量侧却是字符串时 expr 求值类型失配（invalid operation: string > int），
// case 全部落空，实例静默走默认分支。外部表单（iframe 上报）与 API 集成发起都可能
// 送字符串数值，须在变量进入实例的入口按表单字段类型归一。

// numericFormVarTypes 表单字段里运行期产出数值的类型。gform-core 字段类型注册表
// 共 29 种（fieldFactory.ts），其中只有 number（数字输入）与 money（金额）由
// el-input-number 承载、提交值是数值（FieldRenderer.vue 两处同构）；无 slider/rate
// 等其它数值类型，date/select 等产出字符串、switch 产出布尔，从严不归一。
var numericFormVarTypes = map[string]struct{}{
	"number": {},
	"money":  {},
}

// numericFormVarPattern 数字字符串的整串格式：可选负号；整数部分非 0 即 [1-9] 开头
// （前导零编号、科学计数法、带空格的输入一律不转）。
var numericFormVarPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// numericFormVarMaxDigits 允许转换的最大有效数字位数：雪花 ID 一类的长数字串
// （19 位）不是数值语义，转了反而失真。
const numericFormVarMaxDigits = 15

// normalizeStartFormVars 按流程定义内联的表单 schema 归一发起变量（见
// normalizeNumericFormVars）。定义解析失败时原样返回——畸形 DSL 在部署链路已被
// 拦截，这里不重复报错。
func normalizeStartFormVars(vars map[string]interface{}, processDef *model.WfProcess) map[string]interface{} {
	out, _ := normalizeStartFormVarsChanged(vars, processDef)
	return out
}

// normalizeStartFormVarsChanged 同 normalizeStartFormVars，并报告是否有键被转换。
// 需要把结果重新序列化的调用方据此避免无谓改写：没有转换时保持原 JSON 不变。
func normalizeStartFormVarsChanged(vars map[string]interface{}, processDef *model.WfProcess) (map[string]interface{}, bool) {
	if processDef == nil || len(vars) == 0 {
		return vars, false
	}
	rc, err := processDef.ToRuleChain()
	if err != nil || rc == nil {
		return vars, false
	}
	return normalizeNumericFormVarsChanged(vars, rc)
}

// normalizeNumericFormVars 按流程定义内联表单 schema 的数值字段类型归一发起变量：
// 数值字段（number/money）的值若为整串匹配数字格式的字符串且有效数字位数不超限，
// 转成 float64（与 UI 表单提交经 JSON 解码后的数值类型一致）。其余键原样不动；
// 无表单 schema（引用型 formKey / 外部表单）、无变更时原样返回入参 map，不改调用方
// 传入的值。子表（subform）行的嵌套值不处理——子表的值是行对象数组，顶层键取到
// 的必是数组，天然不命中。
func normalizeNumericFormVars(vars map[string]interface{}, rc *types.RuleChain) map[string]interface{} {
	out, _ := normalizeNumericFormVarsChanged(vars, rc)
	return out
}

// normalizeNumericFormVarsChanged 同 normalizeNumericFormVars，并报告是否有键被转换。
func normalizeNumericFormVarsChanged(vars map[string]interface{}, rc *types.RuleChain) (map[string]interface{}, bool) {
	if len(vars) == 0 || rc == nil {
		return vars, false
	}
	numeric := formSchemaNumericKeys(rc)
	if len(numeric) == 0 {
		return vars, false
	}
	var out map[string]interface{}
	for k, v := range vars {
		if _, ok := numeric[k]; !ok {
			continue
		}
		s, ok := v.(string)
		if !ok || !numericFormVarPattern.MatchString(s) || numericFormDigits(s) > numericFormVarMaxDigits {
			continue
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			continue
		}
		// 首个命中才拷贝，未命中任何键时原样返回入参（不改调用方传入的 map）
		if out == nil {
			out = make(map[string]interface{}, len(vars))
			for k2, v2 := range vars {
				out[k2] = v2
			}
		}
		out[k] = f
	}
	if out == nil {
		return vars, false
	}
	return out, true
}

// formSchemaNumericKeys 从 ruleChain.additionalInfo.form 的字段树收集数值型字段的
// 数据键集合。下钻方式与 formSchemaFieldKeyMap/collectFormSchemaKeys 同构（栅格列/
// 卡片/页签/子表列），子表列的键登记无害：其顶层值是行对象数组，归一不命中。
func formSchemaNumericKeys(rc *types.RuleChain) map[string]struct{} {
	keys := map[string]struct{}{}
	ai, ok := rc.RuleChain.GetAdditionalInfo("form")
	if !ok {
		return keys
	}
	m, ok := ai.(map[string]interface{})
	if !ok {
		return keys
	}
	fields, ok := m["fields"].([]interface{})
	if !ok {
		return keys
	}
	collectNumericFormKeys(fields, keys)
	return keys
}

// collectNumericFormKeys 递归收集数值型叶子字段的数据键；容器（栅格列/卡片/页签/
// 子表列）与叶子同构处理，非对象/缺键条目跳过。
func collectNumericFormKeys(fields []interface{}, keys map[string]struct{}) {
	for _, f := range fields {
		m, ok := f.(map[string]interface{})
		if !ok {
			continue
		}
		if typ, _ := m["type"].(string); isNumericFormVarType(typ) {
			if field, _ := m["field"].(string); field != "" {
				keys[field] = struct{}{}
			}
		}
		if cols, ok := m["columns"].([]interface{}); ok {
			for _, c := range cols {
				cm, ok := c.(map[string]interface{})
				if !ok {
					continue
				}
				if sub, ok := cm["fields"].([]interface{}); ok {
					collectNumericFormKeys(sub, keys)
				}
			}
		}
		if sub, ok := m["fields"].([]interface{}); ok {
			collectNumericFormKeys(sub, keys)
		}
		if tabs, ok := m["tabs"].([]interface{}); ok {
			for _, t := range tabs {
				tm, ok := t.(map[string]interface{})
				if !ok {
					continue
				}
				if sub, ok := tm["fields"].([]interface{}); ok {
					collectNumericFormKeys(sub, keys)
				}
			}
		}
		if sub, ok := m["subFields"].([]interface{}); ok {
			collectNumericFormKeys(sub, keys)
		}
	}
}

func isNumericFormVarType(typ string) bool {
	_, ok := numericFormVarTypes[typ]
	return ok
}

// numericFormDigits 有效数字位数：去掉负号、小数点与整数部分的前导零后剩余的
// 数字个数（格式已由 numericFormVarPattern 保证，前导零只会出现在整数部分 "0"）。
func numericFormDigits(s string) int {
	s = strings.TrimPrefix(s, "-")
	s = strings.ReplaceAll(s, ".", "")
	for len(s) > 1 && s[0] == '0' {
		s = s[1:]
	}
	if s == "0" {
		return 0
	}
	return len(s)
}
