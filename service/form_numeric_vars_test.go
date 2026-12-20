package service

// 发起变量数值归一的纯函数测试：只动「数值型字段（number/money）+ 整串数字格式
// 字符串 + 有效位数不超限」三条件全满足的键，其余一律原样。

import (
	"testing"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"
)

// numericFormChain 表单 schema：顶层数值字段、卡片内嵌数值字段、非数值字段对照、
// 子表（列是数值字段，但子表的值是行对象数组，不参与归一）。
func numericFormChain() *types.RuleChain {
	form := map[string]interface{}{
		"fields": []interface{}{
			map[string]interface{}{"id": "f_amount", "field": "amount", "type": "number"},
			map[string]interface{}{"id": "f_fee", "field": "fee", "type": "money"},
			map[string]interface{}{"id": "f_note", "field": "note", "type": "input"},
			map[string]interface{}{
				"id": "card_1", "type": "card",
				"fields": []interface{}{
					map[string]interface{}{"id": "f_cardnum", "field": "cardnum", "type": "number"},
				},
			},
			map[string]interface{}{
				"id": "sub_1", "field": "rows", "type": "subform",
				"subFields": []interface{}{
					map[string]interface{}{"id": "f_qty", "field": "qty", "type": "number"},
				},
			},
		},
	}
	return formSchemaChain(form)
}

// 数值字段的合法数字字符串转 float64，非数值字段原样；首层容器内的数值字段同口径。
func TestNormalizeNumericFormVars_ConvertsNumericFields(t *testing.T) {
	vars := map[string]interface{}{
		"amount":  "1500",
		"fee":     "12.50",
		"cardnum": "3",
		"note":    "500",
		"other":   "7",
	}
	out := normalizeNumericFormVars(vars, numericFormChain())
	require.Equal(t, float64(1500), out["amount"])
	require.Equal(t, float64(12.5), out["fee"])
	require.Equal(t, float64(3), out["cardnum"])
	require.Equal(t, "500", out["note"], "input 字段的数字串必须原样保留")
	require.Equal(t, "7", out["other"], "schema 外的键原样保留")
	// 不改调用方传入的 map
	require.Equal(t, "1500", vars["amount"])
	require.Equal(t, "12.50", vars["fee"])
}

// 从严边界：前导零编号、超长数字串、科学计数法、空白、非法格式一律不转。
func TestNormalizeNumericFormVars_StrictBoundaries(t *testing.T) {
	cases := []struct {
		name  string
		value interface{}
		conv  bool // true=应转数值 false=原样
	}{
		{"leading_zero_serial", "007", false},
		{"sixteen_digits_snowflake", "1234567890123456", false},
		{"fifteen_digits_ok", "123456789012345", true},
		{"scientific", "1.5e3", false},
		{"negative_decimal", "-0.5", true},
		{"plus_sign", "+500", false},
		{"trailing_space", "500 ", false},
		{"leading_space", " 500", false},
		{"inner_space", "5 00", false},
		{"empty_string", "", false},
		{"plain_zero", "0", true},
		{"negative_zero", "-0", true},
		{"trailing_dot", "500.", false},
		{"leading_dot", ".5", false},
		{"bool_value", true, false},
		{"array_value", []interface{}{"500"}, false},
		{"number_value", 500.0, false},
		{"nil_value", nil, false},
		{"cjk_digits", "５００", false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			out := normalizeNumericFormVars(map[string]interface{}{"amount": tc.value}, numericFormChain())
			if tc.conv {
				require.IsType(t, float64(0), out["amount"], "%v 应转为数值", tc.value)
			} else {
				require.Equal(t, tc.value, out["amount"], "%v 应原样保留", tc.value)
			}
		})
	}
}

// 子表行的嵌套值不处理：顶层键 rows 的值是行对象数组，行内的数字串保持原样。
func TestNormalizeNumericFormVars_SubformRowsUntouched(t *testing.T) {
	rows := []interface{}{
		map[string]interface{}{"qty": "2", "name": "item"},
	}
	out := normalizeNumericFormVars(map[string]interface{}{"rows": rows}, numericFormChain())
	require.Equal(t, rows, out["rows"])
}

// 无表单 schema / 空变量时原样返回，不产生新 map。
func TestNormalizeNumericFormVars_NoFormReturnsAsIs(t *testing.T) {
	vars := map[string]interface{}{"amount": "1500"}
	require.Equal(t, vars, normalizeNumericFormVars(vars, &types.RuleChain{}))
	require.Equal(t, vars, normalizeNumericFormVars(vars, nil))
	require.Nil(t, normalizeNumericFormVars(nil, numericFormChain()))
	require.Empty(t, normalizeNumericFormVars(map[string]interface{}{}, numericFormChain()))
	// 没有任何键命中时不拷贝：返回与入参相同的 map
	require.Equal(t, map[string]interface{}{"note": "1"}, normalizeNumericFormVars(map[string]interface{}{"note": "1"}, numericFormChain()))
}

// normalizeStartFormVars 入口封装：设计器 envelope 定义里的内联 schema 生效；
// 畸形定义 / 引用型 formKey（无内联 schema）原样返回。
func TestNormalizeStartFormVars_FromProcessDefinition(t *testing.T) {
	def := `{
	  "form": {"fields":[{"id":"f_amount","field":"amount","type":"number"}]},
	  "ruleChain": {"id":"c1"},
	  "metadata": {"nodes":[{"id":"a","type":"userTask"}]}
	}`
	out := normalizeStartFormVars(map[string]interface{}{"amount": "1500"}, &model.WfProcess{DefinitionJSON: def})
	require.Equal(t, float64(1500), out["amount"])

	// 无内联 schema（引用型表单）原样返回
	refOnly := `{"ruleChain":{"id":"c1"},"metadata":{"nodes":[]}}`
	vars := map[string]interface{}{"amount": "1500"}
	require.Equal(t, vars, normalizeStartFormVars(vars, &model.WfProcess{DefinitionJSON: refOnly}))

	// 畸形定义 / 空定义 / nil 定义原样返回
	require.Equal(t, vars, normalizeStartFormVars(vars, &model.WfProcess{DefinitionJSON: `{invalid}`}))
	require.Equal(t, vars, normalizeStartFormVars(vars, &model.WfProcess{DefinitionJSON: ""}))
	require.Equal(t, vars, normalizeStartFormVars(vars, nil))
}

// Changed 变体只在确有键被转换时报告 true：调用方据此决定是否改写持久化的变量
// JSON，避免无转换时的解析—序列化往返。
func TestNormalizeNumericFormVars_ChangedReportsConversion(t *testing.T) {
	converted, changed := normalizeNumericFormVarsChanged(map[string]interface{}{"amount": "1500"}, numericFormChain())
	require.True(t, changed)
	require.Equal(t, float64(1500), converted["amount"])

	// 值已是数值 / 非数值字段 / 无表单 schema：均为未转换，且返回入参 map 本身
	for _, tc := range []struct {
		name string
		vars map[string]interface{}
		rc   *types.RuleChain
	}{
		{"值已是数值", map[string]interface{}{"amount": 1500.0}, numericFormChain()},
		{"非数值字段的数字串", map[string]interface{}{"note": "1500"}, numericFormChain()},
		{"超长数字串", map[string]interface{}{"amount": "480356539991855104"}, numericFormChain()},
		{"无表单 schema", map[string]interface{}{"amount": "1500"}, &types.RuleChain{}},
	} {
		out, changed := normalizeNumericFormVarsChanged(tc.vars, tc.rc)
		require.False(t, changed, tc.name)
		require.Equal(t, tc.vars, out, tc.name)
	}
}
