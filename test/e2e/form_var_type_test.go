// Package e2e — 发起变量按表单字段类型的数值归一（字符串金额参与数值分支）。
//
// 设计器对纯数字的条件值不加引号输出数值字面量（msg.amount > 1000），外部表单与
// API 集成发起送来的字符串数值必须按表单 schema 的数值字段先转成数值，否则表达式
// 类型失配、所有 case 落空，实例静默走默认分支（叠加自动补边即零审批直接完结）。
// DSL 与断言辅助见 gateway_dsl_test.go。
package e2e

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// deployNumericFormGateway 部署 startTask → inclusive(msg.amount > 1000 → task_a，
// Default → task_d) → join → end，并在定义内联带数值字段的表单 schema。
func (e *e2eTestEnv) deployNumericFormGateway(key string) {
	e.t.Helper()
	def := gatewayDef(key, "inc",
		[]gatewayNode{
			{"id": "inc", "type": "inclusive", "name": "金额分支", "configuration": gatewayNode{
				"cases": []map[string]interface{}{gwCase("msg.amount > 1000", "brA")},
			}},
			gwUserTask("task_a", "single", "user_a"),
			gwUserTask("task_d", "single", "user_d"),
			gwJoin("join", 2),
		},
		gwEdge("inc", "task_a", "brA"), gwEdge("task_a", "join", "Success"),
		gwEdge("inc", "task_d", "Default"), gwEdge("task_d", "join", "Success"),
		gwEdge("join", "end", "Success"))
	// 内联表单 schema：顶层数值字段 number/money、卡片内嵌数值字段、非数值字段对照
	def["ruleChain"].(map[string]interface{})["additionalInfo"] = map[string]interface{}{
		"form": map[string]interface{}{
			"fields": []map[string]interface{}{
				{"id": "f_amount", "field": "amount", "type": "number", "name": "金额"},
				{"id": "f_note", "field": "note", "type": "input", "name": "备注"},
				{"id": "card1", "type": "card", "name": "费用", "fields": []map[string]interface{}{
					{"id": "f_fee", "field": "fee", "type": "money", "name": "手续费"},
				}},
			},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	_, err = e.engine.GetProcessService().Deploy(e.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey: key, Name: key, DefinitionJSON: string(raw),
			Status:    string(enums.ProcessStatusActive),
			TenantID:  e2eTenantID,
			CreatedBy: "admin",
		}, true)
	require.NoError(e.t, err, "deploy "+key)
}

// numericBranchOf 返回实例当前落在的分支节点（task_a=大额分支 / task_d=默认分支），
// 超时未落任何分支返回空串。
func (e *e2eTestEnv) numericBranchOf(instID string) string {
	e.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		states := e.gwTaskStates(instID)
		if len(states["task_a"]) > 0 {
			return "task_a"
		}
		if len(states["task_d"]) > 0 {
			return "task_d"
		}
		time.Sleep(20 * time.Millisecond)
	}
	return ""
}

// 业务规则：数值字段以字符串发起（外部表单 iframe 上报 / API 集成的常见形态），
// 要按表单 schema 的字段类型转成数值再参与分支条件，与数值发起路由一致。
func TestE2E_NumericFormVar_StringAmount_RoutesLikeNumber(t *testing.T) {
	cases := []struct {
		name   string
		amount interface{}
		branch string
	}{
		{"string_hits_case_branch", "1500", "task_a"},
		{"string_takes_default", "500", "task_d"},
		{"number_unchanged", 500, "task_d"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			env.deployNumericFormGateway("gw_num_" + tc.name)

			instID := env.startInstanceWithVars("gw_num_"+tc.name, "starter",
				map[string]interface{}{"amount": tc.amount})
			require.Equal(t, tc.branch, env.numericBranchOf(instID),
				"amount=%v(%T) 应路由到 %s", tc.amount, tc.amount, tc.branch)

			// 落到大额分支时审批到完结，守住分支语义没被归一破坏
			if tc.branch == "task_a" {
				env.gwApprove(instID, "task_a")
				assert.Equal(t, int64(1), env.gwWaitCompleted(instID), "end node should run exactly once")
			}
		})
	}
}

// 业务规则：非数值字段的字符串值不得被归一（备注原样保留），嵌套容器里的数值
// 字段（卡片内 fee）同样参与归一。
func TestE2E_NumericFormVar_NonNumericFieldsUntouched(t *testing.T) {
	env := newE2EEnv(t)
	env.deployNumericFormGateway("gw_num_mixed")

	instID := env.startInstanceWithVars("gw_num_mixed", "starter", map[string]interface{}{
		"amount": "1500",
		"note":   "500",
		"fee":    "12.50",
	})
	require.Equal(t, "task_a", env.numericBranchOf(instID))

	// 实例变量里：数值字段已转数值，非数值字段保持字符串
	var row struct {
		Variables string
	}
	require.NoError(env.t, env.db.Raw(
		"SELECT COALESCE(variables,'') AS variables FROM wf_instance WHERE id = ?", instID).Scan(&row).Error)
	var vars map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(row.Variables), &vars))
	assert.Equal(t, float64(1500), vars["amount"], "数值字段应转为数值")
	assert.Equal(t, float64(12.5), vars["fee"], "money 字段同样归一")
	assert.Equal(t, "500", vars["note"], "input 字段的数字串必须原样保留")
}
