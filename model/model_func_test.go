package model

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestWfProcess_ToRuleChain_Valid(t *testing.T) {
	p := &WfProcess{
		DefinitionJSON: `{"ruleChain":{"id":"chain1","name":"Test"},"metadata":{"nodes":[],"connections":[]}}`,
	}
	rc, err := p.ToRuleChain()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rc.RuleChain.ID != "chain1" {
		t.Errorf("ID = %q", rc.RuleChain.ID)
	}
	if rc.RuleChain.Name != "Test" {
		t.Errorf("Name = %q", rc.RuleChain.Name)
	}
}

func TestWfProcess_ToRuleChain_Invalid(t *testing.T) {
	p := &WfProcess{
		DefinitionJSON: `{invalid}`,
	}
	_, err := p.ToRuleChain()
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestWfProcess_ToRuleChain_Empty(t *testing.T) {
	p := &WfProcess{
		DefinitionJSON: "",
	}
	_, err := p.ToRuleChain()
	if err == nil {
		t.Error("expected error for empty string")
	}
}

func TestWfTask_GetVariablesAsMap_Nil(t *testing.T) {
	task := &WfTask{Variables: nil}
	m := task.GetVariablesAsMap()
	if m != nil {
		t.Errorf("expected nil, got %v", m)
	}
}

func TestWfTask_GetVariablesAsMap_Empty(t *testing.T) {
	empty := ""
	task := &WfTask{Variables: &empty}
	m := task.GetVariablesAsMap()
	if m != nil {
		t.Errorf("expected nil for empty string, got %v", m)
	}
}

func TestWfTask_GetVariablesAsMap_Valid(t *testing.T) {
	vars := `{"name":"Alice","age":30}`
	task := &WfTask{Variables: &vars}
	m := task.GetVariablesAsMap()
	if m == nil {
		t.Fatal("expected non-nil map")
	}
	if m["name"] != "Alice" {
		t.Errorf("name = %v", m["name"])
	}
}

func TestWfTask_GetVariablesAsMap_Invalid(t *testing.T) {
	bad := "not-json"
	task := &WfTask{Variables: &bad}
	m := task.GetVariablesAsMap()
	if m != nil {
		t.Errorf("expected nil for invalid JSON, got %v", m)
	}
}

func TestWfTask_GetVariablesAsMap_RoundTrip(t *testing.T) {
	original := map[string]interface{}{"x": float64(1), "y": "hello"}
	data, _ := json.Marshal(original)
	s := string(data)
	task := &WfTask{Variables: &s}
	m := task.GetVariablesAsMap()
	if m["x"] != float64(1) {
		t.Errorf("x = %v", m["x"])
	}
	if m["y"] != "hello" {
		t.Errorf("y = %v", m["y"])
	}
}

// nodeIDs / endNodeIDs / outgoing / findNode 都是测试辅助：从 DefinitionJSON 里提取节点/出边信息。
func nodeIDs(p *WfProcess) []string {
	var doc map[string]interface{}
	_ = json.Unmarshal([]byte(p.DefinitionJSON), &doc)
	meta, _ := doc["metadata"].(map[string]interface{})
	nodes, _ := meta["nodes"].([]interface{})
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if m, ok := n.(map[string]interface{}); ok {
			if id, _ := m["id"].(string); id != "" {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

func hasOutgoingEdge(p *WfProcess, from string) bool {
	var doc map[string]interface{}
	_ = json.Unmarshal([]byte(p.DefinitionJSON), &doc)
	meta, _ := doc["metadata"].(map[string]interface{})
	conns, _ := meta["connections"].([]interface{})
	for _, c := range conns {
		if m, ok := c.(map[string]interface{}); ok {
			if f, _ := m["fromId"].(string); f == from {
				return true
			}
		}
	}
	return false
}

func edgeTo(p *WfProcess, from, to string) bool {
	var doc map[string]interface{}
	_ = json.Unmarshal([]byte(p.DefinitionJSON), &doc)
	meta, _ := doc["metadata"].(map[string]interface{})
	conns, _ := meta["connections"].([]interface{})
	for _, c := range conns {
		if m, ok := c.(map[string]interface{}); ok {
			f, _ := m["fromId"].(string)
			t, _ := m["toId"].(string)
			if f == from && t == to {
				return true
			}
		}
	}
	return false
}

func countEndNodes(p *WfProcess) int {
	var doc map[string]interface{}
	_ = json.Unmarshal([]byte(p.DefinitionJSON), &doc)
	meta, _ := doc["metadata"].(map[string]interface{})
	nodes, _ := meta["nodes"].([]interface{})
	count := 0
	for _, n := range nodes {
		if m, ok := n.(map[string]interface{}); ok {
			if t, _ := m["type"].(string); t == "end" {
				count++
			}
		}
	}
	return count
}

// 业务规则：引擎只在 end 节点触发 CompleteProcessInstance。缺少 end 节点的 DSL
// 在最后一个任务执行完后链静默走完，实例永远停在 active（无任务可办、无终点），
// 部署期必须自动补 end 节点，并把无出边的尾节点连过去。
func TestEnsureEndNode_AppendsEndAndConnectsDanglingTail(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1","name":"t"},
	  "metadata":{
	    "nodes":[
	      {"id":"start","type":"startTask"},
	      {"id":"approve","type":"userTask"}
	    ],
	    "connections":[
	      {"fromId":"start","toId":"approve","type":"Success"}
	    ]
	  }}`}
	p.EnsureEndNode()
	if got := countEndNodes(p); got != 1 {
		t.Fatalf("应补 1 个 end 节点，实际 %d", got)
	}
	if !hasOutgoingEdge(p, "approve") {
		t.Fatalf("无出边的尾节点 approve 应被连到 end")
	}
	if !edgeTo(p, "approve", "node_end") {
		t.Fatalf("尾节点应连到 node_end")
	}
}

// 业务规则：链尾不唯一时（如分支各尾节点都无出边），每个悬垂尾都要接到 end，
// 保证任意路径执行完都能到达 end。
func TestEnsureEndNode_ConnectsAllDanglingNodes(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"start","type":"startTask"},
	      {"id":"gw","type":"switch"},
	      {"id":"A","type":"userTask"},
	      {"id":"B","type":"userTask"}
	    ],
	    "connections":[
	      {"fromId":"start","toId":"gw","type":"Success"},
	      {"fromId":"gw","toId":"A","type":"c1"},
	      {"fromId":"gw","toId":"B","type":"c2"}
	    ]
	  }}`}
	p.EnsureEndNode()
	for _, id := range []string{"start", "gw", "A", "B"} {
		if !hasOutgoingEdge(p, id) {
			t.Fatalf("节点 %s 应有出边（尾节点应连 end）", id)
		}
	}
	if !edgeTo(p, "A", "node_end") || !edgeTo(p, "B", "node_end") {
		t.Fatalf("分支尾 A/B 都应连到 end")
	}
}

// 业务规则：DSL 已有 end 节点（如 dsl-examples 手工 DSL）时不得再追加，
// 避免产生冗余节点/破坏手工编排。
func TestEnsureEndNode_KeepsExistingEnd(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"start","type":"startTask"},
	      {"id":"node_end","type":"end","name":"结束"}
	    ],
	    "connections":[{"fromId":"start","toId":"node_end","type":"Success"}]
	  }}`}
	before := len(nodeIDs(p))
	p.EnsureEndNode()
	if got := countEndNodes(p); got != 1 {
		t.Fatalf("已有 end 不应再补，实际 %d", got)
	}
	if len(nodeIDs(p)) != before {
		t.Fatalf("节点数不应变化")
	}
}

// 业务规则：与 EnsureSwitchDefaultEdges 串联时，先补 end 再补 Default，
// 非穷尽网关的 Default 兜底边应能指向新补的 end 节点。
func TestEnsureEndNode_ThenSwitchDefaultChain(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"gw","type":"switch"},
	      {"id":"A","type":"userTask"}
	    ],
	    "connections":[
	      {"fromId":"gw","toId":"A","type":"c1"}
	    ]
	  }}`}
	p.EnsureEndNode()
	p.EnsureSwitchDefaultEdges()
	if got := defaultEdgeCount(p, "gw"); got != 1 {
		t.Fatalf("switch 应补 1 条 Default 出边指向 end，实际 %d", got)
	}
	if !edgeTo(p, "A", "node_end") {
		t.Fatalf("尾节点 A 应连到 end")
	}
}

// 业务规则：node_end id 被其它类型节点占用时（外部 DSL 恰有同名节点），
// 自动补的 end 应换 id 而不是冲突。
func TestEnsureEndNode_AvoidsIDCollision(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"start","type":"startTask"},
	      {"id":"node_end","type":"ccTask"}
	    ],
	    "connections":[
	      {"fromId":"start","toId":"node_end","type":"Success"}
	    ]
	  }}`}
	p.EnsureEndNode()
	if got := countEndNodes(p); got != 1 {
		t.Fatalf("应补 1 个 end 节点，实际 %d", got)
	}
	// 占用 node_end id 的 ccTask 尾节点应被连到新 end
	if !edgeTo(p, "node_end", "node_end_1") {
		t.Fatalf("占用了 node_end id 的尾节点应连到 node_end_1")
	}
}

// def 构造一份 DefinitionJSON：gateway(gw) 有 case→A→end，但无 Default 出边。
func def(gatewayType string) string {
	return `{
	  "ruleChain":{"id":"c1","name":"t"},
	  "metadata":{
	    "nodes":[
	      {"id":"start","type":"startTask"},
	      {"id":"gw","type":"` + gatewayType + `"},
	      {"id":"A","type":"userTask"},
	      {"id":"end","type":"end"}
	    ],
	    "connections":[
	      {"fromId":"start","toId":"gw","type":"Success"},
	      {"fromId":"gw","toId":"A","type":"c1"},
	      {"fromId":"A","toId":"end","type":"Success"}
	    ]
	  }
	}`
}

// defaultEdgeCount 统计 from 节点的 Default 出边数量。
func defaultEdgeCount(p *WfProcess, from string) int {
	var doc map[string]interface{}
	_ = json.Unmarshal([]byte(p.DefinitionJSON), &doc)
	meta, _ := doc["metadata"].(map[string]interface{})
	conns, _ := meta["connections"].([]interface{})
	count := 0
	for _, c := range conns {
		m, _ := c.(map[string]interface{})
		if m["type"] == "Default" && m["fromId"] == from {
			count++
		}
	}
	return count
}

// 业务规则：switch 在数据无 case 命中时由 rulego 引擎转发到 Default 关系，
// 故部署期必须为没有 Default 出边的 switch 补一条到 end 的 Default 边，否则实例卡死。
func TestEnsureSwitchDefaultEdges_SwitchGetsDefault(t *testing.T) {
	p := &WfProcess{DefinitionJSON: def("switch")}
	p.EnsureSwitchDefaultEdges()
	if got := defaultEdgeCount(p, "gw"); got != 1 {
		t.Fatalf("switch gw 应补 1 条 Default 出边，实际 %d", got)
	}
}

// 业务规则：已有 Default 出边的 switch 不应再补，避免重复边。
func TestEnsureSwitchDefaultEdges_SwitchKeepsExistingDefault(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[{"id":"gw","type":"switch"},{"id":"end","type":"end"}],
	    "connections":[{"fromId":"gw","toId":"end","type":"Default"}]
	  }}`}
	p.EnsureSwitchDefaultEdges()
	if got := defaultEdgeCount(p, "gw"); got != 1 {
		t.Fatalf("已有 Default 不应重复补，实际 %d", got)
	}
}

// 业务规则：inclusive 网关与 switch 一样——无 case 命中时由引擎转发到 Default 关系
// （见 rulego inclusive_node.OnMsg：无匹配 TellNext Default）。故没有 Default 出边的
// inclusive 同样必须补一条到 end 的 Default 边，否则无匹配时实例卡死。
func TestEnsureSwitchDefaultEdges_InclusiveGetsDefault(t *testing.T) {
	p := &WfProcess{DefinitionJSON: def("inclusive")}
	p.EnsureSwitchDefaultEdges()
	if got := defaultEdgeCount(p, "gw"); got != 1 {
		t.Fatalf("inclusive gw 应补 1 条 Default 出边，实际 %d", got)
	}
}

// 业务规则：补边的同时要返回被补节点清单（id/名称/类型），供部署方提示
// 「条件全不命中时实例会直接完结」；多个缺口按节点出现顺序返回。
func TestEnsureSwitchDefaultEdges_ReturnsPatchedGaps(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"gw1","type":"switch","name":"金额判断"},
	      {"id":"gw2","type":"inclusive"},
	      {"id":"end","type":"end"}
	    ],
	    "connections":[
	      {"fromId":"gw1","toId":"end","type":"c1"},
	      {"fromId":"gw2","toId":"end","type":"Success"}
	    ]
	  }}`}
	gaps := p.EnsureSwitchDefaultEdges()
	if len(gaps) != 2 {
		t.Fatalf("应返回 2 个被补节点，实际 %d", len(gaps))
	}
	if gaps[0].NodeID != "gw1" || gaps[0].NodeName != "金额判断" || gaps[0].NodeType != "switch" {
		t.Fatalf("gw1 的补边清单不符: %+v", gaps[0])
	}
	// 缺名称的节点回退为节点 id
	if gaps[1].NodeID != "gw2" || gaps[1].NodeName != "gw2" || gaps[1].NodeType != "inclusive" {
		t.Fatalf("gw2 的补边清单不符: %+v", gaps[1])
	}
	if defaultEdgeCount(p, "gw1") != 1 || defaultEdgeCount(p, "gw2") != 1 {
		t.Fatalf("补边行为应与返回清单一致")
	}
}

// 业务规则：全部节点已有 Default 边时不补边，返回空。
func TestEnsureSwitchDefaultEdges_NoGapReturnsNil(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[{"id":"gw","type":"switch","name":"判断"},{"id":"end","type":"end"}],
	    "connections":[{"fromId":"gw","toId":"end","type":"Default"}]
	  }}`}
	if gaps := p.EnsureSwitchDefaultEdges(); gaps != nil {
		t.Fatalf("无缺口应返回 nil，实际 %+v", gaps)
	}
}

// 业务规则：没有分支节点时无事可做，返回空。
func TestEnsureSwitchDefaultEdges_NoSwitchReturnsNil(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[{"id":"a","type":"userTask"},{"id":"end","type":"end"}],
	    "connections":[{"fromId":"a","toId":"end","type":"Success"}]
	  }}`}
	if gaps := p.EnsureSwitchDefaultEdges(); gaps != nil {
		t.Fatalf("无分支节点应返回 nil，实际 %+v", gaps)
	}
}

// 业务规则：定义解析失败不阻断部署，返回空。
func TestEnsureSwitchDefaultEdges_InvalidJSONReturnsNil(t *testing.T) {
	p := &WfProcess{DefinitionJSON: `{invalid}`}
	if gaps := p.EnsureSwitchDefaultEdges(); gaps != nil {
		t.Fatalf("解析失败应返回 nil，实际 %+v", gaps)
	}
}

// ScanSwitchDefaultGaps 与 EnsureSwitchDefaultEdges 判定同口径：缺 Default 的四类
// 分支节点逐个报出，已有 Default 的不报。
func TestScanSwitchDefaultGaps_MatchesEnsureCriteria(t *testing.T) {
	def := `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[
	      {"id":"gw","type":"switch","name":"金额判断"},
	      {"id":"js","type":"jsSwitch","name":"脚本判断"},
	      {"id":"mt","type":"msgTypeSwitch","name":"消息判断"},
	      {"id":"inc","type":"inclusive","name":"包容判断"},
	      {"id":"ok","type":"switch","name":"已有默认"},
	      {"id":"a","type":"userTask","name":"审批"},
	      {"id":"end","type":"end"}
	    ],
	    "connections":[
	      {"fromId":"ok","toId":"end","type":"Default"},
	      {"fromId":"a","toId":"end","type":"Success"}
	    ]
	  }}`
	gaps := ScanSwitchDefaultGaps(def)
	if len(gaps) != 4 {
		t.Fatalf("应报 4 个缺口，实际 %d: %+v", len(gaps), gaps)
	}
	byID := map[string]SwitchDefaultGap{}
	for _, g := range gaps {
		byID[g.NodeID] = g
	}
	for id, typ := range map[string]string{"gw": "switch", "js": "jsSwitch", "mt": "msgTypeSwitch", "inc": "inclusive"} {
		g, ok := byID[id]
		if !ok {
			t.Fatalf("节点 %s 应在缺口清单里", id)
		}
		if g.NodeType != typ {
			t.Fatalf("节点 %s 类型应为 %s，实际 %s", id, typ, g.NodeType)
		}
		if g.NodeName == "" {
			t.Fatalf("节点 %s 的显示名不应为空", id)
		}
	}
	if _, ok := byID["ok"]; ok {
		t.Fatalf("已有 Default 边的节点不应报缺口")
	}
}

// 业务规则：定义没有 end 节点时缺口照报——真实链路里 EnsureEndNode 先行补出
// end，缺口最终一定被补成 Default→end，提示文案保持自洽。
func TestScanSwitchDefaultGaps_NoEndNodeStillReports(t *testing.T) {
	def := `{
	  "ruleChain":{"id":"c1"},"metadata":{
	    "nodes":[{"id":"gw","type":"switch","name":"金额判断"}],
	    "connections":[]
	  }}`
	gaps := ScanSwitchDefaultGaps(def)
	if len(gaps) != 1 || gaps[0].NodeID != "gw" {
		t.Fatalf("无 end 节点也应报出缺口，实际 %+v", gaps)
	}
}

// 业务规则：解析失败/无 metadata/空定义一律返回空切片（不是 nil），调用方可以
// 直接 range。
func TestScanSwitchDefaultGaps_DegenerateInputsReturnEmptySlice(t *testing.T) {
	for name, def := range map[string]string{
		"invalid json": `{invalid}`,
		"no metadata":  `{"ruleChain":{"id":"c1"}}`,
		"empty":        "",
	} {
		gaps := ScanSwitchDefaultGaps(def)
		if gaps == nil {
			t.Fatalf("%s: 应返回空切片而非 nil", name)
		}
		if len(gaps) != 0 {
			t.Fatalf("%s: 应返回空切片，实际 %+v", name, gaps)
		}
	}
}

// Warning 文案要让部署方看得懂：点出节点、后果与处理办法。
func TestSwitchDefaultGap_Warning(t *testing.T) {
	text := SwitchDefaultGap{NodeID: "gw", NodeName: "金额判断", NodeType: "switch"}.Warning()
	for _, want := range []string{"金额判断", "switch", "默认分支", "直接结束"} {
		if !strings.Contains(text, want) {
			t.Fatalf("文案缺少 %q: %s", want, text)
		}
	}
}

// TestWfTaskColumnMappings 校验 WfTask 结构体字段映射到正确的数据库列名，
// 防止 DAO 代码使用错误的列名（如 "approval_result" 而非 "end_reason"）。
func TestWfTaskColumnMappings(t *testing.T) {
	task := WfTask{}
	taskType := reflect.TypeOf(task)

	expectedColumns := map[string]string{
		"ID":                "id",
		"ProcessInstanceID": "process_instance_id",
		"ProcessID":         "process_id",
		"TaskType":          "task_type",
		"TaskDefKey":        "task_def_key",
		"Name":              "name",
		"Description":       "description",
		"ParentID":          "parent_id",
		"Status":            "status",
		"Assignee":          "assignee",
		"Owner":             "owner",
		"DueDate":           "due_date",
		"Priority":          "priority",
		"FormKey":           "form_key",
		"Variables":         "variables",
		"ClaimedAt":         "claimed_at",
		"SequenceOrder":     "sequence_order",
		"ApprovalType":      "approval_type",
		"ApprovalRule":      "approval_rule",
		"DelegateFrom":      "delegate_from",
		"DelegateReason":    "delegate_reason",
		"DelegateTime":      "delegate_time",
		"EndedAt":           "ended_at",
		"Comment":           "comment",
		"EndReason":         "end_reason",
		"Duration":          "duration",
		"TenantID":          "tenant_id",
		"CreatedBy":         "created_by",
		"CreatedAt":         "created_at",
		"UpdatedBy":         "updated_by",
		"UpdatedAt":         "updated_at",
	}

	for fieldName, expectedCol := range expectedColumns {
		field, ok := taskType.FieldByName(fieldName)
		if !ok {
			t.Errorf("field %s not found in WfTask", fieldName)
			continue
		}
		gotCol := field.Tag.Get("gorm")
		if gotCol == "" {
			t.Errorf("field %s has no gorm tag", fieldName)
			continue
		}
		// Extract column name from gorm tag
		col := parseGormColumn(gotCol)
		if col != expectedCol {
			t.Errorf("WfTask.%s: expected column %q, got %q (tag: %s)", fieldName, expectedCol, col, gotCol)
		}
	}

	// WfTask 不应包含这些列
	forbiddenCols := []string{"approval_result", "approval_comment", "completed_at", "suspend_reason"}
	for _, col := range forbiddenCols {
		for i := 0; i < taskType.NumField(); i++ {
			field := taskType.Field(i)
			gormTag := field.Tag.Get("gorm")
			if gormTag == "column:"+col || containsColumn(gormTag, col) {
				t.Errorf("forbidden column %q found in WfTask.%s", col, field.Name)
			}
		}
	}
}

func parseGormColumn(tag string) string {
	// Simple parser for "column:xxx;..." format
	parts := []byte(tag)
	i := 0
	for i < len(parts) {
		if len(parts)-i >= 7 && string(parts[i:i+7]) == "column:" {
			j := i + 7
			for j < len(parts) && parts[j] != ';' {
				j++
			}
			return string(parts[i+7 : j])
		}
		i++
	}
	return ""
}

func containsColumn(tag, col string) bool {
	return false
}

func TestWfTaskHasParentID(t *testing.T) {
	// ParentID 必须存在：GetAddSignTasks 过滤依赖它
	task := WfTask{}
	taskType := reflect.TypeOf(task)
	_, ok := taskType.FieldByName("ParentID")
	if !ok {
		t.Error("WfTask.ParentID field not found - GetAddSignTasks filter depends on it")
	}
}

func TestWfTaskHasEndReason(t *testing.T) {
	// EndReason 必须存在：WithdrawTask/ApproveTask/RejectTask 依赖它
	task := WfTask{}
	taskType := reflect.TypeOf(task)
	_, ok := taskType.FieldByName("EndReason")
	if !ok {
		t.Error("WfTask.EndReason field not found - DAO methods depend on it")
	}
}

func TestWfTaskHasComment(t *testing.T) {
	// Comment 必须存在：WithdrawTask/ApproveTask/RejectTask 依赖它
	task := WfTask{}
	taskType := reflect.TypeOf(task)
	_, ok := taskType.FieldByName("Comment")
	if !ok {
		t.Error("WfTask.Comment field not found - DAO methods depend on it")
	}
}

func TestWfTaskHasEndedAt(t *testing.T) {
	// EndedAt 必须存在：WithdrawTask/ApproveTask/RejectTask/CompleteTask 依赖它
	task := WfTask{}
	taskType := reflect.TypeOf(task)
	_, ok := taskType.FieldByName("EndedAt")
	if !ok {
		t.Error("WfTask.EndedAt field not found - DAO methods depend on it")
	}
}
