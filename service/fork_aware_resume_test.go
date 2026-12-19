package service

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// buildChainJSON 拼一个最小可解析的扁平格式 RuleChain JSON。
// nodes 是 (id, type, asyncIfAiAgent) 三元组；connections 是 (from, to) 对。
// asyncIfAiAgent 仅对 type=="aiAgent" 生效。
func buildChainJSON(t *testing.T, nodes [][3]interface{}, conns [][2]string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString(`{"ruleChain":{"id":"t","name":"t","root":true},"metadata":{"firstNodeIndex":0,"nodes":[`)
	for i, n := range nodes {
		if i > 0 {
			b.WriteByte(',')
		}
		id, _ := n[0].(string)
		ty, _ := n[1].(string)
		async, _ := n[2].(bool)
		cfg := "{}"
		if ty == "aiAgent" && async {
			cfg = `{"async":true}`
		}
		fmt.Fprintf(&b, `{"id":%q,"type":%q,"name":%q,"configuration":%s}`, id, ty, id, cfg)
	}
	b.WriteString(`],"connections":[`)
	for i, c := range conns {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"fromId":%q,"toId":%q,"type":"Success"}`, c[0], c[1])
	}
	b.WriteString(`]}}`)
	return b.String()
}

// rawChainDef 拼节点配置可定制的扁平 RuleChain。nodes 为节点 JSON 原文，
// conns 为 (from, to, relation) 三元组。
func rawChainDef(nodes []string, conns [][3]string) string {
	connList := make([]string, 0, len(conns))
	for _, c := range conns {
		connList = append(connList, fmt.Sprintf(`{"fromId":%q,"toId":%q,"type":%q}`, c[0], c[1], c[2]))
	}
	return fmt.Sprintf(`{"ruleChain":{"id":"t","name":"t","root":true},"metadata":{"firstNodeIndex":0,"nodes":[%s],"connections":[%s]}}`,
		strings.Join(nodes, ","), strings.Join(connList, ","))
}

// chainNode 节点 JSON：id、类型、配置
func chainNode(id, nodeType, cfg string) string {
	return fmt.Sprintf(`{"id":%q,"type":%q,"name":%q,"configuration":%s}`, id, nodeType, id, cfg)
}

func mustParseGraph(t *testing.T, defJSON string) *forkGraph {
	t.Helper()
	g, err := parseForkGraph(&model.WfProcess{DefinitionJSON: defJSON})
	require.NoError(t, err, "parseForkGraph")
	require.NotNil(t, g)
	return g
}

// newGraph 直接构造一个 graph（绕开 JSON 解析），用于不需要 configuration 解析的测试。
func newGraph(nodes map[string]string, edges [][2]string, asyncAgents map[string]bool) *forkGraph {
	g := &forkGraph{
		nodeType:    nodes,
		parents:     make(map[string]map[string]bool),
		children:    make(map[string]map[string]bool),
		asyncAgents: asyncAgents,
	}
	if g.asyncAgents == nil {
		g.asyncAgents = map[string]bool{}
	}
	for _, e := range edges {
		from, to := e[0], e[1]
		if g.children[from] == nil {
			g.children[from] = map[string]bool{}
		}
		g.children[from][to] = true
		if g.parents[to] == nil {
			g.parents[to] = map[string]bool{}
		}
		g.parents[to][from] = true
	}
	return g
}

// rowsBy 为图算法构造按节点分组的任务行索引：只给列出的节点造一条 completed 行
func rowsBy(nodeIds ...string) map[string][]*model.WfTask {
	m := make(map[string][]*model.WfTask, len(nodeIds))
	for _, id := range nodeIds {
		m[id] = []*model.WfTask{{ID: "row-" + id, TaskDefKey: id, Status: string(enums.TaskStatusCompleted)}}
	}
	return m
}

func strPtr(s string) *string { return &s }

// ---------------------------------------------------------------------------
// parseForkGraph
// ---------------------------------------------------------------------------

func TestParseForkGraph_FlatFormat(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "fork", g.nodeType["fork1"])
	assert.Equal(t, "userTask", g.nodeType["a"])
	assert.True(t, g.children["fork1"]["a"])
	assert.True(t, g.children["fork1"]["b"])
	assert.True(t, g.parents["a"]["fork1"])
}

func TestParseForkGraph_NodeConfigRecorded(t *testing.T) {
	// approveMode / targetId 等配置要参与重入判定
	def := rawChainDef(
		[]string{chainNode("s", "userTask", `{"approveMode":"sequential"}`), chainNode("sub", "subProcess", `{"targetId":"child_key"}`)},
		[][3]string{{"s", "sub", "Success"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "sequential", g.nodeConfig["s"]["approveMode"])
	assert.Equal(t, "child_key", g.nodeConfig["sub"]["targetId"])
}

func TestParseForkGraph_DesignerEnvelope(t *testing.T) {
	// envelope 格式：顶层有 form/flow/ruleChain/metadata 四键，由 ToRuleChain 解构。
	def := `{
		"form": {"fields": []},
		"flow": {"canvas": {}},
		"ruleChain": {"id":"t","name":"t","root":true},
		"metadata": {"firstNodeIndex":0,
			"nodes": [
				{"id":"fork1","type":"fork","name":"f"},
				{"id":"a","type":"userTask","name":"a","configuration":{}}
			],
			"connections":[{"fromId":"fork1","toId":"a","type":"Success"}]
		}
	}`
	g := mustParseGraph(t, def)
	assert.Equal(t, "fork", g.nodeType["fork1"])
	assert.Equal(t, "userTask", g.nodeType["a"])
	assert.True(t, g.children["fork1"]["a"])
}

func TestParseForkGraph_AsyncAiAgentRecorded(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"fork1", "fork", false},
			{"sync_a", "aiAgent", false},
			{"async_a", "aiAgent", true},
		},
		[][2]string{{"fork1", "sync_a"}, {"fork1", "async_a"}},
	)
	g := mustParseGraph(t, def)
	assert.False(t, g.asyncAgents["sync_a"], "sync aiAgent should not be flagged async")
	assert.True(t, g.asyncAgents["async_a"], "async aiAgent should be flagged")
}

func TestParseForkGraph_InvalidJSON(t *testing.T) {
	_, err := parseForkGraph(&model.WfProcess{DefinitionJSON: `{not json`})
	require.Error(t, err)
}

func TestParseForkGraph_EmptyDefinition(t *testing.T) {
	_, err := parseForkGraph(&model.WfProcess{DefinitionJSON: ""})
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// isAiAgentAsync
// ---------------------------------------------------------------------------

func TestIsAiAgentAsync(t *testing.T) {
	cases := []struct {
		name string
		cfg  types.Configuration
		want bool
	}{
		{"nil cfg", nil, false},
		{"missing key", types.Configuration{}, false},
		{"bool true", types.Configuration{"async": true}, true},
		{"bool false", types.Configuration{"async": false}, false},
		{"string true", types.Configuration{"async": "true"}, true},
		{"string True", types.Configuration{"async": "True"}, true},
		{"string TRUE", types.Configuration{"async": "TRUE"}, true},
		{"string false", types.Configuration{"async": "false"}, false},
		{"other type", types.Configuration{"async": 1}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, isAiAgentAsync(c.cfg))
		})
	}
}

// ---------------------------------------------------------------------------
// isSuspendNode
// ---------------------------------------------------------------------------

func TestIsSuspendNode(t *testing.T) {
	g := &forkGraph{
		nodeType: map[string]string{
			"u":      "userTask",
			"aSync":  "aiAgent",
			"aAsync": "aiAgent",
			"d":      "delay",
			"sub":    "subProcess",
			"s":      "jsTransform",
			"f":      "fork",
			"j":      "join",
		},
		asyncAgents: map[string]bool{"aAsync": true},
	}
	assert.True(t, g.isSuspendNode("u"), "userTask is suspend")
	assert.True(t, g.isSuspendNode("aSync"), "sync aiAgent is suspend")
	assert.False(t, g.isSuspendNode("aAsync"), "async aiAgent is NOT suspend")
	assert.True(t, g.isSuspendNode("d"), "delay is suspend")
	assert.True(t, g.isSuspendNode("sub"), "subProcess waits for its child: suspend")
	assert.False(t, g.isSuspendNode("s"), "jsTransform is not suspend")
	assert.False(t, g.isSuspendNode("f"), "fork is not suspend")
	assert.False(t, g.isSuspendNode("j"), "join is not suspend")
	assert.False(t, g.isSuspendNode("missing"), "missing node returns false")
}

// ---------------------------------------------------------------------------
// findForkAncestor
// ---------------------------------------------------------------------------

func TestFindForkAncestor_Linear_NoFork(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{{"start", "start", false}, {"a", "userTask", false}, {"end", "end", false}},
		[][2]string{{"start", "a"}, {"a", "end"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "", g.findForkAncestor("a"), "linear chain has no fork ancestor")
	assert.Equal(t, "", g.findForkAncestor("start"), "start node has no fork ancestor")
}

func TestFindForkAncestor_DirectParent(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"start", "start", false},
			{"fork1", "fork", false},
			{"a", "userTask", false},
			{"b", "userTask", false},
			{"join1", "join", false},
			{"end", "end", false},
		},
		[][2]string{
			{"start", "fork1"}, {"fork1", "a"}, {"fork1", "b"},
			{"a", "join1"}, {"b", "join1"}, {"join1", "end"},
		},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "fork1", g.findForkAncestor("a"))
	assert.Equal(t, "fork1", g.findForkAncestor("b"))
	assert.Equal(t, "fork1", g.findForkAncestor("join1"))
	assert.Equal(t, "", g.findForkAncestor("fork1"), "fork1 itself excluded")
	assert.Equal(t, "", g.findForkAncestor("start"), "start has no fork ancestor")
}

func TestFindForkAncestor_DeeplyNested(t *testing.T) {
	// fork1 → script → task：task 的 fork 祖先在两层之上。
	def := buildChainJSON(t,
		[][3]interface{}{
			{"fork1", "fork", false},
			{"script", "jsTransform", false},
			{"task", "userTask", false},
		},
		[][2]string{{"fork1", "script"}, {"script", "task"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "fork1", g.findForkAncestor("task"), "BFS should find fork through intermediate nodes")
}

func TestFindForkAncestor_EmptyStart(t *testing.T) {
	g := &forkGraph{}
	assert.Equal(t, "", g.findForkAncestor(""))
}

func TestFindForkAncestor_InclusiveAsBranchingNode(t *testing.T) {
	// inclusive → [task_a, task_b] → join：inclusive 应被识别为分支祖先
	def := buildChainJSON(t,
		[][3]interface{}{
			{"inc1", "inclusive", false},
			{"a", "userTask", false},
			{"b", "userTask", false},
			{"join1", "join", false},
		},
		[][2]string{{"inc1", "a"}, {"inc1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "inc1", g.findForkAncestor("a"),
		"inclusive should be detected as branching ancestor")
	assert.Equal(t, "inc1", g.findForkAncestor("b"))
	assert.Equal(t, "inc1", g.findForkAncestor("join1"))
	assert.Equal(t, "", g.findForkAncestor("inc1"), "inclusive itself excluded")
}

func TestFindForkAncestor_InclusiveDeepDescendant(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"inc1", "inclusive", false},
			{"script", "jsTransform", false},
			{"task", "userTask", false},
		},
		[][2]string{{"inc1", "script"}, {"script", "task"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "inc1", g.findForkAncestor("task"),
		"BFS should find inclusive through intermediate nodes")
}

func TestFindForkAncestor_SwitchNotBranching(t *testing.T) {
	// switch 是排他路由，不应被识别为分支网关
	def := buildChainJSON(t,
		[][3]interface{}{
			{"sw1", "switch", false},
			{"a", "userTask", false},
		},
		[][2]string{{"sw1", "a"}},
	)
	g := mustParseGraph(t, def)
	assert.Equal(t, "", g.findForkAncestor("a"),
		"switch is exclusive routing, not a branching node")
}

// ---------------------------------------------------------------------------
// hasNestedFork
// ---------------------------------------------------------------------------

func TestHasNestedFork_InclusiveInsideFork(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"outer", "fork", false},
			{"inner", "inclusive", false},
			{"a", "userTask", false},
		},
		[][2]string{{"outer", "inner"}, {"inner", "a"}},
	)
	g := mustParseGraph(t, def)
	assert.True(t, g.hasNestedFork("outer"),
		"inclusive inside fork should be detected as nested branching")
	assert.Equal(t, "inner", g.nestedBranchingNode("outer"))
}

func TestHasNestedFork_SequentialForkBlocksNotNested(t *testing.T) {
	// fork1 → [a,b] → join1 → fork2 → [c,d] → join2：两个并行块顺序串联，
	// 不是「fork 分支内再 fork」。扫描必须止于 join1，否则 fork2 被误判成
	// 嵌套 fork，审批提交时硬报 ErrUnsupportedForkTopology、实例卡 active
	//（与 branchNodes/branchHasAnyTask 同一边界）。
	def := buildChainJSON(t,
		[][3]interface{}{
			{"fork1", "fork", false},
			{"a", "userTask", false},
			{"b", "userTask", false},
			{"join1", "join", false},
			{"fork2", "fork", false},
			{"c", "userTask", false},
			{"d", "userTask", false},
			{"join2", "join", false},
		},
		[][2]string{
			{"fork1", "a"}, {"fork1", "b"},
			{"a", "join1"}, {"b", "join1"},
			{"join1", "fork2"},
			{"fork2", "c"}, {"fork2", "d"},
			{"c", "join2"}, {"d", "join2"},
		},
	)
	g := mustParseGraph(t, def)
	assert.False(t, g.hasNestedFork("fork1"),
		"sequential fork blocks (fork→join→fork) are supported topology, not nested fork")
}

func TestHasNestedFork_ForkInsideInclusive(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"outer", "inclusive", false},
			{"inner", "fork", false},
			{"a", "userTask", false},
		},
		[][2]string{{"outer", "inner"}, {"inner", "a"}},
	)
	g := mustParseGraph(t, def)
	assert.True(t, g.hasNestedFork("outer"),
		"fork inside inclusive should be detected as nested branching")
}

func TestIsBranchingNode(t *testing.T) {
	assert.True(t, isBranchingNode("fork"))
	assert.True(t, isBranchingNode("inclusive"))
	assert.False(t, isBranchingNode("switch"))
	assert.False(t, isBranchingNode("userTask"))
	assert.False(t, isBranchingNode("join"))
	assert.False(t, isBranchingNode(""))
}

func TestHasNestedFork_NoNesting(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"fork1", "fork", false},
			{"a", "userTask", false},
			{"b", "userTask", false},
			{"join1", "join", false},
		},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	g := mustParseGraph(t, def)
	assert.False(t, g.hasNestedFork("fork1"))
}

func TestHasNestedFork_DirectChildFork(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{
			{"outer", "fork", false},
			{"inner", "fork", false},
			{"a", "userTask", false},
		},
		[][2]string{{"outer", "inner"}, {"inner", "a"}},
	)
	g := mustParseGraph(t, def)
	assert.True(t, g.hasNestedFork("outer"))
}

func TestHasNestedFork_DeepNested(t *testing.T) {
	// outer → script → inner → task
	def := buildChainJSON(t,
		[][3]interface{}{
			{"outer", "fork", false},
			{"script", "jsTransform", false},
			{"inner", "fork", false},
			{"a", "userTask", false},
		},
		[][2]string{{"outer", "script"}, {"script", "inner"}, {"inner", "a"}},
	)
	g := mustParseGraph(t, def)
	assert.True(t, g.hasNestedFork("outer"), "deeply nested fork should be detected")
}

func TestHasNestedFork_EmptyForkID(t *testing.T) {
	g := &forkGraph{}
	assert.False(t, g.hasNestedFork(""))
}

// ---------------------------------------------------------------------------
// branchGatewayOf / branchNodes：分支体的边界
// ---------------------------------------------------------------------------

func TestBranchGatewayOf_BranchNodesOnly(t *testing.T) {
	// fork → [a → a2, b] → join → tail：分支体内的节点归属 fork1，fork1 自身、
	// join 和 join 之后的节点都不在分支体内
	graph := newGraph(
		map[string]string{"start": "startTask", "fork1": "fork", "a": "userTask", "a2": "userTask",
			"b": "userTask", "join1": "join", "tail": "userTask", "end": "end"},
		[][2]string{
			{"start", "fork1"},
			{"fork1", "a"}, {"fork1", "b"}, {"a", "a2"},
			{"a2", "join1"}, {"b", "join1"},
			{"join1", "tail"}, {"tail", "end"},
		},
		nil,
	)
	assert.Equal(t, "fork1", graph.branchGatewayOf("a"))
	assert.Equal(t, "fork1", graph.branchGatewayOf("a2"))
	assert.Equal(t, "fork1", graph.branchGatewayOf("b"))
	for _, outside := range []string{"start", "fork1", "join1", "tail", "end", "missing"} {
		assert.Equal(t, "", graph.branchGatewayOf(outside), "%s is not inside a branch", outside)
	}
}

func TestBranchGatewayOf_InclusiveAndLinear(t *testing.T) {
	graph := newGraph(
		map[string]string{"inc1": "inclusive", "a": "userTask", "b": "userTask", "join1": "join",
			"x": "userTask", "y": "userTask"},
		[][2]string{{"inc1", "a"}, {"inc1", "b"}, {"a", "join1"}, {"b", "join1"}, {"x", "y"}},
		nil,
	)
	assert.Equal(t, "inc1", graph.branchGatewayOf("a"), "inclusive branches are governed the same way")
	assert.Equal(t, "", graph.branchGatewayOf("x"), "linear chain has no branch")
}

func TestBranchNodes_StopsAtJoin(t *testing.T) {
	// 分支扫描必须在 join 处截断：若把 join 之后的 tail 算进分支，它会参与
	// "分支是否了结"的判定，分支永远凑不齐。
	graph := newGraph(
		map[string]string{"fork1": "fork", "a": "userTask", "b": "userTask", "join1": "join", "tail": "userTask"},
		[][2]string{
			{"fork1", "a"}, {"fork1", "b"},
			{"a", "join1"}, {"b", "join1"},
			{"join1", "tail"},
		},
		nil,
	)
	assert.Equal(t, []string{"a"}, graph.branchNodes("a"), "branch scan must stop at join")
	assert.Equal(t, []string{"b"}, graph.branchNodes("b"))
	assert.Nil(t, graph.branchNodes(""))
}

func TestBranchNodes_SyncBranch_DoesNotCrossJoin(t *testing.T) {
	graph := newGraph(
		map[string]string{"fork1": "fork", "sync": "httpCall", "b": "userTask", "join1": "join", "tail": "userTask"},
		[][2]string{
			{"fork1", "sync"}, {"fork1", "b"},
			{"sync", "join1"}, {"b", "join1"},
			{"join1", "tail"},
		},
		nil,
	)
	assert.Equal(t, []string{"sync"}, graph.branchNodes("sync"),
		"sync-only branch must stay sync-only; must not pick up post-join tail")
}

// ---------------------------------------------------------------------------
// unsettledNodesInBranch：只认有任务行且未了结的节点
// ---------------------------------------------------------------------------

func TestUnsettledNodesInBranch(t *testing.T) {
	// fork → [sw → {a1, a2}, b] → join
	graph := newGraph(
		map[string]string{"fork1": "fork", "sw": "switch", "a1": "userTask", "a2": "userTask",
			"b": "userTask", "join1": "join"},
		[][2]string{
			{"fork1", "sw"}, {"fork1", "b"},
			{"sw", "a1"}, {"sw", "a2"},
			{"a1", "join1"}, {"a2", "join1"}, {"b", "join1"},
		},
		nil,
	)
	settled := func(_ string, rows []*model.WfTask) bool { return allRowsSettled(rows) }

	// 条件路由未命中 a2：a2 没有任务行，不算未完成
	tasks := rowsBy("sw", "a1", "b")
	assert.Empty(t, graph.unsettledNodesInBranch("sw", tasks, settled))
	// a1 仍有在途票
	tasks["a1"] = append(tasks["a1"], &model.WfTask{TaskDefKey: "a1", Status: string(enums.TaskStatusActive)})
	assert.Equal(t, []string{"a1"}, graph.unsettledNodesInBranch("sw", tasks, settled))
	// 兄弟分支在途
	tasks = rowsBy("sw", "a1")
	tasks["b"] = []*model.WfTask{{TaskDefKey: "b", Status: string(enums.TaskStatusActive)}}
	assert.Equal(t, []string{"b"}, graph.unsettledNodesInBranch("b", tasks, settled),
		"a suspend node without rows (not reached / not routed) is not pending")
}

// ---------------------------------------------------------------------------
// hasUnreachedSuspendAfter
// ---------------------------------------------------------------------------

func TestHasUnreachedSuspendAfter(t *testing.T) {
	// fork → [a → d(delay) → x, b]; fork → [c → sw → {t1, t2}]
	graph := newGraph(
		map[string]string{"fork1": "fork", "a": "userTask", "d": "delay", "x": "userTask",
			"b": "userTask", "c": "userTask", "sw": "switch", "t1": "userTask", "t2": "userTask",
			"join1": "join"},
		[][2]string{
			{"fork1", "a"}, {"fork1", "b"}, {"fork1", "c"},
			{"a", "d"}, {"d", "x"}, {"c", "sw"}, {"sw", "t1"}, {"sw", "t2"},
			{"x", "join1"}, {"b", "join1"}, {"t1", "join1"}, {"t2", "join1"},
		},
		nil,
	)

	// a 审批通过：下游 d 还没走到
	assert.True(t, graph.hasUnreachedSuspendAfter("a", rowsBy("a", "b", "c")),
		"unreached delay after the approval must re-drive the start node")
	// d 已走过、x 还没到
	assert.True(t, graph.hasUnreachedSuspendAfter("a", rowsBy("a", "d", "b")))
	// 全部走到了
	assert.False(t, graph.hasUnreachedSuspendAfter("a", rowsBy("a", "d", "x", "b")))
	// 条件路由后面走不走取决于条件，不在此判定
	assert.False(t, graph.hasUnreachedSuspendAfter("c", rowsBy("a", "b", "c")),
		"suspend nodes behind a conditional node are left to the restore drive")
	// 没有下游挂起节点
	assert.False(t, graph.hasUnreachedSuspendAfter("b", rowsBy("a", "b")))
	assert.False(t, graph.hasUnreachedSuspendAfter("", rowsBy("a")))
}

// ---------------------------------------------------------------------------
// walkExecutedPath / planBranchRestore：恢复入口
// ---------------------------------------------------------------------------

func TestWalkExecutedPath_FollowsTakenRoute(t *testing.T) {
	// fork → [sw → {a1, a2}, b] → join
	graph := newGraph(
		map[string]string{"fork1": "fork", "sw": "switch", "a1": "userTask", "a2": "userTask",
			"b": "userTask", "join1": "join"},
		[][2]string{
			{"fork1", "sw"}, {"fork1", "b"},
			{"sw", "a1"}, {"sw", "a2"},
			{"a1", "join1"}, {"a2", "join1"}, {"b", "join1"},
		},
		nil,
	)
	// 命中 a1
	path := graph.walkExecutedPath("sw", rowsBy("sw", "a1", "b"))
	assert.Equal(t, []string{"sw", "a1"}, path.nodes)
	assert.Equal(t, "a1", path.lastSuspend)
	// 命中默认分支 a2
	path = graph.walkExecutedPath("sw", rowsBy("sw", "a2"))
	assert.Equal(t, []string{"sw", "a2"}, path.nodes)
	// 分支根还没执行：空路径
	assert.Equal(t, executedPath{}, graph.walkExecutedPath("sw", rowsBy("b")))
}

func TestPlanBranchRestore(t *testing.T) {
	// fork → [a → cc → join, b]：cc 还没执行，重入 a 让它续流把 cc 跑完
	graph := newGraph(
		map[string]string{"fork1": "fork", "a": "userTask", "cc": "ccTask", "b": "userTask", "join1": "join"},
		[][2]string{
			{"fork1", "a"}, {"fork1", "b"},
			{"a", "cc"}, {"cc", "join1"}, {"b", "join1"},
		},
		nil,
	)
	entry, hop, ok := planBranchRestore(graph, "a", rowsBy("a", "b"))
	require.True(t, ok)
	assert.Equal(t, "a", entry, "unexecuted tail: re-drive the last suspend node")
	assert.False(t, hop)

	// b → join：路径已走到 join，末节点就是可重入的挂起节点
	entry, hop, ok = planBranchRestore(graph, "b", rowsBy("a", "b"))
	require.True(t, ok)
	assert.Equal(t, "b", entry)
	assert.False(t, hop)

	// a → d(delay) → join，d 已执行：越过 d，重入会重新计时
	delayTail := newGraph(
		map[string]string{"fork1": "fork", "a": "userTask", "d": "delay", "join1": "join"},
		[][2]string{{"fork1", "a"}, {"a", "d"}, {"d", "join1"}},
		nil,
	)
	entry, hop, ok = planBranchRestore(delayTail, "a", rowsBy("a", "d"))
	require.True(t, ok)
	assert.Equal(t, "d", entry, "executed delay must be hopped over, not re-entered")
	assert.True(t, hop)

	// a → d → svc → join，全部已执行：越过末节点 svc，同步节点重入会重复副作用
	syncTail := newGraph(
		map[string]string{"fork1": "fork", "a": "userTask", "d": "delay", "svc": "serviceTask", "join1": "join"},
		[][2]string{{"fork1", "a"}, {"a", "d"}, {"d", "svc"}, {"svc", "join1"}},
		nil,
	)
	entry, hop, ok = planBranchRestore(syncTail, "a", rowsBy("a", "d", "svc"))
	require.True(t, ok)
	assert.Equal(t, "svc", entry, "executed sync tail must be hopped over")
	assert.True(t, hop)

	// cc → join：纯同步分支不驱动
	syncOnly := newGraph(
		map[string]string{"fork1": "fork", "cc": "ccTask", "join1": "join"},
		[][2]string{{"fork1", "cc"}, {"cc", "join1"}},
		nil,
	)
	_, _, ok = planBranchRestore(syncOnly, "cc", rowsBy("cc"))
	assert.False(t, ok)

	// 分支根还没执行
	_, _, ok = planBranchRestore(graph, "a", rowsBy("b"))
	assert.False(t, ok)
}

func TestRestoreHopRequest_MarksHopNode(t *testing.T) {
	msg := types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`)
	req := restoreHopRequest("svc", msg)
	assert.Equal(t, "svc", req.NodeId)
	assert.Equal(t, []string{types.Success}, req.RelationTypes)
	assert.Equal(t, "svc", req.Msg.GetMetadata().GetValue(constants.KeyForkResumeHop))
}

// ---------------------------------------------------------------------------
// allRowsSettled
// ---------------------------------------------------------------------------

func TestAllRowsSettled(t *testing.T) {
	completed := string(enums.ApprovalResultApproved)

	cases := []struct {
		name string
		rows []*model.WfTask
		want bool
	}{
		{"empty", nil, false},
		{"one completed", []*model.WfTask{
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
		}, true},
		{"one active", []*model.WfTask{
			{Status: string(enums.TaskStatusActive)},
		}, false},
		{"mix completed and active", []*model.WfTask{
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
			{Status: string(enums.TaskStatusActive)},
		}, false},
		{"all completed (countersign)", []*model.WfTask{
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
		}, true},
		{"or-sign: completed plus terminated siblings", []*model.WfTask{
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
			{Status: string(enums.TaskStatusTerminated)},
			{Status: string(enums.TaskStatusTerminated)},
		}, true},
		{"all terminated, no completed vote", []*model.WfTask{
			{Status: string(enums.TaskStatusTerminated)},
			{Status: string(enums.TaskStatusTerminated)},
		}, false},
		{"completed plus pending sequential row", []*model.WfTask{
			{Status: string(enums.TaskStatusCompleted), EndReason: &completed},
			{Status: string(enums.TaskStatusPending)},
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, allRowsSettled(c.rows))
		})
	}
}

// ---------------------------------------------------------------------------
// sortedKeys
// ---------------------------------------------------------------------------

func TestSortedKeys(t *testing.T) {
	in := map[string]bool{"c": true, "a": true, "b": false}
	got := sortedKeys(in)
	assert.Equal(t, []string{"a", "b", "c"}, got, "should be sorted alphabetically")
}

func TestSortedKeys_Empty(t *testing.T) {
	assert.Equal(t, []string{}, sortedKeys(nil))
}

// ---------------------------------------------------------------------------
// InvalidateForkGraphCache
// ---------------------------------------------------------------------------

func TestInvalidateForkGraphCache(t *testing.T) {
	forkGraphCache.Store("proc_test_invalidate", &forkGraph{})
	forkGraphCache.Store("proc_keep", &forkGraph{})

	InvalidateForkGraphCache("proc_test_invalidate")

	_, ok1 := forkGraphCache.Load("proc_test_invalidate")
	_, ok2 := forkGraphCache.Load("proc_keep")
	assert.False(t, ok1, "target entry should be removed")
	assert.True(t, ok2, "unrelated entries should remain")

	// Cleanup
	InvalidateForkGraphCache("proc_keep")
}

func TestInvalidateForkGraphCache_EmptyID(t *testing.T) {
	// Should be a no-op, not panic.
	InvalidateForkGraphCache("")
}

// ---------------------------------------------------------------------------
// buildBranchResumeMsg — delay offset injection
// ---------------------------------------------------------------------------

func TestBuildBranchResumeMsg_InjectsDelayOffsetForDelayTask(t *testing.T) {
	// delay 类型的 task 注入 _delayOffsetMs。
	inst := &model.WfInstance{
		ID:        "inst-1",
		ProcessID: "proc-1",
		TenantID:  "tenant-1",
		CreatedBy: "owner-1",
		Variables: strPtr(`{"x":1}`),
	}
	delayTask := &model.WfTask{
		ID:         "delay-task",
		TaskDefKey: "delay_node",
		TaskType:   constants.TaskTypeDelay,
		Status:     string(enums.TaskStatusCompleted),
		CreatedAt:  time.Now().Add(-5 * time.Second),
		Variables:  strPtr(`{"d":1}`),
	}
	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "delay_node", []*model.WfTask{delayTask})

	offset := msg.Metadata.GetValue(constants.KeyDelayOffsetMs)
	assert.NotEmpty(t, offset, "_delayOffsetMs must be set for delay task")
	assert.Empty(t, msg.Metadata.GetValue(constants.KeyTaskID),
		"task_id must NOT be injected to avoid downstream TaskCreator confusion")
	assert.Equal(t, "tenant-1", msg.Metadata.GetValue(constants.KeyTenantID))
	assert.Equal(t, "inst-1", msg.Metadata.GetValue(constants.KeyInstanceID))
	assert.Equal(t, "1", msg.Metadata.GetValue(constants.KeyForkResume),
		"branch resume messages are flagged so the restore drive does not re-trigger itself")
}

func TestBuildBranchResumeMsg_NoDelayOffsetForUserTask(t *testing.T) {
	inst := &model.WfInstance{
		ID:        "inst-1",
		ProcessID: "proc-1",
		TenantID:  "tenant-1",
	}
	userTask := &model.WfTask{
		ID:         "user-task",
		TaskDefKey: "task_node",
		TaskType:   constants.TaskTypeUserTask,
		Status:     string(enums.TaskStatusCompleted),
		Variables:  strPtr(`{"u":1}`),
	}
	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "task_node", []*model.WfTask{userTask})

	assert.Empty(t, msg.Metadata.GetValue(constants.KeyDelayOffsetMs),
		"_delayOffsetMs must NOT be set for non-delay task")
}

func TestBuildBranchResumeMsg_FallsBackToInstanceVars(t *testing.T) {
	// rows 为空（分支还没创建 task）→ 用 instance.Variables 兜底
	inst := &model.WfInstance{
		ID:        "inst-1",
		ProcessID: "proc-1",
		TenantID:  "tenant-1",
		Variables: strPtr(`{"from_instance":true}`),
	}
	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "node_x", nil)

	assert.Equal(t, `{"from_instance":true}`, msg.GetData(),
		"should fall back to instance.Variables when no task rows")
	assert.Empty(t, msg.Metadata.GetValue(constants.KeyTaskID),
		"task_id should be empty when no rows")
}

func TestBuildBranchResumeMsg_EmptyVarsFallback(t *testing.T) {
	// 完全没变量：rows 空 + instance vars 空
	inst := &model.WfInstance{ID: "i", ProcessID: "p", TenantID: "t"}
	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "n", nil)
	assert.Equal(t, "{}", msg.GetData(), "should default to empty JSON object")
}

func TestBuildBranchResumeMsg_BusinessKeyPropagated(t *testing.T) {
	inst := &model.WfInstance{
		ID:          "i",
		ProcessID:   "p",
		TenantID:    "t",
		BusinessKey: strPtr("biz-123"),
	}
	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "n", nil)
	assert.Equal(t, "biz-123", msg.Metadata.GetValue(constants.KeyBusinessKey),
		"BusinessKey should propagate to resume msg")
}

// ---------------------------------------------------------------------------
// buildBranchResumeMsg 不注入 task_id
//
// 注入的 task_id 会通过 userTask.TellSuccess(msg.Copy()) 传播到下游 → join → end，
// 让 end 节点的 TaskCreator.Before 误以为"task 已存在"跳过 CreateTask，
// 导致 wf_hi_task 缺少 end 记录。因此不注入 task_id，
// 让下游节点（sendEmail、end 等）正常 CreateTask。
// ---------------------------------------------------------------------------

func TestBuildBranchResumeMsg_NoTaskIDMetadata(t *testing.T) {
	inst := &model.WfInstance{
		ID:        "inst-1",
		ProcessID: "proc-1",
		TenantID:  "tenant-1",
		CreatedBy: "starter",
		Variables: strPtr("{}"),
	}
	taskRows := []*model.WfTask{
		{
			ID:         "task-1",
			TaskDefKey: "task_a",
			TaskType:   constants.TaskTypeUserTask,
			Variables:  strPtr(`{"a_unique": "AAA"}`),
			CreatedAt:  time.Now(),
		},
	}

	s := &RuntimeServiceImpl{}
	msg := s.buildBranchResumeMsg(inst, "task_a", taskRows)

	assert.Empty(t, msg.GetMetadata().GetValue(constants.KeyTaskID),
		"buildBranchResumeMsg must NOT inject task_id (would propagate to end and break TaskCreator)")
	assert.Equal(t, "inst-1", msg.GetMetadata().GetValue(constants.KeyInstanceID))
	assert.Equal(t, "proc-1", msg.GetMetadata().GetValue(constants.KeyProcessID))
	assert.Contains(t, msg.GetData(), "a_unique",
		"each branch's msg carries its own task.Variables")
}
