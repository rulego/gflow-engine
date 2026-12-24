package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// chainGraphOf 按书写顺序连边构图，邻接表顺序与这里一致。
func chainGraphOf(nodeTypes map[string]string, edges ...[2]string) *ChainGraph {
	g := &ChainGraph{
		NodeIDs:   make(map[string]struct{}, len(nodeTypes)),
		NodeTypes: nodeTypes,
		Forward:   map[string][]string{},
		Backward:  map[string][]string{},
	}
	for id := range nodeTypes {
		g.NodeIDs[id] = struct{}{}
	}
	for _, e := range edges {
		g.Forward[e[0]] = append(g.Forward[e[0]], e[1])
		g.Backward[e[1]] = append(g.Backward[e[1]], e[0])
	}
	return g
}

var rollbackTestNodeTypes = map[string]string{
	"start": "startTask", "root": "start",
	"a": "userTask", "a2": "userTask", "b": "userTask", "c": "userTask",
	"w": "waitTask", "d": "delay", "ai": "aiAgent", "s": "serviceTask", "x": "serviceTask", "cc": "ccTask", "sub": "subProcess",
	"sw": "switch", "cond": "condition", "js": "jsSwitch", "mt": "msgTypeSwitch",
	"fork": "fork", "join": "join", "inc": "inclusive",
}

func TestPrevUserTaskNodeID(t *testing.T) {
	cases := []struct {
		name  string
		edges [][2]string
		want  string
	}{
		{"直接前驱就是审批节点", [][2]string{{"start", "a"}, {"a", "b"}}, "a"},
		{"穿过等待节点", [][2]string{{"start", "a"}, {"a", "w"}, {"w", "b"}}, "a"},
		{"穿过多个非审批节点", [][2]string{{"a", "d"}, {"d", "ai"}, {"ai", "s"}, {"s", "x"}, {"x", "cc"}, {"cc", "b"}}, "a"},
		{"穿过条件分支", [][2]string{{"a", "sw"}, {"sw", "b"}}, "a"},
		{"穿过条件节点与服务任务", [][2]string{{"a", "cond"}, {"cond", "x"}, {"x", "b"}}, "a"},
		{"穿过 jsSwitch", [][2]string{{"a", "js"}, {"js", "w"}, {"w", "b"}}, "a"},
		{"穿过 msgTypeSwitch", [][2]string{{"a", "mt"}, {"mt", "b"}}, "a"},
		{"fork 是边界，退回首个非开始前驱", [][2]string{{"a", "fork"}, {"fork", "b"}, {"fork", "c"}}, "fork"},
		{"join 是边界", [][2]string{{"a", "join"}, {"c", "join"}, {"join", "b"}}, "join"},
		{"inclusive 是边界", [][2]string{{"a", "inc"}, {"inc", "w"}, {"w", "b"}}, "w"},
		{"上游没有审批节点时退回首个非开始前驱", [][2]string{{"start", "w"}, {"w", "b"}}, "w"},
		{"前驱只有开始节点", [][2]string{{"start", "b"}}, ""},
		{"同深度多个审批节点取边序在前的", [][2]string{{"a", "x"}, {"a2", "x"}, {"x", "b"}}, "a"},
		{"回边不成环", [][2]string{{"a", "x"}, {"x", "b"}, {"b", "x"}}, "a"},
		{"rulego 原生开始节点同样排除", [][2]string{{"root", "b"}}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := chainGraphOf(rollbackTestNodeTypes, tc.edges...)
			require.Equal(t, tc.want, PrevUserTaskNodeID(g, "b"))
		})
	}
}

func TestPrevUserTaskNodeID_EmptyInputs(t *testing.T) {
	require.Empty(t, PrevUserTaskNodeID(nil, "b"))
	g := chainGraphOf(rollbackTestNodeTypes, [2]string{"a", "b"})
	require.Empty(t, PrevUserTaskNodeID(g, "missing"))
}

func TestRollbackRegionForked(t *testing.T) {
	cases := []struct {
		name  string
		edges [][2]string
		want  bool
	}{
		{"区域含 fork", [][2]string{{"a", "fork"}, {"fork", "c"}, {"fork", "x"}, {"x", "b"}}, true},
		{"区域含 join", [][2]string{{"a", "x"}, {"x", "join"}, {"c", "join"}, {"join", "b"}}, true},
		{"区域含 inclusive", [][2]string{{"a", "inc"}, {"inc", "x"}, {"x", "b"}}, true},
		{"区域只含条件分支", [][2]string{{"a", "sw"}, {"sw", "b"}}, false},
		{"并行网关在区域外", [][2]string{{"a", "fork"}, {"fork", "c"}, {"a", "x"}, {"x", "b"}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := chainGraphOf(rollbackTestNodeTypes, tc.edges...)
			require.Equal(t, tc.want, g.RollbackRegionForked("a", "b"))
		})
	}
	require.False(t, (*ChainGraph)(nil).RollbackRegionForked("a", "b"))
	g := chainGraphOf(rollbackTestNodeTypes, [2]string{"a", "b"})
	require.False(t, g.RollbackRegionForked("", "b"))
}
