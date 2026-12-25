package components

import (
	"testing"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
)

// prevTargetCtx 只带链定义与自身节点 ID 的 RuleContext，没实现的方法不在被测路径上。
type prevTargetCtx struct {
	types.RuleContext
	self string
	def  *types.RuleChain
}

func (c *prevTargetCtx) GetSelfId() string { return c.self }

func (c *prevTargetCtx) RuleChain() types.NodeCtx { return &prevTargetChain{def: c.def} }

type prevTargetChain struct {
	types.ChainCtx
	def *types.RuleChain
}

func (c *prevTargetChain) Definition() *types.RuleChain { return c.def }

// chainFromConns 按书写顺序连边生成链定义。
func chainFromConns(nodeTypes map[string]string, conns ...[2]string) *types.RuleChain {
	chain := &types.RuleChain{Metadata: types.RuleMetadata{Connections: make([]types.NodeConnection, 0, len(conns))}}
	for id, typ := range nodeTypes {
		chain.Metadata.Nodes = append(chain.Metadata.Nodes, &types.RuleNode{Id: id, Type: typ})
	}
	for _, c := range conns {
		chain.Metadata.Connections = append(chain.Metadata.Connections, types.NodeConnection{FromId: c[0], ToId: c[1], Type: types.Success})
	}
	return chain
}

var prevTargetNodeTypes = map[string]string{
	"start": "startTask", "a": "userTask", "b": "userTask",
	"w": "waitTask", "sw": "switch", "inc": "inclusive", "fork": "fork",
}

func TestFindPrevUserTaskNodeID(t *testing.T) {
	cases := []struct {
		name  string
		conns [][2]string
		want  string
	}{
		{"直接前驱是审批节点", [][2]string{{"start", "a"}, {"a", "b"}}, "a"},
		{"穿过等待节点", [][2]string{{"a", "w"}, {"w", "b"}}, "a"},
		{"穿过条件分支", [][2]string{{"a", "sw"}, {"sw", "w"}, {"w", "b"}}, "a"},
		{"inclusive 是边界，退回等待节点", [][2]string{{"a", "inc"}, {"inc", "w"}, {"w", "b"}}, "w"},
		{"fork 是边界，退回等待节点", [][2]string{{"a", "fork"}, {"fork", "w"}, {"w", "b"}}, "w"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := &UserTaskNode{}
			ctx := &prevTargetCtx{self: "b", def: chainFromConns(prevTargetNodeTypes, tc.conns...)}
			require.Equal(t, tc.want, n.findPrevUserTaskNodeID(ctx))
		})
	}
}

func TestFindPrevUserTaskNodeID_NoDefinition(t *testing.T) {
	n := &UserTaskNode{}
	require.Empty(t, n.findPrevUserTaskNodeID(&prevTargetCtx{self: "b"}))
	require.Empty(t, n.findPrevUserTaskNodeID(&prevTargetCtx{self: "b", def: chainFromConns(prevTargetNodeTypes)}))
}

// 部署期校验的回退目标须与运行期跳转目标一致，否则校验覆盖的不是实际回退的区域。
func TestRejectRollbackTarget_MatchesRuntimePrev(t *testing.T) {
	conns := [][2]string{
		{"start", "a"}, {"a", "sw"}, {"sw", "w"}, {"a", "inc"}, {"inc", "w"}, {"w", "b"}, {"a", "fork"}, {"fork", "b"},
	}
	def := chainFromConns(prevTargetNodeTypes, conns...)
	graph := service.BuildChainGraph(def)
	cfg := &UserTaskNodeConfiguration{Reject: RejectConfig{Strategy: RejectStrategyToPrev}}

	target, ok := rejectRollbackTarget(graph, "b", cfg)
	require.True(t, ok)
	require.Equal(t, "a", target)
	require.Equal(t, target, (&UserTaskNode{}).findPrevUserTaskNodeID(&prevTargetCtx{self: "b", def: def}))
}
