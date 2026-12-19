package components

// Tests for reject-jump reset region computation: the region between the jump
// target and the rejecting node must cover every userTask on the re-execution
// path (middle nodes would otherwise keep their completed tasks and be silently
// auto-passed on re-entry), while parallel branches outside the region must be
// left untouched (terminating their in-flight tasks would starve the join).

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/engine"
	"github.com/stretchr/testify/require"
)

func graphFromConns(nodeTypes map[string]string, conns [][2]string) *nodeGraph {
	g := &nodeGraph{
		nodeTypes: nodeTypes,
		forward:   make(map[string][]string),
		backward:  make(map[string][]string),
	}
	for _, c := range conns {
		g.forward[c[0]] = append(g.forward[c[0]], c[1])
		g.backward[c[1]] = append(g.backward[c[1]], c[0])
	}
	return g
}

func contains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

// 线性链 start→A→B→C：从 C 驳回回跳 A，A/B/C 三个审批节点全部重审
func TestRejectResetNodes_LinearChain(t *testing.T) {
	g := graphFromConns(
		map[string]string{"start": "startTask", "A": "userTask", "B": "userTask", "C": "userTask", "end": "end"},
		[][2]string{{"start", "A"}, {"A", "B"}, {"B", "C"}, {"C", "end"}},
	)
	got := rejectResetNodes(g, "A", "C")
	require.Len(t, got, 3)
	require.True(t, contains(got, "A"), "目标节点必须清理")
	require.True(t, contains(got, "B"), "中间节点旧完成态必须清理，否则重入被静默自动通过")
	require.True(t, contains(got, "C"), "驳回节点自身必须清理，防回流死循环")
}

// 驳回点下游的并行分支不在回流路径上，保持原状
func TestRejectResetNodes_ParallelBranchOutsideRegion(t *testing.T) {
	g := graphFromConns(
		map[string]string{
			"start": "startTask", "A": "userTask", "B": "userTask", "C": "userTask",
			"D": "userTask", "join": "join", "end": "end",
		},
		[][2]string{
			{"start", "A"}, {"A", "B"}, {"B", "C"}, {"C", "join"},
			{"join", "D"}, {"D", "end"},
		},
	)
	got := rejectResetNodes(g, "A", "C")
	require.Len(t, got, 3)
	require.False(t, contains(got, "D"), "驳回点下游分支不在回流路径，不得清理")
}

// startTask 与 end 等非 userTask 节点不参与清理
func TestRejectResetNodes_OnlyUserTasks(t *testing.T) {
	g := graphFromConns(
		map[string]string{"start": "startTask", "A": "userTask", "end": "end"},
		[][2]string{{"start", "A"}, {"A", "end"}},
	)
	got := rejectResetNodes(g, "start", "A")
	require.Len(t, got, 1)
	require.Equal(t, "A", got[0])
}

// 定义缺失时返回空（调用方按空区域跳过清理，不 panic）
func TestRejectResetNodes_NilGraph(t *testing.T) {
	require.Empty(t, rejectResetNodes(nil, "A", "C"))
}

// 区域内的 AI 节点一并清理：人工兜底票挂在 AI 节点名下，留着会让重入沿旧结论放行；
// 抄送等不带任务的节点不参与
func TestRejectResetNodes_IncludesAINodes(t *testing.T) {
	g := graphFromConns(
		map[string]string{"start": "startTask", "A": "userTask", "AI": "aiAgent", "cc": "ccTask", "B": "userTask", "end": "end"},
		[][2]string{{"start", "A"}, {"A", "AI"}, {"AI", "cc"}, {"cc", "B"}, {"B", "end"}},
	)
	got := rejectResetNodes(g, "A", "B")
	require.Len(t, got, 3)
	for _, id := range []string{"A", "AI", "B"} {
		require.True(t, contains(got, id), "节点 %s 应在重执行区域内", id)
	}
	require.False(t, contains(got, "cc"))
}

// 重执行区域内的子流程节点要作废上一轮子实例；区域外的子流程与其它类型节点不参与
func TestRejectRegionSubProcessNodes(t *testing.T) {
	g := graphFromConns(
		map[string]string{
			"start": "startTask", "A": "userTask", "sub1": "subProcess", "B": "userTask",
			"sub2": "subProcess", "C": "userTask", "end": "end",
		},
		[][2]string{
			{"start", "A"}, {"A", "sub1"}, {"sub1", "B"}, {"B", "sub2"}, {"sub2", "C"}, {"C", "end"},
		},
	)
	// B 驳回到 A：A 与 B 之间的子流程节点在区域内，B 下游的不在
	require.Equal(t, []string{"sub1"}, rejectRegionSubProcessNodes(g, "A", "B"))
	// 回退目标自身是子流程节点：重走从这个节点开始，上一轮子实例同样作废
	require.Equal(t, []string{"sub1"}, rejectRegionSubProcessNodes(g, "sub1", "sub1"))
	require.Empty(t, rejectRegionSubProcessNodes(nil, "A", "B"))
}

// 会签（approveMode=all）即全员通过，一票否决条件已内化到模式判断，无独立规则解析

// 回归：代审驳回方向的事件曾丢 OnBehalfOf——RuleContext 不携带调用链 ctx，
// 派发器的 ctx 注入取不到，被代人只能从链元数据回读（executeNextLocked 写入）。
func TestFireRejectedEvent_CarriesOnBehalfOfFromMetadata(t *testing.T) {
	got := make(chan service.TaskEvent, 1)
	node := &UserTaskNode{
		TaskEventListener: func(_ context.Context, evt service.TaskEvent) {
			got <- evt
		},
	}
	md := types.NewMetadata()
	md.PutValue(constants.KeyOperator, "admin")
	md.PutValue(constants.KeyOnBehalfOf, "victim")
	msg := types.NewMsg(0, "inst-1", types.JSON, md, "{}")

	node.fireRejectedEvent(engine.NewRuleContext(context.Background(), types.Config{}, nil, nil, nil, nil, nil, nil),
		msg, "inst-1", "不同意")

	select {
	case evt := <-got:
		require.Equal(t, "admin", evt.FromUser)
		require.Equal(t, "victim", evt.OnBehalfOf, "代审驳回事件必须带被代人，宿主的代审通知靠它")
	case <-time.After(3 * time.Second):
		t.Fatal("rejected 事件未派发")
	}
}
