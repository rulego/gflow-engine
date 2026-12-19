// Package enginejoin — 直接驱动 rulego 引擎，守住并行汇合（join）的放行语义。
//
// GFlow 的并行/包容网关直接复用 rulego 的 fork/join 组件，这里不经过 BPM 节点，
// 用纯同步链隔离验证引擎行为。当前守住的是菱形汇合：单个 fork 下两个 join，
// 外层 join 必须等内层 join 放行后才能推进。
package enginejoin

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
)

// sinkNode 记录到达次数与消息内容的终端节点。
type sinkNode struct{}

var (
	sinkRegisterOnce sync.Once
	sinkHits         int32
	sinkData         atomic.Value
)

func (n *sinkNode) Type() string                                     { return "gflowTestSink" }
func (n *sinkNode) New() types.Node                                  { return &sinkNode{} }
func (n *sinkNode) Init(_ types.Config, _ types.Configuration) error { return nil }
func (n *sinkNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	atomic.AddInt32(&sinkHits, 1)
	sinkData.Store(msg.GetData())
	// 终端节点要结束本分支，否则外层 join 的续流永不结清、引擎在途计数回不到 0。
	ctx.DoOnEnd(msg, nil, types.Success)
}
func (n *sinkNode) Destroy() {}

// activeCounter rulego 引擎内嵌优雅停机组件的活跃消息计数，接口未暴露，经断言读取。
type activeCounter interface {
	GetActiveOperations() int64
}

// 菱形汇合：fork → [a, b] → join0，fork → c → join1，join0 → join1 → 终端。
// c 在 0.1s 先到 join1，join0 要到 1.8s 才收齐 a、b。
//
// fork 在 b 送达 join0 时排空。此时 join1 的公共祖先（fork）已排空、c 已送达、
// join0 尚未送达：join0 既是 join1 的前驱自身、又在等前驱，join1 必须把它当作
// 等待中的前驱继续等，放行时终端要同时拿到 c 与 join0 的结果。
func TestJoin_DiamondWaitsForInnerJoin(t *testing.T) {
	sinkRegisterOnce.Do(func() { require.NoError(t, rulego.Registry.Register(&sinkNode{})) })
	atomic.StoreInt32(&sinkHits, 0)
	sinkData.Store("")

	dsl := `{
      "ruleChain": {"id":"diamond_join","name":"diamond_join","root":true},
      "metadata": {
        "firstNodeIndex": 0,
        "nodes": [
          {"id":"fork","type":"fork"},
          {"id":"a","type":"delay","configuration":{"delayMs":1500}},
          {"id":"b","type":"delay","configuration":{"delayMs":1800}},
          {"id":"c","type":"delay","configuration":{"delayMs":100}},
          {"id":"j0","type":"join","configuration":{"timeout":10}},
          {"id":"j1","type":"join","configuration":{"timeout":10}},
          {"id":"end","type":"gflowTestSink"}
        ],
        "connections": [
          {"fromId":"fork","toId":"a","type":"Success"},
          {"fromId":"fork","toId":"b","type":"Success"},
          {"fromId":"fork","toId":"c","type":"Success"},
          {"fromId":"a","toId":"j0","type":"Success"},
          {"fromId":"b","toId":"j0","type":"Success"},
          {"fromId":"c","toId":"j1","type":"Success"},
          {"fromId":"j0","toId":"j1","type":"Success"},
          {"fromId":"j1","toId":"end","type":"Success"}
        ]
      }
    }`
	// 独立引擎池：rulego.New 走全局默认池，同 id 第二次拿到的是上一轮已 Stop 的引擎
	pool := rulego.NewRuleGo()
	exec, err := pool.New("diamond_join", []byte(dsl), rulego.WithConfig(rulego.NewConfig()))
	require.NoError(t, err, "new rule engine")
	defer pool.Del("diamond_join")

	exec.OnMsg(types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{"v":1}`))

	counter, ok := exec.(activeCounter)
	require.True(t, ok, "rule engine should expose its in-flight message counter")
	require.Eventually(t, func() bool { return counter.GetActiveOperations() == 0 && atomic.LoadInt32(&sinkHits) > 0 },
		8*time.Second, 50*time.Millisecond, "chain should drain and reach the sink exactly once")

	assert.Equal(t, int32(1), atomic.LoadInt32(&sinkHits), "outer join should fire exactly once")
	data, _ := sinkData.Load().(string)
	assert.Contains(t, data, `"nodeId":"c"`, "outer join must carry the c branch: %s", data)
	assert.Contains(t, data, `"nodeId":"j0"`, "outer join must wait for the inner join and carry its merged result: %s", data)
}
