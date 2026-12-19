package service

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
)

// driveFailureLogger 靠 per-call OnEnd 回调观测链中途失败。节点 TellFailure 且无
// Failure 后继时 rulego 走 DoOnEnd(msg, err, Failure)，受 OnEndWithFailure 门控，
// NewConfig 默认 true；上游改掉默认值，失败终态就一条日志都不落。
func TestDriveFailureLoggerFiresOnMidChainFailure(t *testing.T) {
	// jsFilter 抛错走 TellFailure 且无 Failure 后继 → DoOnEnd(msg, err, Failure)
	dsl := `{
		"ruleChain": {"id":"fail-observe","name":"fail-observe","root":true},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [
				{"id":"s1","type":"jsFilter","configuration":{"jsScript":"throw new Error('boom');"}},
				{"id":"end","type":"end"}
			],
			"connections": [
				{"fromId":"s1","toId":"end","type":"Success"}
			]
		}
	}`

	var fired atomic.Int32
	var relMu sync.Mutex
	lastRelation := ""

	pool := rulego.NewRuleGo()
	exec, err := pool.New("fail-observe", []byte(dsl), rulego.WithConfig(rulego.NewConfig()))
	if err != nil {
		t.Fatalf("构建规则链失败: %v", err)
	}
	defer pool.Del("fail-observe")

	// 回调在 rulego 的工作协程里执行，与断言侧的读写需要加锁
	msg := types.NewMsg(0, "wf", types.JSON, types.NewMetadata(), `{"product":"test"}`)
	exec.OnMsg(msg,
		types.WithOnEnd(func(ctx types.RuleContext, msg types.RuleMsg, err error, relationType string) {
			relMu.Lock()
			lastRelation = relationType
			relMu.Unlock()
			fired.Add(1)
		}))

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && fired.Load() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if fired.Load() == 0 {
		t.Fatalf("链中途失败（Failure 关系）未触发 OnEnd 回调，driveFailureLogger 观测不到")
	}
	relMu.Lock()
	relation := lastRelation
	relMu.Unlock()
	if !strings.Contains(strings.ToLower(relation), "fail") {
		t.Fatalf("回调关系类型=%q，期望 Failure", relation)
	}
}
