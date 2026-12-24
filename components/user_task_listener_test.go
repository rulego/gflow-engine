/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package components

import (
	"io"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/utils/cache"
	"github.com/sirupsen/logrus"
)

func TestParseNodeListeners(t *testing.T) {
	valid := []interface{}{
		map[string]interface{}{"event": "enter", "function": "fn_a"},
		map[string]interface{}{"event": "leave", "function": "fn_b"},
	}
	got := parseNodeListeners(valid)
	if len(got) != 2 || got[0].Event != "enter" || got[0].Function != "fn_a" || got[1].Event != "leave" || got[1].Function != "fn_b" {
		t.Fatalf("parseNodeListeners() = %+v", got)
	}

	if parseNodeListeners("not-an-array") != nil {
		t.Fatalf("非数组应返回 nil")
	}
	if parseNodeListeners(nil) != nil {
		t.Fatalf("nil 应返回 nil")
	}

	// 非法条目逐个跳过，合法条目保留
	mixed := []interface{}{
		"not-an-object",
		map[string]interface{}{"event": "unknown", "function": "fn_x"},
		map[string]interface{}{"event": "enter", "function": ""},
		map[string]interface{}{"event": "enter"},
		map[string]interface{}{"event": "leave", "function": "fn_ok"},
	}
	got = parseNodeListeners(mixed)
	if len(got) != 1 || got[0].Function != "fn_ok" {
		t.Fatalf("非法条目应被跳过, got %+v", got)
	}
}

// listenerPassThroughMethods 护栏允许原样透传的 RuleContext 方法：只读访问，以及
// 不改驱动状态的调用。名单之外的方法都必须由护栏自己实现，否则会经内嵌落到主流程
// 的真实上下文上。rulego 给接口加方法时这个名单要跟着过一遍，测试会逼着改。
var listenerPassThroughMethods = map[string]bool{
	"NewMsg": true, "GetSelfId": true, "Self": true, "From": true, "RuleChain": true, "Config": true,
	"SubmitTask": true, "GetEndFunc": true, "GetContext": true, "GetCallbackFunc": true, "OnDebug": true,
	"GetOut": true, "GetErr": true, "GetRelationTypes": true, "GlobalCache": true, "ChainCache": true,
	"GetEnv": true, "GetNodeRuleMsg": true,
}

// TestListenerRouteContextOverridesFlowMethods 内嵌上下文为 nil：护栏没覆写的方法
// 一调用就 panic，不 panic 即证明该方法由护栏接管、碰不到主流程。
func TestListenerRouteContextOverridesFlowMethods(t *testing.T) {
	silenceLogs(t)
	guard := &listenerRouteContext{node: "node-1", function: "fn-1"}
	guardType := reflect.TypeOf(guard)
	iface := reflect.TypeOf((*types.RuleContext)(nil)).Elem()
	overridden := 0
	for i := 0; i < iface.NumMethod(); i++ {
		m := iface.Method(i)
		if listenerPassThroughMethods[m.Name] {
			continue
		}
		method, ok := guardType.MethodByName(m.Name)
		if !ok {
			t.Fatalf("%s 不在护栏的方法集里", m.Name)
		}
		args := []reflect.Value{reflect.ValueOf(guard)}
		for j := 1; j < method.Type.NumIn(); j++ {
			args = append(args, reflect.Zero(method.Type.In(j)))
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s 未被护栏接管，落到了内嵌的真实上下文上: %v", m.Name, r)
				}
			}()
			if method.Type.IsVariadic() {
				method.Func.CallSlice(args)
			} else {
				method.Func.Call(args)
			}
		}()
		overridden++
	}
	if overridden == 0 {
		t.Fatal("没有枚举到需要护栏接管的方法")
	}
}

// silenceLogs 用例期间丢弃日志输出：护栏每拦一次调用记一条告警，测试只关心
// 调用有没有落到真实上下文上。
func silenceLogs(t *testing.T) {
	t.Helper()
	out := logrus.StandardLogger().Out
	logrus.SetOutput(io.Discard)
	t.Cleanup(func() { logrus.SetOutput(out) })
}

// TestListenerRouteContextSuppressedResults 护栏吞掉调用后的返回值：不续流、
// 不换上下文，调用方拿到的仍是护栏自身。
func TestListenerRouteContextSuppressedResults(t *testing.T) {
	guard := &listenerRouteContext{}
	if guard.TellCollect(types.RuleMsg{}, nil) {
		t.Fatal("TellCollect 应返回 false，不注册收集回调")
	}
	if got := guard.SetContext(nil); got != types.RuleContext(guard) {
		t.Fatalf("SetContext 应原样返回护栏，得到 %T", got)
	}
}

// cacheOnlyCtx 只提供缓存的 RuleContext。
type cacheOnlyCtx struct {
	types.RuleContext
	cache types.Cache
}

func (c *cacheOnlyCtx) GlobalCache() types.Cache { return c.cache }
func (c *cacheOnlyCtx) ChainCache() types.Cache  { return c.cache }

// TestListenerRouteContextCacheIsReadOnly 监听器拿到的缓存可读不可写：往里写键、
// 删键都不落到主流程的真实缓存上。
func TestListenerRouteContextCacheIsReadOnly(t *testing.T) {
	real := cache.NewMemoryCache(time.Minute)
	if err := real.Set("k", "v", "1h"); err != nil {
		t.Fatalf("seed cache: %v", err)
	}
	guard := &listenerRouteContext{RuleContext: &cacheOnlyCtx{cache: real}}

	for name, c := range map[string]types.Cache{"global": guard.GlobalCache(), "chain": guard.ChainCache()} {
		if v, err := c.Get("k"); err != nil || v != "v" {
			t.Fatalf("%s 缓存应读到真实值 v，得到 %v, %v", name, v, err)
		}
		if err := c.Set("k", "changed", "1h"); err != nil {
			t.Fatalf("%s 缓存写入应被静默丢弃，得到 %v", name, err)
		}
		if err := c.Set("added", 1, "1h"); err != nil {
			t.Fatalf("%s 缓存写入应被静默丢弃，得到 %v", name, err)
		}
		if err := c.DeleteByPrefix("k"); err != nil {
			t.Fatalf("%s 缓存删除应被静默丢弃，得到 %v", name, err)
		}
		if err := c.Delete("k"); err != nil {
			t.Fatalf("%s 缓存删除应被静默丢弃，得到 %v", name, err)
		}
	}
	if v, _ := real.Get("k"); v != "v" {
		t.Fatalf("监听器的写入改动了真实缓存: %v", v)
	}
	if real.Has("added") {
		t.Fatal("监听器的写入落到了真实缓存上")
	}
}

// registerListenerFnForTest 经 Services 注册表注册测试监听函数，用例结束注销。
func registerListenerFnForTest(t *testing.T, name string, fn func(ctx types.RuleContext, msg types.RuleMsg)) {
	t.Helper()
	Services.Register(ServiceFuncDef{Name: name}, fn)
	t.Cleanup(func() { Services.Unregister(name) })
}

// TestFireNodeListeners 触发行为：按事件过滤、未注册函数跳过、panic 吞掉不断链。
func TestFireNodeListeners(t *testing.T) {
	var mu sync.Mutex
	var called []string
	name := "nl_ut_test_fn"
	registerListenerFnForTest(t, name, func(ctx types.RuleContext, msg types.RuleMsg) {
		mu.Lock()
		called = append(called, "invoked")
		mu.Unlock()
	})
	boom := "nl_ut_test_boom"
	registerListenerFnForTest(t, boom, func(ctx types.RuleContext, msg types.RuleMsg) {
		panic("boom")
	})

	node := &UserTaskNode{
		CurrentNodeDef: types.RuleNode{Id: "node-1"},
		listeners: []nodeListener{
			{Event: "enter", Function: name},
			{Event: "leave", Function: name},
			{Event: "enter", Function: "nl_ut_test_missing"},
			{Event: "enter", Function: boom},
		},
	}
	msg := types.NewMsg(1, "TEST", types.JSON, types.NewMetadata(), "{}")

	node.fireNodeListeners(nil, msg, "enter")
	mu.Lock()
	defer mu.Unlock()
	if len(called) != 1 {
		t.Fatalf("enter 应触发一次正常函数（未注册跳过、panic 吞掉）, got %d", len(called))
	}
}
