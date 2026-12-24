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
	"context"

	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/components/action"
	"github.com/sirupsen/logrus"
)

// 节点监听器（additionalInfo.listeners）的运行期支持，范围先限 userTask。
//   - enter 在该节点任务创建后触发，先于发起人自动通过等创建侧副作用，
//     保证 enter 先于 leave；
//   - leave 在该节点全部任务完成后触发，先于通过/驳回的路由决定。
//
// 监听器调用 action.Functions 里注册的服务函数（与 serviceTask 同一注册表）。
// 函数名由部署期校验拦截，运行期未注册的仍跳过。监听器失败只记日志，不阻断流转。

// 节点监听器事件取值（DSL additionalInfo.listeners[].event）。
const (
	nodeListenerEventEnter = "enter"
	nodeListenerEventLeave = "leave"
)

// nodeListener 一条节点监听器配置。
type nodeListener struct {
	Event    string
	Function string
}

// parseNodeListeners 解析 additionalInfo.listeners 配置，结构为
// [{"event":"enter"|"leave","function":"<服务函数名>"}]，与部署期校验同一 DSL。
// 非法条目记日志跳过（拦截由部署期校验负责）；返回 nil 表示无监听器。
func parseNodeListeners(v interface{}) []nodeListener {
	items, ok := v.([]interface{})
	if !ok {
		logrus.Warnf("node additionalInfo.listeners must be an array, got %T; ignored", v)
		return nil
	}
	var listeners []nodeListener
	for i, item := range items {
		m, ok := item.(map[string]interface{})
		if !ok {
			logrus.Warnf("node additionalInfo.listeners[%d] must be an object, got %T; ignored", i, item)
			continue
		}
		event, _ := m["event"].(string)
		function, _ := m["function"].(string)
		switch event {
		case nodeListenerEventEnter, nodeListenerEventLeave:
		default:
			logrus.Warnf("node additionalInfo.listeners[%d] has unknown event %q (supported: enter, leave); ignored", i, event)
			continue
		}
		if function == "" {
			logrus.Warnf("node additionalInfo.listeners[%d] has empty function; ignored", i)
			continue
		}
		listeners = append(listeners, nodeListener{Event: event, Function: function})
	}
	return listeners
}

// fireNodeListeners 触发某事件（enter/leave）的全部监听器：同步调用、逐个
// recover，失败只记日志。传入消息副本，防监听器改写 msg 影响后续路由；
// RuleContext 用 listenerRouteContext 包护栏。
func (n *UserTaskNode) fireNodeListeners(ctx types.RuleContext, msg types.RuleMsg, event string) {
	for _, l := range n.listeners {
		if l.Event != event {
			continue
		}
		fn, ok := action.Functions.Get(l.Function)
		if !ok {
			logrus.Warnf("node %s: listener function %q is not registered; skipped", n.GetSelfId(), l.Function)
			continue
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					logrus.WithField("node", n.GetSelfId()).WithField("function", l.Function).
						Errorf("node %s listener %q panicked: %v", event, l.Function, r)
				}
			}()
			fn(&listenerRouteContext{RuleContext: ctx, node: n.GetSelfId(), function: l.Function}, msg.Copy())
		}()
	}
}

// listenerRouteContext 监听器用的 RuleContext：读侧方法经内嵌转发到真实上下文，
// 会驱动或改写主流程的方法一律拦下，只记一条日志。监听函数常按 serviceTask 的
// 写法以 TellSuccess/TellFailure 收尾，护栏保证这些调用到不了主流程。
// 放行的方法清单见测试里的 listenerPassThroughMethods。
type listenerRouteContext struct {
	types.RuleContext
	node     string
	function string
}

// 路由：消息不流向任何节点。

func (c *listenerRouteContext) TellSuccess(msg types.RuleMsg) {
	c.logSuppressed("TellSuccess")
}

func (c *listenerRouteContext) TellFailure(msg types.RuleMsg, err error) {
	c.logSuppressed("TellFailure")
}

func (c *listenerRouteContext) TellNext(msg types.RuleMsg, relationTypes ...string) {
	c.logSuppressed("TellNext")
}

func (c *listenerRouteContext) TellSelf(msg types.RuleMsg, delayMs int64) {
	c.logSuppressed("TellSelf")
}

func (c *listenerRouteContext) TellNextOrElse(msg types.RuleMsg, defaultRelationType string, relationTypes ...string) {
	c.logSuppressed("TellNextOrElse")
}

func (c *listenerRouteContext) TellFlow(ruleChainId string, msg types.RuleMsg, opts ...types.RuleContextOption) {
	c.logSuppressed("TellFlow")
}

func (c *listenerRouteContext) TellNode(ctx context.Context, nodeId string, msg types.RuleMsg, skipTellNext bool, onEnd types.OnEndFunc, onAllNodeCompleted func()) {
	c.logSuppressed("TellNode")
}

func (c *listenerRouteContext) TellChainNode(ctx context.Context, ruleChainId, nodeId string, msg types.RuleMsg, skipTellNext bool, onEnd types.OnEndFunc, onAllNodeCompleted func()) {
	c.logSuppressed("TellChainNode")
}

func (c *listenerRouteContext) TellCollect(msg types.RuleMsg, callback func(msgList []types.WrapperMsg)) bool {
	c.logSuppressed("TellCollect")
	return false
}

// 驱动状态：不结束分支，不改执行节点，不换上下文与回调。

func (c *listenerRouteContext) DoOnEnd(msg types.RuleMsg, err error, relationType string) {
	c.logSuppressed("DoOnEnd")
}

func (c *listenerRouteContext) SetEndFunc(f types.OnEndFunc) types.RuleContext {
	c.logSuppressed("SetEndFunc")
	return c
}

func (c *listenerRouteContext) SetSkipTellNext(skip bool) {
	c.logSuppressed("SetSkipTellNext")
}

func (c *listenerRouteContext) SetExecuteNodes(nodes ...types.NodeRequest) {
	c.logSuppressed("SetExecuteNodes")
}

func (c *listenerRouteContext) SetContext(ctx context.Context) types.RuleContext {
	c.logSuppressed("SetContext")
	return c
}

func (c *listenerRouteContext) SetOnAllNodeCompleted(onAllNodeCompleted func()) {
	c.logSuppressed("SetOnAllNodeCompleted")
}

func (c *listenerRouteContext) SetCallbackFunc(functionName string, f interface{}) {
	c.logSuppressed("SetCallbackFunc")
}

func (c *listenerRouteContext) SetDebugMode(debugMode bool) {
	c.logSuppressed("SetDebugMode")
}

// 缓存：可读不可写。

func (c *listenerRouteContext) GlobalCache() types.Cache {
	return listenerCache{Cache: c.RuleContext.GlobalCache()}
}

func (c *listenerRouteContext) ChainCache() types.Cache {
	return listenerCache{Cache: c.RuleContext.ChainCache()}
}

// listenerCache 监听器看到的缓存：读走真实缓存，写入与删除丢弃，
// 防止监听函数沿用节点实现代码时改写主流程节点的状态。
type listenerCache struct {
	types.Cache
}

func (listenerCache) Set(key string, value interface{}, ttl string) error { return nil }

func (listenerCache) Delete(key string) error { return nil }

func (listenerCache) DeleteByPrefix(prefix string) error { return nil }

// logSuppressed 记录被护栏拦下的调用：监听器里出现这些调用，多半是把 serviceTask
// 的函数直接挂了上来。
func (c *listenerRouteContext) logSuppressed(method string) {
	logrus.WithField("node", c.node).WithField("function", c.function).
		Warnf("node listener called %s; suppressed (listeners must not drive the main flow)", method)
}
