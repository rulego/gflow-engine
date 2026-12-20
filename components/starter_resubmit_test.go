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
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

// starterProbeCalls 探针节点把每次调用建任务的错误传回用例。规则注册表只保留
// 首次注册的节点实例，通道放在包级变量上。
var starterProbeCalls = make(chan error, 4)

// probeWithoutDeps 为 true 时探针不带运行时与任务服务，模拟依赖缺失。
var probeWithoutDeps bool

// probeReason 探针传入的退回原因。事件是异步派发的，上一个用例的事件可能晚到，
// 各用例按自己的原因值认领事件。
var probeReason string

// starterProbeNode 测试探针：在真实链上下文里调用退回发起人的建任务逻辑。
// 链上另挂一个不连线、不执行的发起人节点，供取节点名。
type starterProbeNode struct {
	CurrentNodeDef types.RuleNode
}

func (n *starterProbeNode) Type() string { return "starterProbe" }

func (n *starterProbeNode) New() types.Node { return &starterProbeNode{} }

func (n *starterProbeNode) Init(_ types.Config, _ types.Configuration) error { return nil }

func (n *starterProbeNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	deps := starterResubmitDeps{runtime: testRuntimeSvc, tasks: testTaskSvc, listener: probeListener}
	if probeWithoutDeps {
		deps = starterResubmitDeps{}
	}
	err := createStarterResubmitTask(ctx, msg, deps, "inst-001", "start", dataVarsFromMsg(msg), probeReason)
	starterProbeCalls <- err
	ctx.TellSuccess(msg)
}

func (n *starterProbeNode) Destroy() {}

// probeListener 记录派发的待办事件。
var probeListener service.TaskEventListener
var probeEvents struct {
	mu    sync.Mutex
	items []service.TaskEvent
}

func runStarterProbe(t *testing.T, msg types.RuleMsg) error {
	t.Helper()
	probeReason = t.Name()
	engine, err := rulego.New("starter_probe_chain", []byte(`{
		"ruleChain": {"id": "starter_probe_chain", "name": "probe", "root": true},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [
				{"id": "probe", "type": "starterProbe", "name": "探针"},
				{"id": "start", "type": "startTask", "name": "发起"}
			],
			"connections": []
		}
	}`), rulego.WithConfig(rulego.NewConfig()))
	require.NoError(t, err)
	done := make(chan struct{})
	engine.OnMsg(msg, types.WithOnEnd(func(types.RuleContext, types.RuleMsg, error, string) { close(done) }))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for probe chain")
	}
	select {
	case err := <-starterProbeCalls:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("probe node was not invoked")
		return nil
	}
}

func probeMeta(payload string) types.RuleMsg {
	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, "t-9")
	meta.PutValue(constants.KeyProcessID, "p-9")
	return types.NewMsg(0, "t", types.JSON, meta, payload)
}

// probeEventFor 取本用例的待办事件；事件异步派发，等待其到达。
func probeEventFor(t *testing.T, reason string) service.TaskEvent {
	t.Helper()
	var found *service.TaskEvent
	require.Eventually(t, func() bool {
		probeEvents.mu.Lock()
		defer probeEvents.mu.Unlock()
		found = nil
		for _, evt := range probeEvents.items {
			if evt.Reason == reason {
				found = &evt
			}
		}
		return found != nil
	}, 2*time.Second, 20*time.Millisecond, "应派发本用例的待办事件")
	return *found
}

func lastCreatedTask(t *testing.T) *model.WfTask {
	t.Helper()
	created := testTaskSvc.createdSnapshot()
	require.Len(t, created, 1)
	return created[0]
}

func taskVars(t *testing.T, task *model.WfTask) map[string]interface{} {
	t.Helper()
	vars := map[string]interface{}{}
	require.NoError(t, json.Unmarshal([]byte(*task.Variables), &vars))
	return vars
}

// 消息载荷不是变量对象（合流后的数组等）时快照回退实例变量，表单数据不丢；
// 租户与流程定义优先取消息元数据。
func TestCreateStarterResubmitTask_FallsBackToInstanceVariables(t *testing.T) {
	useFakeExec(t)

	require.NoError(t, runStarterProbe(t, probeMeta(`[{"branch":"a"},{"branch":"b"}]`)))

	task := lastCreatedTask(t)
	vars := taskVars(t, task)
	require.Equal(t, t.Name(), vars[constants.VarsStarterResubmit])
	require.Equal(t, float64(2000), vars["amount"], "消息不带变量对象时取实例变量")
	require.Equal(t, "t-9", task.TenantID, "租户取消息元数据")
	require.Equal(t, "p-9", task.ProcessID, "流程定义取消息元数据")
	require.Equal(t, "发起", task.Name)
	require.Equal(t, StarterResubmitDescription, *task.Description)
	require.Equal(t, []string{"start"}, testRuntimeSvc.activitySnapshot())

	evt := probeEventFor(t, t.Name())
	require.Equal(t, service.TaskEventAssigned, evt.Type)
	require.Equal(t, []string{"starter-1"}, evt.ToUsers)
	require.Equal(t, t.Name(), evt.Reason)
	require.Equal(t, "退回测试流程", evt.ProcessName)
	require.Equal(t, "发起", evt.TaskName)
}

// 消息带变量对象时快照取消息变量（退回时刻的最新值），实例变量不参与。
func TestCreateStarterResubmitTask_UsesMessageVariables(t *testing.T) {
	useFakeExec(t)
	probeEvents.items = nil

	require.NoError(t, runStarterProbe(t, probeMeta(`{"amount":3000,"reason":"补发的差旅"}`)))

	vars := taskVars(t, lastCreatedTask(t))
	require.Equal(t, float64(3000), vars["amount"])
	require.Equal(t, "补发的差旅", vars["reason"])
	require.Equal(t, t.Name(), vars[constants.VarsStarterResubmit])
}

// 依赖缺失或实例没有发起人时明确报错，由调用方按各自的兜底路径处理。
func TestCreateStarterResubmitTask_ReportsFailures(t *testing.T) {
	useFakeExec(t)

	probeWithoutDeps = true
	t.Cleanup(func() { probeWithoutDeps = false })
	err := runStarterProbe(t, probeMeta(`{"amount":1}`))
	require.ErrorContains(t, err, "unavailable")

	probeWithoutDeps = false
	testRuntimeSvc.noStarter = true
	err = runStarterProbe(t, probeMeta(`{"amount":1}`))
	require.ErrorContains(t, err, "no starter")
	require.Empty(t, testTaskSvc.createdSnapshot(), "两种失败都不建任务")
	time.Sleep(100 * time.Millisecond)
	probeEvents.mu.Lock()
	defer probeEvents.mu.Unlock()
	for _, evt := range probeEvents.items {
		require.NotEqual(t, t.Name(), evt.Reason, "两种失败都不派发事件")
	}
}

// 同一实例的另一个驳回已建过待修改任务（CreateTask 在实例行锁内拦下重复）：按已退回
// 处理——不报错走降级、不重复写当前节点、不重复发待办通知。
func TestCreateStarterResubmitTask_SkipsWhenAlreadyReturned(t *testing.T) {
	useFakeExec(t)
	probeEvents.items = nil
	testTaskSvc.createErr = service.ErrStarterResubmitExists

	require.NoError(t, runStarterProbe(t, probeMeta(`{"amount":1}`)))
	require.Empty(t, testTaskSvc.createdSnapshot(), "重复的待修改任务不落库")
	require.Empty(t, testRuntimeSvc.activitySnapshot(), "已退回的实例不重复写当前节点")
	time.Sleep(100 * time.Millisecond)
	probeEvents.mu.Lock()
	defer probeEvents.mu.Unlock()
	for _, evt := range probeEvents.items {
		require.NotEqual(t, t.Name(), evt.Reason, "重复退回不派发待办事件")
	}
}

// 其他落库失败照常报错，由调用方走各自的兜底路径。
func TestCreateStarterResubmitTask_ReportsCreateFailure(t *testing.T) {
	useFakeExec(t)

	testTaskSvc.createErr = errors.New("disk full")
	err := runStarterProbe(t, probeMeta(`{"amount":1}`))
	require.ErrorContains(t, err, "failed to create starter resubmit task")
	require.ErrorIs(t, err, testTaskSvc.createErr)
}

func init() {
	probeListener = func(_ context.Context, evt service.TaskEvent) {
		probeEvents.mu.Lock()
		defer probeEvents.mu.Unlock()
		probeEvents.items = append(probeEvents.items, evt)
	}
	if err := rulego.Registry.Register(&starterProbeNode{}); err != nil {
		panic(err)
	}
	// 加载链时会实例化链上全部节点，不连线的发起人节点也要有注册
	if err := rulego.Registry.Register(&StartTaskNode{}); err != nil && !strings.Contains(err.Error(), "already exists") {
		panic(err)
	}
}
