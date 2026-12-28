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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"
)

// 测试桩

// fakeAgentExecutor 实现 service.RuleChainExecutor，按用例配置 ExecuteAndCollect 的返回。
type fakeAgentExecutor struct {
	executeCalls atomic.Int32
	collectCalls atomic.Int32
	collectFn    func(chainId string, msg types.RuleMsg, timeout time.Duration) (types.RuleMsg, error)
}

func (f *fakeAgentExecutor) Execute(chainId string, msg types.RuleMsg) error {
	f.executeCalls.Add(1)
	return nil
}

func (f *fakeAgentExecutor) ExecuteAsync(chainId string, msg types.RuleMsg) {
	_ = f.Execute(chainId, msg)
}

func (f *fakeAgentExecutor) ExecuteAndCollect(chainId string, msg types.RuleMsg, timeout time.Duration) (types.RuleMsg, error) {
	f.collectCalls.Add(1)
	if f.collectFn != nil {
		return f.collectFn(chainId, msg, timeout)
	}
	return types.RuleMsg{}, fmt.Errorf("agent not found: %s", chainId)
}

var _ service.RuleChainExecutor = (*fakeAgentExecutor)(nil)

// fakeVarRuntime 实现 RuntimeServiceInternal 的变量读写与终止（其余方法嵌入
// nil 接口，被测路径不应触碰）：供 aiAgent 结果复用（实例变量缓存）测试使用。
type fakeVarRuntime struct {
	service.RuntimeServiceInternal
	mu         sync.Mutex
	vars       map[string]interface{}
	terminated []string
	execNext   []string // ExecuteNext 的跳转目标，按调用顺序
	voided     []string // VoidSubProcessChildren 的「实例|节点|原因」，按调用顺序
	activity   []string // UpdateInstanceCurrentActivity 写入的节点，按调用顺序
	noStarter  bool     // 实例没有发起人：退回发起人无处可退
}

// GetProcessInstance 返回带发起人的实例：退回发起人时据此确定「待修改」任务的办理人。
func (f *fakeVarRuntime) GetProcessInstance(_ context.Context, _ service.Actor, instanceID string) (*model.WfInstance, error) {
	starter := "starter-1"
	if f.noStarter {
		starter = ""
	}
	return &model.WfInstance{
		ID:          instanceID,
		Name:        "退回测试流程",
		TenantID:    "t-1",
		StartUserID: starter,
		Status:      string(enums.InstanceStatusActive),
		Variables:   func() *string { v := `{"amount":2000}`; return &v }(),
	}, nil
}

// UpdateInstanceCurrentActivity 只记录当前节点。
func (f *fakeVarRuntime) UpdateInstanceCurrentActivity(_ context.Context, _, activityKey string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.activity = append(f.activity, activityKey)
	return nil
}

func (f *fakeVarRuntime) activitySnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.activity...)
}

func (f *fakeVarRuntime) VoidSubProcessChildren(_ context.Context, parentInstanceID, parentNodeID, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.voided = append(f.voided, parentInstanceID+"|"+parentNodeID+"|"+reason)
	return nil
}

func (f *fakeVarRuntime) GetProcessInstanceVariable(_ context.Context, _ service.Actor, _, name string) (interface{}, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.vars == nil {
		return nil, nil
	}
	return f.vars[name], nil
}

func (f *fakeVarRuntime) SetProcessInstanceVariable(_ context.Context, _ service.Actor, _, name string, value interface{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.vars == nil {
		f.vars = make(map[string]interface{})
	}
	f.vars[name] = value
	return nil
}

func (f *fakeVarRuntime) TerminateProcessInstance(_ context.Context, _ service.Actor, instanceID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminated = append(f.terminated, instanceID)
	return nil
}

func (f *fakeVarRuntime) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.vars = nil
	f.terminated = nil
	f.execNext = nil
	f.voided = nil
	f.activity = nil
	f.noStarter = false
}

func (f *fakeVarRuntime) voidedSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.voided...)
}

// ExecuteNext 只记录跳转目标：退回发起人的用例靠再次驱动链来模拟重走，不真的重驱。
func (f *fakeVarRuntime) ExecuteNext(_ context.Context, _, startNodeId string, _ map[string]interface{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execNext = append(f.execNext, startNodeId)
	return nil
}

// resetRound 清空本轮的终止、跳转、子实例作废与当前节点记录，保留变量（退回次数、输出缓存）。
func (f *fakeVarRuntime) resetRound() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminated = nil
	f.execNext = nil
	f.voided = nil
	f.activity = nil
	f.noStarter = false
}

func (f *fakeVarRuntime) execNextSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.execNext...)
}

// resetTerminated 只清终止记录保留变量（复用裁决测试两轮间用）。
func (f *fakeVarRuntime) resetTerminated() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminated = nil
}

func (f *fakeVarRuntime) varValue(name string) (interface{}, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.vars[name]
	return v, ok
}

func (f *fakeVarRuntime) terminatedSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.terminated))
	copy(out, f.terminated)
	return out
}

var (
	// testRuntimeSvc 注册进 aiAgent 原型的变量运行时替身（全局 registry 只注册一次）
	testRuntimeSvc = &fakeVarRuntime{}
)

var (
	testTaskSvc    = &fakeTaskService{}
	aiRegisterOnce sync.Once
	aiTestTimeout  = 5 * time.Second
)

// registerAIAgentForTest 注册带 fakeTaskService/fakeVarRuntime 的 AIAgentNode 原型（全局 registry 只注册一次）。
// Executor 由 New() 从 globalAutomationExecutor 读取，用例在实例化前 SetAutomationExecutor 切换。
func registerAIAgentForTest(t *testing.T) {
	t.Helper()
	aiRegisterOnce.Do(func() {
		if err := rulego.Registry.Register(&AIAgentNode{TaskService: testTaskSvc, RuntimeService: testRuntimeSvc}); err != nil {
			if !strings.Contains(err.Error(), "already exists") {
				require.NoError(t, err)
			}
		}
	})
}

// fakeTaskService 实现 CreateTask + GetTaskList：
// 前者捕获 handleFailure/handleUnresolved 创建的兜底任务，后者供人工重入守卫查询。
type fakeTaskService struct {
	service.TaskServiceInternal // nil；其余方法不会被被测路径调用
	mu                          sync.Mutex
	created                     []*model.WfTask
	tasks                       []*model.WfTask // 守卫查询返回的存量任务
	superseded                  []string        // SupersedeNodeTasks 清理的节点，按调用顺序
	createErr                   error           // CreateTask 注入的失败（如锁内拦下重复的待修改任务）
}

// SupersedeNodeTasks 只记录被清理的节点，供退回发起人的清理范围断言。
func (f *fakeTaskService) SupersedeNodeTasks(_ context.Context, _, taskDefKey, _ string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.superseded = append(f.superseded, taskDefKey)
	return 0, nil
}

func (f *fakeTaskService) supersededSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.superseded...)
}

func (f *fakeTaskService) CreateTask(_ context.Context, _ service.Actor, task *model.WfTask) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return "", f.createErr
	}
	f.created = append(f.created, task)
	return task.ID, nil
}

func (f *fakeTaskService) GetTaskList(_ context.Context, _ service.Actor, _ *dto.TaskQuery) ([]*model.WfTask, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*model.WfTask
	out = append(out, f.tasks...)
	return out, int64(len(out)), nil
}

func (f *fakeTaskService) createdSnapshot() []*model.WfTask {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*model.WfTask(nil), f.created...)
}

func (f *fakeTaskService) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = nil
	f.tasks = nil
	f.superseded = nil
	f.createErr = nil
}

// useFakeExec 设置全局执行器并注册节点，返回 fake 供用例配置。
// 同时清空 fake 任务服务与变量运行时的存量数据，避免人工守卫/结果复用被上一用例残留劫持。
func useFakeExec(t *testing.T) *fakeAgentExecutor {
	t.Helper()
	testTaskSvc.reset()
	testRuntimeSvc.reset()
	exec := &fakeAgentExecutor{}
	SetAutomationExecutor(exec)
	registerAIAgentForTest(t)
	return exec
}

// runChain 驱动引擎并等待 OnEnd，返回 (endMsg, relationType, err)。
func runChain(t *testing.T, engine types.RuleEngine, msg types.RuleMsg) (types.RuleMsg, string, error) {
	t.Helper()
	done := make(chan struct{})
	var endMsg types.RuleMsg
	var rel string
	var runErr error
	engine.OnMsg(msg, types.WithOnEnd(func(_ types.RuleContext, m types.RuleMsg, e error, r string) {
		endMsg, rel, runErr = m, r, e
		close(done)
	}))
	select {
	case <-done:
	case <-time.After(aiTestTimeout):
		t.Fatal("timeout waiting for chain completion")
	}
	return endMsg, rel, runErr
}

// buildAIEngine 构造一条仅含 aiAgent 节点的主流程引擎。
func buildAIEngine(t *testing.T, chainID, configJSON string) types.RuleEngine {
	t.Helper()
	def := `{
		"ruleChain": {"id": "` + chainID + `", "name": "main", "root": true},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [{"id": "ai_node", "type": "aiAgent", "name": "AI", "configuration": ` + configJSON + `}],
			"connections": []
		}
	}`
	engine, err := rulego.New(chainID, []byte(def), rulego.WithConfig(rulego.NewConfig()))
	require.NoError(t, err)
	return engine
}

// newAIInstanceMsg 构造带 instance_id 的主流程消息（人工重入守卫依赖实例上下文）。
func newAIInstanceMsg() types.RuleMsg {
	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-001")
	return types.NewMsg(0, "t", types.JSON, meta, `{}`)
}

// newAgentOutput 构造智能体输出消息。
func newAgentOutput(data string) types.RuleMsg {
	return types.NewMsg(0, "agent", types.JSON, types.NewMetadata(), data)
}

// 基础单元测试

func TestAIAgentNode_Type(t *testing.T) {
	node := &AIAgentNode{}
	require.Equal(t, AIAgentNodeType, node.Type())
	require.Equal(t, "aiAgent", AIAgentNodeType)
}

func TestAIAgentNode_New(t *testing.T) {
	node := &AIAgentNode{}
	newNode := node.New()
	require.NotNil(t, newNode)
	require.IsType(t, &AIAgentNode{}, newNode)
}

func TestAIAgentNode_Init_MissingAgentID(t *testing.T) {
	node := &AIAgentNode{}
	err := node.Init(types.Config{}, types.Configuration{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "agentId is required")
}

func TestAIAgentNode_Init_Defaults(t *testing.T) {
	node := &AIAgentNode{}
	err := node.Init(types.Config{}, types.Configuration{"agentId": "test_agent"})
	require.NoError(t, err)
	require.Equal(t, 120, node.Config.TimeoutSec)
	require.Nil(t, node.Config.Decision)
	// 缺省=隔离（与 httpCall 节点同默认）
	require.False(t, node.flattenOutput())
}

// 未知 decision 取值只告警不报错（运行时按默认处理）。
func TestAIAgentNode_Init_UnknownDecisionValues(t *testing.T) {
	node := &AIAgentNode{}
	err := node.Init(types.Config{}, types.Configuration{
		"agentId": "test_agent",
		"decision": map[string]interface{}{
			"rejectStrategy": "bogus",
			"unresolved":     "bogus",
		},
	})
	require.NoError(t, err)
}

// ExtractDecision 裁决标记解析
func TestExtractDecision(t *testing.T) {
	cases := []struct {
		name string
		out  string
		want AIDecision
	}{
		{"bare pass", "AI_DECISION: PASS", AIDecisionPass},
		{"bare reject", "AI_DECISION: REJECT", AIDecisionReject},
		{"case insensitive", "ai_decision: pass", AIDecisionPass},
		{"trailing punctuation", "AI_DECISION: PASS。", AIDecisionPass},
		{"json body then marker", `{"approved":true,"reason":"ok"}` + "\nAI_DECISION: PASS", AIDecisionPass},
		{"fenced json then marker", "```json\n{\"approved\":false}\n```\nAI_DECISION: REJECT", AIDecisionReject},
		{"prose then marker", "分析：金额超限，缺少违约条款。\nAI_DECISION: REJECT", AIDecisionReject},
		{"loose line trailing text", "AI_DECISION: REJECT，理由：金额超限", AIDecisionReject},
		{"chinese prefix", "裁决：通过", AIDecisionPass},
		{"chinese value with prefix", "AI_DECISION: 拒绝", AIDecisionReject},
		{"approve synonym", "AI_DECISION: APPROVED", AIDecisionPass},
		{"last marker wins", "AI_DECISION: PASS\n补充说明\nAI_DECISION: REJECT", AIDecisionReject},
		{"no marker plain text", "好的，这份合同没有问题。", AIDecisionUnresolved},
		{"no marker json only", `{"approved":true}`, AIDecisionUnresolved},
		// 协议复述防护：复述行含两极词，不得当作裁决
		{"protocol echo inline", "格式严格为 AI_DECISION: PASS 或 AI_DECISION: REJECT（PASS=同意放行，REJECT=拒绝）。", AIDecisionUnresolved},
		{"protocol echo at line start", "AI_DECISION: PASS 或 AI_DECISION: REJECT", AIDecisionUnresolved},
		{"echo then real marker", "AI_DECISION: PASS 或 AI_DECISION: REJECT\nAI_DECISION: REJECT", AIDecisionReject},
		{"bare chinese line not counted", "通过", AIDecisionUnresolved},
		{"empty", "", AIDecisionUnresolved},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, ExtractDecision(c.out))
		})
	}
}

// 集成测试（fake executor，不调真实 AI）

// 同步 + 裁决 PASS：标记放行，metadata 写 aiDecision=PASS，输出隔离进 _ai，映射字段提升。
func TestAIAgentNode_SyncDecisionPass(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("```json\n{\"approved\":true,\"reason\":\"合规\"}\n```\nAI_DECISION: PASS"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate", "unresolved": "human"},
		"outputMappings": [{"from": "approved", "to": "aiApproved"}, {"from": "reason", "to": "aiReason"}]
	}`
	engine := buildAIEngine(t, "decision_pass_flow", cfg)

	endMsg, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{"contractName":"c1"}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, "PASS", endMsg.GetMetadata().GetValue(MetaKeyAIDecision))
	require.Contains(t, endMsg.GetData(), "_ai", "full output must be namespaced under _ai")
	require.Contains(t, endMsg.GetData(), "aiApproved", "mapped field must be lifted")
	require.Contains(t, endMsg.GetData(), "contractName", "form fields must survive")
}

// 同步 + 裁决 REJECT → handleReject → 终止实例（DoOnEnd 收尾，不走 Success/Failure）。
func TestAIAgentNode_SyncDecisionReject(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("AI_DECISION: REJECT"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate"}
	}`
	engine := buildAIEngine(t, "decision_reject_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-reject")
	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{}`))
	require.NoError(t, err)
	require.Equal(t, "", rel, "reject terminate ends via DoOnEnd, not Success/Failure")
	require.Equal(t, []string{"inst-reject"}, testRuntimeSvc.terminatedSnapshot())
}

// 未裁决 + 默认策略 human + 有兜底人 → 创建 userTask 待办并以 DoOnEnd 收尾（不挂链）。
func TestAIAgentNode_UnresolvedHuman(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("这份合同看起来没什么问题。"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate", "unresolved": "human"},
		"failureHandler": ["u1", "u2"]
	}`
	engine := buildAIEngine(t, "unresolved_human_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, "tenantA")
	meta.PutValue(constants.KeyProcessID, "proc-001")
	_, rel, _ := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{}`))
	require.Equal(t, "", rel, "unresolved→human ends via DoOnEnd, not Success/Failure")

	testTaskSvc.mu.Lock()
	tasks := append([]*model.WfTask(nil), testTaskSvc.created...)
	testTaskSvc.mu.Unlock()
	require.Len(t, tasks, 2, "one todo per failure handler")
	for _, tk := range tasks {
		require.Equal(t, UserTaskNodeType, tk.TaskType)
		require.Equal(t, "ai_node", tk.TaskDefKey)
		require.Equal(t, "active", tk.Status)
		require.Equal(t, "tenantA", tk.TenantID)
		require.Contains(t, tk.Name, "AI智能体未判定")
		require.NotEmpty(t, tk.Assignee)
	}
}

// 未裁决 + 策略 pass → 放行并标记 UNRESOLVED。
func TestAIAgentNode_UnresolvedPass(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("我认为可以。"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate", "unresolved": "pass"}
	}`
	engine := buildAIEngine(t, "unresolved_pass_flow", cfg)

	endMsg, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, "UNRESOLVED", endMsg.GetMetadata().GetValue(MetaKeyAIDecision))
}

// 未裁决 + 策略 reject → 走拒绝策略终止实例（DoOnEnd 收尾）。
func TestAIAgentNode_UnresolvedReject(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("看不懂要求"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate", "unresolved": "reject"}
	}`
	engine := buildAIEngine(t, "unresolved_reject_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-unres-reject")
	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{}`))
	require.NoError(t, err)
	require.Equal(t, "", rel, "unresolved→reject ends via DoOnEnd, not Success/Failure")
	require.Equal(t, []string{"inst-unres-reject"}, testRuntimeSvc.terminatedSnapshot())
}

// 未裁决 + 默认 human 但未配兜底人 → 放行并标记（不静默挂链）。
func TestAIAgentNode_UnresolvedHumanNoHandler(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("随便说点什么"), nil
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"decision": {"rejectStrategy": "terminate"}
	}`
	engine := buildAIEngine(t, "unresolved_no_handler_flow", cfg)

	endMsg, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, "UNRESOLVED", endMsg.GetMetadata().GetValue(MetaKeyAIDecision))
}

// executor 返回 not-found 错误，无 failureHandler → TellFailure。
func TestAIAgentNode_NotFound(t *testing.T) {
	useFakeExec(t) // collectFn=nil → 返回 "agent not found"
	cfg := `{"agentId": "missing_agent", "async": false, "timeoutSec": 5}`
	engine := buildAIEngine(t, "not_found_flow", cfg)

	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
	require.Equal(t, types.Failure, rel)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")
}

// 同步模式 executor 返回超时错误 → handleFailure → 无 failureHandler 时 TellFailure。
func TestAIAgentNode_SyncTimeout(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return types.RuleMsg{}, fmt.Errorf("agent chain timed out after 1s")
	}
	cfg := `{"agentId": "slow_agent", "async": false, "timeoutSec": 1}`
	engine := buildAIEngine(t, "sync_timeout_flow", cfg)

	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
	require.Equal(t, types.Failure, rel)
	require.Error(t, err)
}

// 异步模式：fire-and-forget，executor.Execute 被调用一次，主流程立即 Success。
func TestAIAgentNode_AsyncFireAndForget(t *testing.T) {
	exec := useFakeExec(t)
	cfg := `{"agentId": "fake_agent", "async": true, "timeoutSec": 5}`
	engine := buildAIEngine(t, "async_flow", cfg)

	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, int32(1), exec.executeCalls.Load(), "async Execute should be called exactly once")
}

// 失败兜底：failureHandler 非空时创建的 WfTask 必须带租户、createdAt、正确 processID、Status=active。
func TestAIAgentNode_FailureHandler_HasTenant(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return types.RuleMsg{}, fmt.Errorf("agent api error")
	}
	cfg := `{
		"agentId": "fake_agent", "async": false, "timeoutSec": 5,
		"failureHandler": ["u1", "u2"]
	}`
	engine := buildAIEngine(t, "failure_handler_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, "tenantA")
	meta.PutValue(constants.KeyProcessID, "proc-001")
	msg := types.NewMsg(0, "t", types.JSON, meta, `{}`)
	_, rel, _ := runChain(t, engine, msg)
	require.Equal(t, "", rel, "handleFailure ends via DoOnEnd, not Success/Failure relation")

	testTaskSvc.mu.Lock()
	tasks := testTaskSvc.created
	testTaskSvc.mu.Unlock()
	require.Len(t, tasks, 2, "should create one task per failure handler")
	for _, tk := range tasks {
		require.Equal(t, "tenantA", tk.TenantID, "task must carry tenant")
		require.Equal(t, "proc-001", tk.ProcessID, "task must use process_id, not process_key")
		require.Equal(t, "active", tk.Status)
		require.Equal(t, UserTaskNodeType, tk.TaskType)
		require.False(t, tk.CreatedAt.IsZero(), "task must have CreatedAt")
		require.NotEmpty(t, tk.Assignee)
		require.Contains(t, tk.Name, "AI智能体调用失败")
	}
}

// 人工兜底重入守卫

type fallbackTestCtx struct{ types.RuleContext }

func (fallbackTestCtx) GetContext() context.Context { return context.Background() }

// 兜底任务去重与 assigned 事件：已有未决兜底任务的处理人不再重复建行，新任务派发 assigned。
func TestAIAgentNode_FallbackTaskDedupeAndAssignedEvent(t *testing.T) {
	useFakeExec(t)
	existing := mkFallbackTask(string(enums.TaskStatusActive), "")
	testTaskSvc.tasks = []*model.WfTask{existing}

	events := make(chan service.TaskEvent, 4)
	n := &AIAgentNode{
		TaskService: testTaskSvc,
		TaskEventListener: func(_ context.Context, evt service.TaskEvent) {
			events <- evt
		},
		CurrentNodeDef: types.RuleNode{Id: "ai_node", Name: "AI 初审"},
		Config: AIAgentNodeConfiguration{
			FailureHandler: []string{"u1", "u2"},
		},
	}
	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, "tenantA")
	meta.PutValue(constants.KeyProcessID, "proc-1")
	meta.PutValue(constants.KeyInstanceID, "inst-1")
	msg := types.NewMsg(0, "t", types.JSON, meta, `{}`)

	n.createHumanFallbackTasks(fallbackTestCtx{}, msg, "AI智能体调用失败", "desc")

	tasks := testTaskSvc.createdSnapshot()
	require.Len(t, tasks, 1, "u1 已有未决兜底任务，只应为 u2 建行")
	require.NotNil(t, tasks[0].Assignee)
	require.Equal(t, "u2", *tasks[0].Assignee)
	var evt service.TaskEvent
	select {
	case evt = <-events:
	case <-time.After(time.Second):
		t.Fatal("新建兜底任务应派发 assigned 事件")
	}
	require.Equal(t, service.TaskEventAssigned, evt.Type)
	require.Equal(t, []string{"u2"}, evt.ToUsers)
	require.Equal(t, "inst-1", evt.InstanceID)
	select {
	case extra := <-events:
		t.Fatalf("unexpected extra event: %+v", extra)
	default:
	}
}

func mkFallbackTask(status, endReason string) *model.WfTask {
	er := endReason
	return &model.WfTask{
		TaskType:   UserTaskNodeType,
		TaskDefKey: "ai_node",
		Status:     status,
		EndReason:  &er,
		Assignee:   aiStrPtr("u1"),
	}
}

func aiStrPtr(s string) *string { return &s }

// 守卫：已有 active 人工待办 → 不调 AI，DoOnEnd 等待。
func TestAIAgentNode_GuardActiveTaskWaits(t *testing.T) {
	exec := useFakeExec(t)
	testTaskSvc.mu.Lock()
	testTaskSvc.tasks = []*model.WfTask{mkFallbackTask(string(enums.TaskStatusActive), "")}
	testTaskSvc.mu.Unlock()

	engine := buildAIEngine(t, "guard_active_flow", `{"agentId": "fake_agent", "timeoutSec": 5}`)
	_, rel, _ := runChain(t, engine, newAIInstanceMsg())
	require.Equal(t, "", rel, "guard waits via DoOnEnd")
	require.Equal(t, int32(0), exec.collectCalls.Load(), "AI must not be called when fallback task active")
}

// 守卫：人工已同意 → 直接放行走下一节点，不再调 AI。
func TestAIAgentNode_GuardApprovedSkipsAI(t *testing.T) {
	exec := useFakeExec(t)
	approved := string(enums.ApprovalResultApproved)
	testTaskSvc.mu.Lock()
	testTaskSvc.tasks = []*model.WfTask{
		mkFallbackTask(string(enums.TaskStatusCompleted), approved),
	}
	testTaskSvc.mu.Unlock()

	engine := buildAIEngine(t, "guard_approved_flow", `{"agentId": "fake_agent", "timeoutSec": 5}`)
	endMsg, rel, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, "HUMAN_PASS", endMsg.GetMetadata().GetValue(MetaKeyAIDecision))
	require.Equal(t, int32(0), exec.collectCalls.Load(), "AI must not be re-called after human approval")
}

// 守卫：人工已拒绝 → 走拒绝策略终止实例（DoOnEnd 收尾，不再调用 AI）。
func TestAIAgentNode_GuardRejected(t *testing.T) {
	exec := useFakeExec(t)
	rejected := string(enums.ApprovalResultRejected)
	testTaskSvc.mu.Lock()
	testTaskSvc.tasks = []*model.WfTask{
		mkFallbackTask(string(enums.TaskStatusCompleted), rejected),
	}
	testTaskSvc.mu.Unlock()

	engine := buildAIEngine(t, "guard_rejected_flow", `{"agentId": "fake_agent", "timeoutSec": 5, "decision": {"rejectStrategy": "terminate"}}`)
	_, rel, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, "", rel, "guard reject ends via DoOnEnd, not Failure")
	require.Equal(t, int32(0), exec.collectCalls.Load(), "AI must not be re-called after human rejection")
	require.Equal(t, []string{"inst-001"}, testRuntimeSvc.terminatedSnapshot())
}

// 守卫：TaskCreator 切面产生的 aiAgent 型自动任务不参与判定，正常调用 AI。
func TestAIAgentNode_GuardIgnoresAutoTasks(t *testing.T) {
	exec := useFakeExec(t)
	testTaskSvc.mu.Lock()
	testTaskSvc.tasks = []*model.WfTask{{
		TaskType:   AIAgentNodeType,
		TaskDefKey: "ai_node",
		Status:     string(enums.TaskStatusCompleted),
	}}
	testTaskSvc.mu.Unlock()
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("AI_DECISION: PASS"), nil
	}

	engine := buildAIEngine(t, "guard_auto_flow", `{"agentId": "fake_agent", "timeoutSec": 5, "decision": {}}`)
	endMsg, rel, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, "PASS", endMsg.GetMetadata().GetValue(MetaKeyAIDecision))
	require.Equal(t, int32(1), exec.collectCalls.Load())
}

// 裁决协议注入：decision 启用时 user 消息末尾带协议；未启用时不带。
func TestAIAgentNode_ProtocolInjection(t *testing.T) {
	captured := make(chan string, 1)
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		captured <- m.GetData()
		return newAgentOutput("AI_DECISION: PASS"), nil
	}

	t.Run("decision enabled injects protocol", func(t *testing.T) {
		engine := buildAIEngine(t, "proto_on_flow", `{"agentId": "a", "decision": {}}`)
		runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
		select {
		case data := <-captured:
			require.Contains(t, data, "AI_DECISION")
		default:
			t.Fatal("agent message not captured")
		}
	})

	t.Run("decision disabled no protocol", func(t *testing.T) {
		engine := buildAIEngine(t, "proto_off_flow", `{"agentId": "a"}`)
		runChain(t, engine, types.NewMsg(0, "t", types.JSON, types.NewMetadata(), `{}`))
		select {
		case data := <-captured:
			require.NotContains(t, data, "AI_DECISION")
		default:
			t.Fatal("agent message not captured")
		}
	})
}

// 上下文来源组装：5 个来源逐个开启验证（其余章节不得出现），全关时为占位消息。
func TestAIAgentNode_AssembleContextSources(t *testing.T) {
	srcMsg := func() types.RuleMsg {
		meta := types.NewMetadata()
		meta.PutValue(constants.KeyOwner, "owner-user")
		meta.PutValue(constants.KeyProcessKey, "pk-ctx")
		meta.PutValue(constants.KeyInstanceID, "inst-ctx")
		meta.PutValue(constants.KeyBusinessKey, "BK-1")
		meta.PutValue(constants.KeyTenantID, "t1")
		return types.NewMsg(0, "t", types.JSON, meta,
			`{"contractName":"采购合同X","amount":5000,"attachments":[{"name":"invoice.pdf","url":"http://x/f.pdf"}]}`)
	}

	cases := []struct {
		name    string
		sources string // contextSources JSON 片段
		want    []string
		notWant []string
	}{
		{"default", ``,
			[]string{"## 表单数据", "采购合同X", "5000", "## 流程信息", "pk-ctx", "## 前序审批意见", "初审", "## 发起人", "owner-user"},
			[]string{"## 附件"}},
		{"attachments", `"attachments":true`,
			[]string{"## 附件", "invoice.pdf", "## 表单数据", "采购合同X"}, nil},
		{"formData off", `"formData":false`,
			[]string{"## 流程信息", "pk-ctx"},
			[]string{"## 表单数据", "采购合同X"}},
		{"all off", `"formData":false,"attachments":false,"processInfo":false,"prevComments":false,"initiator":false`,
			nil, []string{"## 表单数据", "## 附件", "## 流程信息", "## 前序审批意见", "## 发起人", "AI_DECISION"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			exec := useFakeExec(t)
			// prevComments 数据源：一条已完成 userTask 的意见快照
			//（useFakeExec 会清空存量任务，须逐用例预置）
			cmt := "预算充足，同意"
			testTaskSvc.mu.Lock()
			testTaskSvc.tasks = []*model.WfTask{{
				TaskType:   UserTaskNodeType,
				TaskDefKey: "pre_node",
				Name:       "初审",
				Status:     string(enums.TaskStatusCompleted),
				Comment:    &cmt,
			}}
			testTaskSvc.mu.Unlock()
			captured := ""
			exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
				captured = m.GetData()
				return newAgentOutput("AI_DECISION: PASS"), nil
			}
			cfg := fmt.Sprintf(`{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{%s}}}`, c.sources)
			engine := buildAIEngine(t, "ctx_src_"+c.name, cfg)
			runChain(t, engine, srcMsg())
			require.NotEmpty(t, captured, "agent message not captured")
			for _, w := range c.want {
				require.Contains(t, captured, w)
			}
			for _, nw := range c.notWant {
				require.NotContains(t, captured, nw)
			}
			if c.name == "all off" {
				require.Contains(t, captured, "请处理", "全关时应注入占位消息")
			}
		})
	}
}

// fakeAttachmentResolver 测试桩：png 视为图片（来源 D:/data/<name>），txt/pdf 视为文档
type fakeAttachmentResolver struct {
	gotTenantID string
	gotRefs     []service.AttachmentRef
}

func (f *fakeAttachmentResolver) ResolveImages(tenantID string, refs []service.AttachmentRef) []service.ResolvedAttachment {
	f.gotTenantID = tenantID
	f.gotRefs = refs
	var out []service.ResolvedAttachment
	for _, r := range refs {
		if strings.HasSuffix(strings.ToLower(r.Name), ".png") {
			out = append(out, service.ResolvedAttachment{Name: r.Name, Source: "D:/data/" + r.Name})
		}
	}
	return out
}

func (f *fakeAttachmentResolver) ResolveDocs(tenantID string, refs []service.AttachmentRef) []service.ResolvedAttachment {
	var out []service.ResolvedAttachment
	for _, r := range refs {
		switch {
		case strings.HasSuffix(strings.ToLower(r.Name), ".txt"):
			out = append(out, service.ResolvedAttachment{Name: r.Name, Text: "说明文档内容"})
		case strings.HasSuffix(strings.ToLower(r.Name), ".pdf"):
			out = append(out, service.ResolvedAttachment{Name: r.Name, Text: "PDF抽取文本"})
		}
	}
	return out
}

// 附件多模态组装：图片解析出时 content 升级为 parts 数组（文本在前图在后），
// 文档以章节进正文；子开关显式关闭/解析器未注入时回退纯文本。
func TestAIAgentNode_AssembleMultimodalAttachments(t *testing.T) {
	srcMsg := func() types.RuleMsg {
		meta := types.NewMetadata()
		meta.PutValue(constants.KeyTenantID, "t1")
		return types.NewMsg(0, "t", types.JSON, meta,
			`{"attachments":[{"name":"invoice.png","url":"/uploads/t1/approval/20260902/f.png","path":"t1/approval/20260902/f.png"},{"name":"readme.txt","url":"/uploads/t1/approval/20260902/r.txt"}]}`)
	}

	parseMessages := func(t *testing.T, captured string) []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} {
		var payload struct {
			Messages []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal([]byte(captured), &payload))
		require.Len(t, payload.Messages, 1)
		require.Equal(t, "user", payload.Messages[0].Role)
		return payload.Messages
	}

	t.Run("images and docs resolved to multimodal parts", func(t *testing.T) {
		resolver := &fakeAttachmentResolver{}
		SetAttachmentResolver(resolver)
		defer SetAttachmentResolver(nil)

		exec := useFakeExec(t)
		captured := ""
		exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
			captured = m.GetData()
			return newAgentOutput("AI_DECISION: PASS"), nil
		}
		engine := buildAIEngine(t, "mm_parts", `{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{"attachments":true}}}`)
		runChain(t, engine, srcMsg())

		msgs := parseMessages(t, captured)
		content := msgs[0].Content
		require.True(t, strings.HasPrefix(strings.TrimSpace(string(content)), "["), "content 应为 parts 数组: %s", content)

		var parts []map[string]interface{}
		require.NoError(t, json.Unmarshal(content, &parts))
		require.Len(t, parts, 2, "文本 + 1 图 = 2 part（文档并入正文而非独立 part）")
		// 文本 part 在前：含清单标注与文档章节
		require.Equal(t, "text", parts[0]["type"])
		text := parts[0]["text"].(string)
		require.Contains(t, text, "## 附件")
		require.Contains(t, text, "invoice.png（已附图）")
		require.Contains(t, text, "readme.txt（已附文本摘要）")
		require.Contains(t, text, "## 文档：readme.txt")
		require.Contains(t, text, "说明文档内容")
		// 图片 part 在文本之后，来源为解析器给的本地路径
		imgParts := parts[1:]
		require.Len(t, imgParts, 1)
		require.Equal(t, "image_url", imgParts[0]["type"])
		imageURL := imgParts[0]["image_url"].(map[string]interface{})
		require.Equal(t, "D:/data/invoice.png", imageURL["url"])
		// 解析器收到租户与引用
		require.Equal(t, "t1", resolver.gotTenantID)
		require.Len(t, resolver.gotRefs, 2)
	})

	t.Run("attachmentsImages=false keeps text-only", func(t *testing.T) {
		SetAttachmentResolver(&fakeAttachmentResolver{})
		defer SetAttachmentResolver(nil)

		exec := useFakeExec(t)
		captured := ""
		exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
			captured = m.GetData()
			return newAgentOutput("AI_DECISION: PASS"), nil
		}
		engine := buildAIEngine(t, "mm_img_off", `{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{"attachments":true,"attachmentsImages":false}}}`)
		runChain(t, engine, srcMsg())

		msgs := parseMessages(t, captured)
		content := strings.TrimSpace(string(msgs[0].Content))
		require.True(t, strings.HasPrefix(content, "\""), "content 应为纯字符串: %s", content)
		require.Contains(t, content, "invoice.png")
		require.NotContains(t, content, "image_url")
		// 图片关闭不影响文档摘要
		require.Contains(t, content, "## 文档：readme.txt")
		require.NotContains(t, content, "已附图")
	})

	t.Run("attachmentsDocs=false drops doc sections", func(t *testing.T) {
		SetAttachmentResolver(&fakeAttachmentResolver{})
		defer SetAttachmentResolver(nil)

		exec := useFakeExec(t)
		captured := ""
		exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
			captured = m.GetData()
			return newAgentOutput("AI_DECISION: PASS"), nil
		}
		engine := buildAIEngine(t, "mm_doc_off", `{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{"attachments":true,"attachmentsDocs":false}}}`)
		runChain(t, engine, srcMsg())

		var payload struct {
			Messages []struct {
				Content json.RawMessage `json:"content"`
			} `json:"messages"`
		}
		require.NoError(t, json.Unmarshal([]byte(captured), &payload))
		all := string(payload.Messages[0].Content)
		require.NotContains(t, all, "## 文档：readme.txt")
		require.Contains(t, all, "image_url", "图片不受文档开关影响")
	})

	t.Run("resolver nil falls back to text list", func(t *testing.T) {
		SetAttachmentResolver(nil)
		exec := useFakeExec(t)
		captured := ""
		exec.collectFn = func(_ string, m types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
			captured = m.GetData()
			return newAgentOutput("AI_DECISION: PASS"), nil
		}
		engine := buildAIEngine(t, "mm_nores", `{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{"attachments":true}}}`)
		runChain(t, engine, srcMsg())

		msgs := parseMessages(t, captured)
		content := strings.TrimSpace(string(msgs[0].Content))
		require.True(t, strings.HasPrefix(content, "\""), "解析器未注入时 content 保持字符串")
		require.Contains(t, content, "invoice.png")
		require.Contains(t, content, "/uploads/t1/approval/20260902/f.png")
	})
}

// ---------------------------------------------------------------------------
// 结果复用（实例变量缓存）
// ---------------------------------------------------------------------------

// 同步调用成功后，输出连同输入指纹写入实例变量 ai_out_{nodeId}。
func TestAIAgentNode_PersistOutputOnSuccess(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput(`{"summary":"ok"}`), nil
	}
	engine := buildAIEngine(t, "ai_persist", `{"agentId":"a","timeoutSec":5}`)
	runChain(t, engine, newAIInstanceMsg())

	v, ok := testRuntimeSvc.varValue("ai_out_ai_node")
	require.True(t, ok, "sync success must persist output to instance variable")
	var cacheEntry aiOutputCache
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprint(v)), &cacheEntry))
	require.Equal(t, `{"summary":"ok"}`, cacheEntry.Out)
	require.NotEmpty(t, cacheEntry.In, "缓存值必须携带输入指纹")
}

// 同输入重入（重驱/恢复场景）：首轮落缓存，第二轮跳过 LLM 直接复用输出续跑。
func TestAIAgentNode_ReuseCachedOutputSkipsLLM(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput(`{"summary":"fresh"}`), nil
	}
	engine := buildAIEngine(t, "ai_reuse", `{"agentId":"a","timeoutSec":5}`)

	// 首轮：真实调用并落缓存（输出+输入指纹）
	_, rel, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, int32(1), exec.collectCalls.Load())

	// 第二轮（同输入，模拟重驱/恢复）：跳过 LLM，输出按原规则合并续跑
	endMsg, rel, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)
	require.Equal(t, int32(1), exec.collectCalls.Load(), "same-input re-entry must skip the LLM call")

	// 输出注回消息：完整输出挂保留键 _ai，平铺模式下顶层字段并入 msg.Data
	data := endMsg.GetData()
	require.Contains(t, data, `"summary"`)
	ai, ok := dataVarsFromMsg(endMsg)[AIAgentReservedKey]
	require.True(t, ok, "reserved key must carry the cached output")
	require.Contains(t, fmt.Sprint(ai), "fresh")
}

// 输入已变（驳回回跳后表单修改）：缓存指纹不匹配视为失效，重新调用 LLM，
// 不得复用首次的旧审查结论。
func TestAIAgentNode_ChangedInputInvalidatesCache(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput(`{"summary":"r"}`), nil
	}
	engine := buildAIEngine(t, "ai_reuse_changed",
		`{"agentId":"a","timeoutSec":5,"inputAssembly":{"contextSources":{"formData":true}}}`)

	formMsg := func(amount string) types.RuleMsg {
		meta := types.NewMetadata()
		meta.PutValue(constants.KeyInstanceID, "inst-001")
		return types.NewMsg(0, "t", types.JSON, meta, fmt.Sprintf(`{"amount":%s}`, amount))
	}

	// 首轮 amount=100：调用并落缓存
	_, _, err := runChain(t, engine, formMsg("100"))
	require.NoError(t, err)
	require.Equal(t, int32(1), exec.collectCalls.Load())

	// 同输入重入：命中缓存不调 LLM
	_, _, err = runChain(t, engine, formMsg("100"))
	require.NoError(t, err)
	require.Equal(t, int32(1), exec.collectCalls.Load(), "same input must reuse cache")

	// 输入变化（回跳后表单已改）：指纹不匹配，重新调用
	_, _, err = runChain(t, engine, formMsg("200"))
	require.NoError(t, err)
	require.Equal(t, int32(2), exec.collectCalls.Load(), "changed input must invalidate cache and re-call LLM")
}

// 旧版纯文本缓存（无指纹信封）：不识别视为失效重新调用（升级期兼容路径）。
func TestAIAgentNode_LegacyPlainCacheNotReused(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput(`{"summary":"r"}`), nil
	}
	require.NoError(t, testRuntimeSvc.SetProcessInstanceVariable(
		context.Background(), service.Actor{}, "inst-001", "ai_out_ai_node", `{"summary":"legacy-plain"}`))

	engine := buildAIEngine(t, "ai_reuse_legacy", `{"agentId":"a","timeoutSec":5}`)
	_, _, err := runChain(t, engine, newAIInstanceMsg())

	require.NoError(t, err)
	require.Equal(t, int32(1), exec.collectCalls.Load(), "legacy plain cache without fingerprint must not be reused")
}

// 复用路径同样重放裁决：首轮拒绝结论落缓存，重入跳过调用并再次走终止策略。
func TestAIAgentNode_ReuseCachedOutputReplaysDecision(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("分析：金额超限\nAI_DECISION: REJECT"), nil
	}
	engine := buildAIEngine(t, "ai_reuse_reject", `{"agentId":"a","timeoutSec":5,"decision":{"rejectStrategy":"terminate"}}`)

	// 首轮：拒绝结论落缓存并终止实例
	_, _, err := runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, int32(1), exec.collectCalls.Load())
	require.Equal(t, []string{"inst-001"}, testRuntimeSvc.terminatedSnapshot(),
		"first-run REJECT marker must route to the reject strategy")

	// 重入（同输入）：复用缓存的拒绝结论，不再调 LLM 仍走终止
	testRuntimeSvc.resetTerminated()
	_, _, err = runChain(t, engine, newAIInstanceMsg())
	require.NoError(t, err)
	require.Equal(t, int32(1), exec.collectCalls.Load(), "reuse must skip the LLM call")
	require.Equal(t, []string{"inst-001"}, testRuntimeSvc.terminatedSnapshot(),
		"cached REJECT marker must route to the reject strategy")
}

// 异步模式不落缓存也不复用（fire-and-forget 无同步输出可复用）。
func TestAIAgentNode_AsyncNoPersistNoReuse(t *testing.T) {
	exec := useFakeExec(t)

	engine := buildAIEngine(t, "ai_async_reuse", `{"agentId":"a","async":true}`)
	runChain(t, engine, newAIInstanceMsg())

	require.Equal(t, int32(1), exec.executeCalls.Load(), "async mode must call through")
	_, ok := testRuntimeSvc.varValue("ai_out_ai_node")
	require.False(t, ok, "async mode must not persist output cache")
}

// 失败路径不落缓存（只有成功输出才可复用）。
func TestAIAgentNode_FailureDoesNotPersist(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return types.RuleMsg{}, fmt.Errorf("agent down")
	}
	// 无 failureHandler：走 TellFailure，链失败结束
	engine := buildAIEngine(t, "ai_fail_persist", `{"agentId":"a","timeoutSec":5}`)
	runChain(t, engine, newAIInstanceMsg())

	_, ok := testRuntimeSvc.varValue("ai_out_ai_node")
	require.False(t, ok, "failed call must not persist output cache")
}

var toStarterRegisterOnce sync.Once

// runChainFrom 从指定节点起驱并等待 OnEnd，返回 (endMsg, relationType, err)。
func runChainFrom(t *testing.T, engine types.RuleEngine, msg types.RuleMsg, startNode string) (types.RuleMsg, string, error) {
	t.Helper()
	done := make(chan struct{})
	var endMsg types.RuleMsg
	var rel string
	var runErr error
	engine.OnMsg(msg, types.WithOnEnd(func(_ types.RuleContext, m types.RuleMsg, e error, r string) {
		endMsg, rel, runErr = m, r, e
		close(done)
	}), types.WithStartNode(startNode))
	select {
	case <-done:
	case <-time.After(aiTestTimeout):
		t.Fatal("timeout waiting for chain completion")
	}
	return endMsg, rel, runErr
}

// buildToStarterEngine 构造发起、审批、子流程、AI 依次相连的流程，AI 节点配拒绝退回发起人。
// 用例从 AI 节点起驱：审批与子流程节点只出现在定义里，参与重执行区域的计算。
func buildToStarterEngine(t *testing.T, chainID string) types.RuleEngine {
	t.Helper()
	toStarterRegisterOnce.Do(func() {
		for _, node := range []types.Node{&StartTaskNode{}, &UserTaskNode{}, &SubProcessNode{RuntimeService: testRuntimeSvc}} {
			if err := rulego.Registry.Register(node); err != nil && !strings.Contains(err.Error(), "already exists") {
				require.NoError(t, err)
			}
		}
	})
	def := `{
		"ruleChain": {"id": "` + chainID + `", "name": "main", "root": true},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [
				{"id": "start", "type": "startTask", "name": "发起"},
				{"id": "step_a", "type": "userTask", "name": "审批", "configuration": {"approver": {"type": "user", "userIds": ["u1"]}}},
				{"id": "sub", "type": "subProcess", "name": "子流程", "configuration": {"targetId": "child_chain"}},
				{"id": "ai_node", "type": "aiAgent", "name": "AI", "configuration": {"agentId": "fake_agent", "timeoutSec": 5, "decision": {"rejectStrategy": "toStarter"}}}
			],
			"connections": [
				{"fromId": "start", "toId": "step_a", "type": "Success"},
				{"fromId": "step_a", "toId": "sub", "type": "Success"},
				{"fromId": "sub", "toId": "ai_node", "type": "Success"}
			]
		}
	}`
	engine, err := rulego.New(chainID, []byte(def), rulego.WithConfig(rulego.NewConfig()))
	require.NoError(t, err)
	return engine
}

// 退回发起人：清掉开始节点到本节点上一轮的任务（审批节点重走时重新办理，AI 节点的
// 人工兜底票作废），区域内的子流程节点作废上一轮子实例；流程停在给发起人建的
// 「待修改」任务上，不从开始节点重驱。退回次数达到上限即终止：发起人多次修改后
// 仍被拒绝，不能无限退回。
func TestAIAgentNode_ToStarterResetsRegionAndStopsAfterLimit(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("材料不齐\nAI_DECISION: REJECT"), nil
	}
	engine := buildToStarterEngine(t, "ai_tostarter_flow")

	// 每轮驱动等价于发起人重新提交后流程再次走到本节点
	for round := 1; round <= MaxToStarterRestarts; round++ {
		testRuntimeSvc.resetRound()
		testTaskSvc.reset()
		_, rel, err := runChainFrom(t, engine, newAIInstanceMsg(), "ai_node")
		require.NoError(t, err)
		require.Equal(t, "", rel, "退回以 DoOnEnd 收尾")
		require.Empty(t, testRuntimeSvc.execNextSnapshot(), "第 %d 轮不应从开始节点重驱", round)
		require.Equal(t, []string{"start", "ai_node", "step_a"}, testTaskSvc.supersededSnapshot(),
			"第 %d 轮应清掉开始节点与本节点到开始节点之间的任务", round)
		require.Equal(t, []string{"inst-001|sub|" + service.SubProcessVoidReasonReject}, testRuntimeSvc.voidedSnapshot(),
			"第 %d 轮应作废重走区域内的子流程子实例", round)
		require.Equal(t, []string{"start"}, testRuntimeSvc.activitySnapshot(), "第 %d 轮实例当前节点应停在开始节点", round)

		created := testTaskSvc.createdSnapshot()
		require.Len(t, created, 1, "第 %d 轮应给发起人建一张待修改任务", round)
		task := created[0]
		require.Equal(t, "start", task.TaskDefKey)
		require.Equal(t, "发起", task.Name, "任务名取开始节点的显示名")
		require.Equal(t, "starter-1", *task.Assignee)
		require.Equal(t, string(enums.TaskStatusActive), task.Status)
		require.Equal(t, constants.TaskTypeUserTask, task.TaskType)
		vars := map[string]interface{}{}
		require.NoError(t, json.Unmarshal([]byte(*task.Variables), &vars))
		require.Equal(t, "材料不齐", vars[constants.VarsStarterResubmit], "退回原因是去掉裁决标记行的智能体输出")
		require.Equal(t, "t-1", task.TenantID, "消息不带租户时取实例租户")
	}

	testRuntimeSvc.resetRound()
	testTaskSvc.reset()
	_, rel, err := runChainFrom(t, engine, newAIInstanceMsg(), "ai_node")
	require.NoError(t, err)
	require.Equal(t, "", rel)
	require.Empty(t, testRuntimeSvc.execNextSnapshot(), "达到上限后不再退回")
	require.Empty(t, testTaskSvc.createdSnapshot(), "达到上限不再建待修改任务")
	require.Equal(t, []string{"inst-001"}, testRuntimeSvc.terminatedSnapshot(), "达到上限改为终止实例")
}

// 实例没有发起人时退回无处可退：按终止处理，不留下半截状态。
func TestAIAgentNode_ToStarterWithoutStarterTerminates(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return newAgentOutput("AI_DECISION: REJECT"), nil
	}
	engine := buildToStarterEngine(t, "ai_tostarter_nostarter")
	testRuntimeSvc.noStarter = true

	_, rel, err := runChainFrom(t, engine, newAIInstanceMsg(), "ai_node")
	require.NoError(t, err)
	require.Equal(t, "", rel)
	require.Empty(t, testTaskSvc.createdSnapshot(), "没有发起人不建待修改任务")
	require.Empty(t, testRuntimeSvc.activitySnapshot(), "没有建任务就不动实例当前节点")
	require.Equal(t, []string{"inst-001"}, testRuntimeSvc.terminatedSnapshot(), "退回失败时按终止处理")
}

// 默认语言（空）输出必须与改造前中文逐字一致。
func TestAIAgentNode_AssembleInputDefaultChineseUnchanged(t *testing.T) {
	exec := useFakeExec(t)
	var payload string
	exec.collectFn = func(_ string, msg types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		payload = msg.GetData()
		return newAgentOutput("AI_DECISION: PASS"), nil
	}
	cfg := `{"agentId":"fake_agent","async":false,"timeoutSec":5,"decision":{"rejectStrategy":"terminate"}}`
	engine := buildAIEngine(t, "lang_zh_default_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-lang")
	meta.PutValue(constants.KeyOwner, "starter-1")
	meta.PutValue(constants.KeyProcessKey, "leave")
	meta.PutValue(constants.KeyBusinessKey, "bk1")
	meta.PutValue(constants.KeyTenantID, "t1")
	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{"amount":2000}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)

	var parsed struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal([]byte(payload), &parsed))
	require.Len(t, parsed.Messages, 1)
	require.Equal(t, "user", parsed.Messages[0].Role)
	want := "## 表单数据\n{\"amount\":2000}\n\n" +
		"## 流程信息\n{\"businessKey\":\"bk1\",\"instanceId\":\"inst-lang\",\"processKey\":\"leave\",\"tenantId\":\"t1\"}\n\n" +
		"## 发起人\n{\"currentUser\":\"\",\"owner\":\"starter-1\"}\n\n---\n\n" + aiDecisionProtocol
	require.Equal(t, want, parsed.Messages[0].Content, "默认语言必须与改造前中文逐字一致")
}

// language=en：标题与裁决协议切英文，AI_DECISION 标记仍可被 ExtractDecision 解析。
func TestAIAgentNode_AssembleInputEnglish(t *testing.T) {
	exec := useFakeExec(t)
	var payload string
	exec.collectFn = func(_ string, msg types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		payload = msg.GetData()
		return newAgentOutput("AI_DECISION: PASS"), nil
	}
	cfg := `{"agentId":"fake_agent","async":false,"timeoutSec":5,"language":"en","decision":{"rejectStrategy":"terminate"}}`
	engine := buildAIEngine(t, "lang_en_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-en")
	meta.PutValue(constants.KeyOwner, "starter-1")
	_, rel, err := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{"amount":2000}`))
	require.NoError(t, err)
	require.Equal(t, types.Success, rel)

	var parsed struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal([]byte(payload), &parsed))
	require.Len(t, parsed.Messages, 1)
	content := parsed.Messages[0].Content
	require.Contains(t, content, "## Form Data")
	require.Contains(t, content, "## Process Information")
	require.Contains(t, content, "## Initiator")
	require.Contains(t, content, "AI_DECISION: PASS")
	require.NotContains(t, content, "## 表单数据")
	require.NotContains(t, content, "【流程裁决】")
	require.Equal(t, AIDecisionPass, ExtractDecision("AI_DECISION: PASS"))
}

// language=en 时调用失败的兜底待办标题/描述切英文。
func TestAIAgentNode_EnglishFailureFallbackTask(t *testing.T) {
	exec := useFakeExec(t)
	exec.collectFn = func(_ string, _ types.RuleMsg, _ time.Duration) (types.RuleMsg, error) {
		return types.RuleMsg{}, fmt.Errorf("agent api error")
	}
	cfg := `{"agentId":"fake_agent","async":false,"timeoutSec":5,"language":"en","failureHandler":["u1"]}`
	engine := buildAIEngine(t, "lang_en_fail_flow", cfg)

	meta := types.NewMetadata()
	meta.PutValue(constants.KeyInstanceID, "inst-en-fail")
	meta.PutValue(constants.KeyTenantID, "t1")
	meta.PutValue(constants.KeyProcessID, "p1")
	_, rel, _ := runChain(t, engine, types.NewMsg(0, "t", types.JSON, meta, `{}`))
	require.Equal(t, "", rel)
	tasks := testTaskSvc.createdSnapshot()
	require.Len(t, tasks, 1)
	require.Contains(t, tasks[0].Name, "AI Agent Call Failed")
	require.NotNil(t, tasks[0].Description)
	require.Contains(t, *tasks[0].Description, "Agent call failed: agent api error")
}

// 智能体拒绝理由取原始输出并去掉裁决标记行；输出是对象时取常见的原因字段。
func TestAIRejectReason(t *testing.T) {
	cases := []struct {
		name string
		vars map[string]interface{}
		want string
	}{
		{"文本输出", map[string]interface{}{AIAgentReservedKey: "材料不齐，请补充\nAI_DECISION: REJECT"}, "材料不齐，请补充"},
		{"多行文本", map[string]interface{}{AIAgentReservedKey: "第一行\nAI_DECISION: REJECT\n第三行"}, "第一行\n第三行"},
		{"对象带原因", map[string]interface{}{AIAgentReservedKey: map[string]interface{}{"reason": "金额超限"}}, "金额超限"},
		{"对象带意见", map[string]interface{}{AIAgentReservedKey: map[string]interface{}{"comment": "信息不全"}}, "信息不全"},
		{"对象无原因字段", map[string]interface{}{AIAgentReservedKey: map[string]interface{}{"score": 60}}, ""},
		{"没有输出", map[string]interface{}{}, ""},
		{"只有标记行", map[string]interface{}{AIAgentReservedKey: "AI_DECISION: REJECT"}, ""},
	}
	for _, c := range cases {
		require.Equal(t, c.want, aiRejectReason(c.vars), c.name)
	}
}
