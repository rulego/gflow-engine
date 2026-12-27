package components

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wait_task_node.go 单测：节点类型、配置解析与等待行分类。

func TestWaitTaskNode_Type(t *testing.T) {
	node := &WaitTaskNode{}
	if node.Type() != WaitTaskNodeType {
		t.Errorf("Type = %q, want %q", node.Type(), WaitTaskNodeType)
	}
	if WaitTaskNodeType != "waitTask" {
		t.Errorf("WaitTaskNodeType = %q, want 'waitTask'", WaitTaskNodeType)
	}
}

func TestWaitTaskNode_Init_TrimsSignal(t *testing.T) {
	node := &WaitTaskNode{}
	require.NoError(t, node.Init(types.Config{}, map[string]interface{}{"signal": "  go_live  "}))
	assert.Equal(t, "go_live", node.Config.Signal)
}

func TestWaitTaskNode_Init_UnknownTimeoutActionFallsBackToRemind(t *testing.T) {
	node := &WaitTaskNode{}
	require.NoError(t, node.Init(types.Config{}, map[string]interface{}{
		"signal":  "s1",
		"timeout": map[string]interface{}{"dueInMinutes": 5, "action": "noSuchAction"},
	}))
	require.NotNil(t, node.Config.Timeout)
	assert.Equal(t, TimeoutActionRemind, node.Config.Timeout.Action)
}

// TestWaitTaskNode_OnMsg_CreatesWaitingRow 首次进入：建等待行，随后停住不续流。
func TestWaitTaskNode_OnMsg_CreatesWaitingRow(t *testing.T) {
	fake := &fakeWaitTaskService{}
	node := &WaitTaskNode{
		Config: WaitTaskNodeConfiguration{
			Signal:  "invoice_ready",
			Timeout: &TimeoutPolicy{DueInMinutes: 30},
		},
		TaskService: fake,
	}
	msg := waitTaskMsg("inst-1")
	msg.Metadata.PutValue(constants.KeyProcessID, "proc-1")
	msg.Metadata.PutValue(constants.KeyTenantID, "tenant-1")

	created := false
	fake.onCreate = func(task *model.WfTask) {
		created = true
		assert.Equal(t, WaitTaskNodeType, task.TaskType)
		assert.Equal(t, string(enums.TaskStatusActive), task.Status)
		assert.Nil(t, task.Assignee)
		assert.Equal(t, "inst-1", *task.ProcessInstanceID)
		assert.Equal(t, "proc-1", task.ProcessID)
		assert.Equal(t, "tenant-1", task.TenantID)
		require.NotNil(t, task.Variables)
		var rowVars map[string]interface{}
		require.NoError(t, json.Unmarshal([]byte(*task.Variables), &rowVars))
		assert.Equal(t, "invoice_ready", rowVars[constants.VarsWaitTaskSignal])
		require.NotNil(t, task.DueDate)
		assert.WithinDuration(t, time.Now().Add(30*time.Minute), *task.DueDate, time.Minute)
	}
	assertWaitNodePauses(t, node, msg)
	assert.True(t, created, "应创建等待任务行")
	require.Len(t, fake.tasks, 1)
}

// TestWaitTaskNode_OnMsg_ResumedReentryTellsSuccess Signal 唤醒后的续跑重入：名下已有已完成行，续流不建行。
func TestWaitTaskNode_OnMsg_ResumedReentryTellsSuccess(t *testing.T) {
	fake := &fakeWaitTaskService{tasks: []*model.WfTask{waitTaskRow(enums.TaskStatusCompleted)}}
	node := &WaitTaskNode{Config: WaitTaskNodeConfiguration{Signal: "s"}, TaskService: fake}
	assertWaitNodeResumes(t, node, waitTaskMsg("inst-1"))
	assert.Len(t, fake.tasks, 1, "续跑重入不建新行")
}

// TestWaitTaskNode_OnMsg_RestoreReentryKeepsWaiting 重启恢复/合流恢复的重入：在途等待行继续等待，不建重复行。
func TestWaitTaskNode_OnMsg_RestoreReentryKeepsWaiting(t *testing.T) {
	fake := &fakeWaitTaskService{tasks: []*model.WfTask{waitTaskRow(enums.TaskStatusActive)}}
	node := &WaitTaskNode{Config: WaitTaskNodeConfiguration{Signal: "s"}, TaskService: fake}
	assertWaitNodePauses(t, node, waitTaskMsg("inst-1"))
	assert.Len(t, fake.tasks, 1, "恢复重入不建重复行")
}

// TestWaitTaskNode_OnMsg_TerminatedRowKeepsWaiting 名下只有级联终止行时不续流：
// 行终止是实例级联终止的产物，续跑由实例恢复机制负责。
func TestWaitTaskNode_OnMsg_TerminatedRowKeepsWaiting(t *testing.T) {
	fake := &fakeWaitTaskService{tasks: []*model.WfTask{waitTaskRow(enums.TaskStatusTerminated)}}
	node := &WaitTaskNode{Config: WaitTaskNodeConfiguration{Signal: "s"}, TaskService: fake}
	assertWaitNodePauses(t, node, waitTaskMsg("inst-1"))
}

func TestWaitTaskNode_OnMsg_MissingInstanceIDFails(t *testing.T) {
	fake := &fakeWaitTaskService{}
	node := &WaitTaskNode{Config: WaitTaskNodeConfiguration{Signal: "s"}, TaskService: fake}
	msg := types.NewMsg(0, "wf_test", types.JSON, types.NewMetadata(), "{}")
	assertWaitNodeFails(t, node, msg)
}

func TestWaitTaskNode_OnMsg_EmptySignalFails(t *testing.T) {
	fake := &fakeWaitTaskService{}
	node := &WaitTaskNode{TaskService: fake}
	assertWaitNodeFails(t, node, waitTaskMsg("inst-1"))
	assert.Empty(t, fake.tasks)
}

func TestWaitTaskNode_DueDate(t *testing.T) {
	base := time.Now()
	assert.Nil(t, waitTaskDueDate(nil, base))
	assert.Nil(t, waitTaskDueDate(&TimeoutPolicy{}, base))
	assert.Nil(t, waitTaskDueDate(&TimeoutPolicy{DueInMinutes: -1}, base))
	due := waitTaskDueDate(&TimeoutPolicy{DueInMinutes: 10}, base)
	require.NotNil(t, due)
	assert.WithinDuration(t, base.Add(10*time.Minute), *due, time.Second)
}

func TestWaitTaskNode_TimeoutActionKnown(t *testing.T) {
	assert.True(t, waitTaskTimeoutActionKnown(""))
	assert.True(t, waitTaskTimeoutActionKnown(TimeoutActionRemind))
	assert.True(t, waitTaskTimeoutActionKnown(TimeoutActionAutoApprove))
	assert.True(t, waitTaskTimeoutActionKnown(TimeoutActionAutoReject))
	assert.False(t, waitTaskTimeoutActionKnown("noSuchAction"))
}

func TestValidateWaitTaskConfig(t *testing.T) {
	assert.Empty(t, validateWaitTaskConfig(map[string]interface{}{"signal": "s1"}))
	assert.Empty(t, validateWaitTaskConfig(map[string]interface{}{
		"signal":  "s1",
		"timeout": map[string]interface{}{"dueInMinutes": 5, "action": "autoApprove"},
	}))

	issues := validateWaitTaskConfig(map[string]interface{}{})
	assert.Contains(t, strings.Join(issues, "; "), "signal is empty")

	issues = validateWaitTaskConfig(map[string]interface{}{
		"signal":  "s1",
		"timeout": map[string]interface{}{"dueInMinutes": 0, "action": "bogus"},
	})
	assert.Contains(t, strings.Join(issues, "; "), "timeout.dueInMinutes must be positive")
	assert.Contains(t, strings.Join(issues, "; "), `timeout.action "bogus" is not supported`)
}

// ---------------------------------------------------------------------------
// 测试替身与构造辅助
// ---------------------------------------------------------------------------

// fakeWaitTaskService 仅实现等待节点被测路径用到的 TaskService 子集。
type fakeWaitTaskService struct {
	service.TaskService // 嵌入接口；被测路径只调 CreateTask / GetTaskList
	tasks               []*model.WfTask
	onCreate            func(task *model.WfTask)
}

func (f *fakeWaitTaskService) CreateTask(_ context.Context, _ service.Actor, task *model.WfTask) (string, error) {
	if f.onCreate != nil {
		f.onCreate(task)
	}
	f.tasks = append(f.tasks, task)
	return task.ID, nil
}

func (f *fakeWaitTaskService) GetTaskList(_ context.Context, _ service.Actor, query *dto.TaskQuery) ([]*model.WfTask, int64, error) {
	var out []*model.WfTask
	for _, task := range f.tasks {
		if query.InstanceID != nil && task.ProcessInstanceID != nil && *query.InstanceID != *task.ProcessInstanceID {
			continue
		}
		if query.TaskDefKey != "" && task.TaskDefKey != query.TaskDefKey {
			continue
		}
		out = append(out, task)
	}
	return out, int64(len(out)), nil
}

// waitTaskMsg 构造带实例信封的消息。
func waitTaskMsg(instanceID string) types.RuleMsg {
	md := types.NewMetadata()
	md.PutValue(constants.KeyInstanceID, instanceID)
	return types.NewMsg(0, "wf_test", types.JSON, md, "{}")
}

// waitTaskRow 构造指定状态的等待任务行。
func waitTaskRow(status enums.TaskStatus) *model.WfTask {
	id := "wt-1"
	inst := "inst-1"
	vars := `{"` + constants.VarsWaitTaskSignal + `":"s"}`
	return &model.WfTask{
		ID:                id,
		TaskDefKey:        WaitTaskNodeType,
		TaskType:          WaitTaskNodeType,
		ProcessInstanceID: &inst,
		Status:            string(status),
		Variables:         &vars,
	}
}

// 断言辅助：等待节点停住（DoOnEnd、无 TellSuccess）。rulego 的 RuleContext 用
// 最小替身记录 tell 行为。
type waitCtxRecorder struct {
	types.RuleContext // 嵌入接口；被测路径只调 GetContext / TellSuccess / TellFailure / DoOnEnd
	told              string
	onEnd             bool
}

func (r *waitCtxRecorder) GetContext() context.Context { return context.Background() }

// GetEnv 与引擎的 env 信封同构：业务变量放 "msg" 键下（extractVariables 消费）。
func (r *waitCtxRecorder) GetEnv(msg types.RuleMsg, _ bool) map[string]interface{} {
	env := map[string]interface{}{}
	if m, err := msg.GetJsonData(); err == nil {
		env[types.MsgKey] = m
	}
	return env
}

func (r *waitCtxRecorder) TellSuccess(_ types.RuleMsg) { r.told = "success" }
func (r *waitCtxRecorder) TellFailure(msg types.RuleMsg, err error) {
	r.told = "failure"
	_ = msg
	_ = err
}
func (r *waitCtxRecorder) DoOnEnd(_ types.RuleMsg, _ error, _ string) { r.onEnd = true }

func assertWaitNodePauses(t *testing.T, node *WaitTaskNode, msg types.RuleMsg) {
	t.Helper()
	rec := &waitCtxRecorder{}
	node.OnMsg(rec, msg)
	assert.Empty(t, rec.told, "等待中不应续流")
	assert.True(t, rec.onEnd, "等待中应结束本轮驱动")
}

func assertWaitNodeResumes(t *testing.T, node *WaitTaskNode, msg types.RuleMsg) {
	t.Helper()
	rec := &waitCtxRecorder{}
	node.OnMsg(rec, msg)
	assert.Equal(t, "success", rec.told, "唤醒后的重入应续流")
	assert.False(t, rec.onEnd)
}

func assertWaitNodeFails(t *testing.T, node *WaitTaskNode, msg types.RuleMsg) {
	t.Helper()
	rec := &waitCtxRecorder{}
	node.OnMsg(rec, msg)
	assert.Equal(t, "failure", rec.told)
}
