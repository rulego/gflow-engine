package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeoutActionFromNode(t *testing.T) {
	chain := chainFromDSL(t, `{"ruleChain":{"id":"p"},"metadata":{"nodes":[
		{"id":"n_remind","type":"userTask","configuration":{"timeout":{"dueInMinutes":60,"action":"remind"}}},
		{"id":"n_auto","type":"userTask","configuration":{"timeout":{"dueInMinutes":30,"action":"autoReject"}}},
		{"id":"n_legacy","type":"userTask","configuration":{"timeoutPolicy":{"dueInMinutes":45,"action":"autoApprove"}}},
		{"id":"n_both","type":"userTask","configuration":{"timeout":{"action":"autoReject"},"timeoutPolicy":{"action":"autoApprove"}}},
		{"id":"n_default","type":"userTask","configuration":{"timeout":{"dueInMinutes":10}}},
		{"id":"n_none","type":"userTask","configuration":{"approver":{"type":"user","userIds":["u"]}}},
		{"id":"n_bad","type":"userTask","configuration":{"timeout":"oops"}},
		{"id":"n_other","type":"delay","configuration":{"delayMs":"1000","timeout":{"action":"autoApprove"}}},
		{"id":"n_wait","type":"waitTask","configuration":{"signal":"s1","timeout":{"dueInMinutes":20,"action":"autoApprove"}}}
	]}}`)

	got := map[string]string{}
	for _, node := range chain.Metadata.Nodes {
		got[node.Id] = timeoutActionFromNode(node)
	}

	assert.Equal(t, map[string]string{
		"n_remind":  "remind",
		"n_auto":    "autoReject",
		"n_legacy":  "autoApprove",
		"n_both":    "autoReject",
		"n_default": "",
		"n_none":    "",
		"n_bad":     "",
		"n_other":   "",
		"n_wait":    "autoApprove",
	}, got)
}

func TestRemindOverdueTask_NoAssigneeNoEvent(t *testing.T) {
	dispatched := 0
	eng, err := NewWorkflowEngineBuilder().SetName("remind-test").
		SetTaskEventListener(func(context.Context, TaskEvent) { dispatched++ }).
		Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{workflowEngine: eng}

	assert.False(t, s.remindOverdueTask(context.Background(), &model.WfTask{ID: "t1", TaskType: constants.TaskTypeUserTask}, nodeTimeoutConfig{}))
	assert.Zero(t, dispatched)
}

// 没注册监听器时 overdue 事件无处可去，不算已提醒。
func TestRemindOverdueTask_NoListenerNotCounted(t *testing.T) {
	eng, err := NewWorkflowEngineBuilder().SetName("remind-nolistener-test").Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{workflowEngine: eng}
	due := time.Now().Add(-time.Hour)

	assert.False(t, s.remindOverdueTask(context.Background(), &model.WfTask{
		ID: "t1", TaskType: constants.TaskTypeUserTask, Assignee: ptrOverdue("u1"), DueDate: &due,
	}, nodeTimeoutConfig{}))
}

// overdueWaitRuntimeDouble 实例读取只认 inst-1，返回发起人 starter-1 的 active 实例，
// 其余按不存在；供等待行提醒目标解析用。
type overdueWaitRuntimeDouble struct {
	testRuntimeDouble
}

func (r *overdueWaitRuntimeDouble) GetProcessInstance(_ context.Context, _ Actor, id string) (*model.WfInstance, error) {
	if id != "inst-1" {
		return nil, nil
	}
	return &model.WfInstance{ID: id, Status: string(enums.InstanceStatusActive), StartUserID: "starter-1"}, nil
}

// TestRemindOverdueWaitTask_ToStarter 等待节点行无办理人：到期提醒发给实例发起人。
func TestRemindOverdueWaitTask_ToStarter(t *testing.T) {
	var mu sync.Mutex
	var last *TaskEvent
	eng := &testEngineDouble{
		listener: func(_ context.Context, evt TaskEvent) {
			mu.Lock()
			last = &evt
			mu.Unlock()
		},
		runtime: &overdueWaitRuntimeDouble{},
	}
	s := &TaskServiceImpl{workflowEngine: eng}

	due := time.Now().Add(-time.Hour)
	ok := s.remindOverdueTask(context.Background(), &model.WfTask{
		ID: "w1", TaskType: constants.TaskTypeWaitTask,
		ProcessInstanceID: ptrOverdue("inst-1"), DueDate: &due,
	}, nodeTimeoutConfig{})
	assert.True(t, ok)
	// 事件经 goroutine 异步派发，轮询等待；last 由派发协程写、主协程读，须加锁
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return last != nil
	}, time.Second, 10*time.Millisecond)
	mu.Lock()
	evt := *last
	mu.Unlock()
	assert.Equal(t, TaskEventOverdue, evt.Type)
	assert.Equal(t, []string{"starter-1"}, evt.ToUsers)

	// 实例不存在（拿不到发起人）时不派发
	assert.False(t, s.remindOverdueTask(context.Background(), &model.WfTask{
		ID: "w2", TaskType: constants.TaskTypeWaitTask,
		ProcessInstanceID: ptrOverdue("inst-missing"),
	}, nodeTimeoutConfig{}))
}

// TestOverdueRemindTargets_UserTaskNoAssigneeUnchanged 待认领审批任务无办理人不提醒；
// 发起人提醒只对 waitTask 行生效。
func TestOverdueRemindTargets_UserTaskNoAssigneeUnchanged(t *testing.T) {
	eng, err := NewWorkflowEngineBuilder().SetName("remind-targets-test").Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{workflowEngine: eng}

	assert.Nil(t, s.overdueRemindTargets(context.Background(), &model.WfTask{ID: "t1", TaskType: constants.TaskTypeUserTask}))
	assert.Nil(t, s.overdueRemindTargets(context.Background(), &model.WfTask{ID: "t2", TaskType: constants.TaskTypeDelay}))
}

// TestOverdueRemindTargets_DelegatedTaskAlsoRemindsOwner 协办中的票逾期：协办人与原审批人都收到提醒。
func TestOverdueRemindTargets_DelegatedTaskAlsoRemindsOwner(t *testing.T) {
	eng, err := NewWorkflowEngineBuilder().SetName("remind-delegated-test").Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{workflowEngine: eng}

	delegated := &model.WfTask{ID: "t1", TaskType: constants.TaskTypeUserTask,
		Assignee: ptrOverdue("helper"), Owner: ptrOverdue("owner")}
	assert.Equal(t, []string{"helper", "owner"}, s.overdueRemindTargets(context.Background(), delegated))

	// 归还后 Owner 为空串：只提醒办理人
	returned := &model.WfTask{ID: "t2", TaskType: constants.TaskTypeUserTask,
		Assignee: ptrOverdue("owner"), Owner: ptrOverdue("")}
	assert.Equal(t, []string{"owner"}, s.overdueRemindTargets(context.Background(), returned))
}

// TestDelegatedOverdueComment 协办中的票超时定局时系统意见前注明协办人未办理。
func TestDelegatedOverdueComment(t *testing.T) {
	plain := &model.WfTask{ID: "t1"}
	assert.Equal(t, OverdueAutoApproveComment, delegatedOverdueComment(plain, OverdueAutoApproveComment))
	delegated := &model.WfTask{ID: "t2", Assignee: ptrOverdue("helper"), Owner: ptrOverdue("owner")}
	assert.Equal(t, "协办人超时未办理，"+OverdueAutoRejectComment, delegatedOverdueComment(delegated, OverdueAutoRejectComment))
}

// TestWaitTaskRowSignal 等待行信号名读取：正常行、损坏行与非字符串值。
func TestWaitTaskRowSignal(t *testing.T) {
	assert.Equal(t, "s1", waitTaskRowSignal(signalTestRow("w1", "active", "s1")))
	assert.Empty(t, waitTaskRowSignal(&model.WfTask{ID: "w2"}))
	broken := signalTestRow("w3", "active", "")
	broken.Variables = signalRowVars(`{broken`)
	assert.Empty(t, waitTaskRowSignal(broken))
}

func ptrOverdue(s string) *string { return &s }
