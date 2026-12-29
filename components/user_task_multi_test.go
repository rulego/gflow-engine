package components

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"
)

type multiTaskFake struct {
	service.TaskServiceInternal
	mu      sync.Mutex
	seq     int
	failAt  int
	created []*model.WfTask
	deleted []string
}

func (f *multiTaskFake) CreateTask(_ context.Context, _ service.Actor, task *model.WfTask) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := f.seq
	f.seq++
	if f.failAt > 0 && idx+1 == f.failAt {
		return "", errors.New("injected create failure")
	}
	task.ID = "multi-task-" + string(rune('a'+idx))
	f.created = append(f.created, task)
	return task.ID, nil
}

func (f *multiTaskFake) DeleteTask(_ context.Context, _ service.Actor, id, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, id)
	return nil
}

type multiRuleCtx struct{ types.RuleContext }

func (multiRuleCtx) GetContext() context.Context { return context.Background() }

func newMultiTestNode(fake *multiTaskFake, events chan service.TaskEvent) *UserTaskNode {
	return &UserTaskNode{
		Config:         UserTaskNodeConfiguration{ApproveMode: "any"},
		TaskName:       "多人审批",
		TaskService:    fake,
		CurrentNodeDef: types.RuleNode{Id: "node-multi"},
		TaskEventListener: func(_ context.Context, evt service.TaskEvent) {
			events <- evt
		},
	}
}

// 部分建任务失败：回滚已建任务，且不派发任何 Assigned 事件（不留幽灵通知）。
func TestCreateMultiTasks_FailureRollsBackBeforeEvents(t *testing.T) {
	fake := &multiTaskFake{failAt: 2}
	events := make(chan service.TaskEvent, 8)
	node := newMultiTestNode(fake, events)

	err := node.createMultiTasks(multiRuleCtx{}, "inst-1", "proc-1", "t1",
		[]string{"u1", "u2", "u3"}, map[string]interface{}{}, nil, nil)
	require.Error(t, err)
	require.Len(t, fake.created, 1, "第一个任务已建")
	require.Equal(t, []string{"multi-task-a"}, fake.deleted, "已建任务必须回滚")
	select {
	case evt := <-events:
		t.Fatalf("partial failure must not emit event, got %+v", evt)
	case <-time.After(100 * time.Millisecond):
	}
}

// 全部创建成功：事件数与人数一致，且每个事件的 ToUsers 对应任务办理人。
func TestCreateMultiTasks_SuccessEmitsEventsAfterCreation(t *testing.T) {
	fake := &multiTaskFake{}
	events := make(chan service.TaskEvent, 8)
	node := newMultiTestNode(fake, events)

	err := node.createMultiTasks(multiRuleCtx{}, "inst-1", "proc-1", "t1",
		[]string{"u1", "u2"}, map[string]interface{}{}, nil, nil)
	require.NoError(t, err)
	require.Len(t, fake.created, 2)
	for _, task := range fake.created {
		require.Equal(t, "多人审批", task.Name, "或签多任务沿用节点名，不拼 _序号 后缀")
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case evt := <-events:
			require.Equal(t, service.TaskEventAssigned, evt.Type)
			require.Len(t, evt.ToUsers, 1)
			seen[evt.ToUsers[0]] = true
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for assigned events")
		}
	}
	require.True(t, seen["u1"] && seen["u2"], "both assignees should receive events: %v", seen)
}
