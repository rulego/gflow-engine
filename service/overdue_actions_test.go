package service

import (
	"context"
	"testing"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeoutActionFromNode(t *testing.T) {
	chain := chainFromDSL(t, `{"ruleChain":{"id":"p"},"metadata":{"nodes":[
		{"id":"n_remind","type":"userTask","configuration":{"timeout":{"dueInMinutes":60,"action":"remind"}}},
		{"id":"n_auto","type":"userTask","configuration":{"timeout":{"dueInMinutes":30,"action":"autoReject"}}},
		{"id":"n_default","type":"userTask","configuration":{"timeout":{"dueInMinutes":10}}},
		{"id":"n_none","type":"userTask","configuration":{"approver":{"type":"user","userIds":["u"]}}},
		{"id":"n_bad","type":"userTask","configuration":{"timeout":"oops"}},
		{"id":"n_other","type":"delay","configuration":{"delayMs":"1000","timeout":{"action":"autoApprove"}}}
	]}}`)

	got := map[string]string{}
	for _, node := range chain.Metadata.Nodes {
		got[node.Id] = timeoutActionFromNode(node)
	}

	assert.Equal(t, map[string]string{
		"n_remind":  "remind",
		"n_auto":    "autoReject",
		"n_default": "",
		"n_none":    "",
		"n_bad":     "",
		"n_other":   "",
	}, got)
}

func TestRemindOverdueTask_NoAssigneeNoEvent(t *testing.T) {
	dispatched := 0
	eng, err := NewWorkflowEngineBuilder().SetName("remind-test").
		SetTaskEventListener(func(context.Context, TaskEvent) { dispatched++ }).
		Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{workflowEngine: eng}

	assert.False(t, s.remindOverdueTask(context.Background(), &model.WfTask{ID: "t1", TaskType: constants.TaskTypeUserTask}))
	assert.Zero(t, dispatched)
}
