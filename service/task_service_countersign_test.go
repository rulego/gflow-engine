package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/types/enums"
)

func markCountersignChildCompleted(t *testing.T, svc *TaskServiceImpl, id string, result enums.ApprovalResult) {
	t.Helper()
	task, err := svc.taskDAO.Get(context.Background(), id)
	require.NoError(t, err)
	require.NotNil(t, task)
	task.Status = string(enums.TaskStatusCompleted)
	r := string(result)
	task.EndReason = &r
	require.NoError(t, svc.taskDAO.Update(context.Background(), task))
}

// count 规则要求票数超过总票数：运行时 required 收敛到总票数（全员通过），
// 首票赞成不能判"注定不足拒绝"，全员赞成后才 completed approved。
func TestCheckCountersignSubTaskCompletion_CountExceedsVoters(t *testing.T) {
	svc := newStatusGuardSvc(t)
	ctx := context.Background()
	const rule = `{"type":"count","value":5}`
	const parent = "cs-count-exceeds"
	ids := []string{"cs-count-sub1", "cs-count-sub2", "cs-count-sub3"}
	for i, id := range ids {
		seedCountersignChild(t, svc, parent, id, fmt.Sprintf("user%d", i+1))
	}

	// 1/3 赞成：还有 2 票可投，不能完成（更不能判拒绝）
	markCountersignChildCompleted(t, svc, ids[0], enums.ApprovalResultApproved)
	completed, approved, err := svc.CheckCountersignSubTaskCompletion(ctx, parent, rule)
	require.NoError(t, err)
	require.False(t, completed, "首票赞成不应判注定不足拒绝")
	require.False(t, approved)

	// 2/3 赞成：仍差 1 票
	markCountersignChildCompleted(t, svc, ids[1], enums.ApprovalResultApproved)
	completed, approved, err = svc.CheckCountersignSubTaskCompletion(ctx, parent, rule)
	require.NoError(t, err)
	require.False(t, completed)
	require.False(t, approved)

	// 3/3 赞成：全员通过
	markCountersignChildCompleted(t, svc, ids[2], enums.ApprovalResultApproved)
	completed, approved, err = svc.CheckCountersignSubTaskCompletion(ctx, parent, rule)
	require.NoError(t, err)
	require.True(t, completed)
	require.True(t, approved)
}

// count 超过总票数收敛为全员通过：任一拒绝即满足"剩余票不可能达标"，
// completed 且 rejected。
func TestCheckCountersignSubTaskCompletion_CountExceedsVotersReject(t *testing.T) {
	svc := newStatusGuardSvc(t)
	ctx := context.Background()
	const rule = `{"type":"count","value":5}`
	const parent = "cs-count-exceeds-reject"
	ids := []string{"cs-count-rej1", "cs-count-rej2", "cs-count-rej3"}
	for i, id := range ids {
		seedCountersignChild(t, svc, parent, id, fmt.Sprintf("user%d", i+1))
	}

	markCountersignChildCompleted(t, svc, ids[0], enums.ApprovalResultRejected)
	completed, approved, err := svc.CheckCountersignSubTaskCompletion(ctx, parent, rule)
	require.NoError(t, err)
	require.True(t, completed, "全员通过口径下首票拒绝即不可能达标")
	require.False(t, approved)
}
