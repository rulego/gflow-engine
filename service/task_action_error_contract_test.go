package service

// 任务动作的错误契约：状态不合法的调用必须返回带哨兵的用户级错误。
// 宿主按哨兵定 HTTP 状态，带哨兵的映射 4xx，其余一律 500 并记 Error 日志；
// 校验分支返回裸 error 会把一次无效操作报成服务端故障。
// 每个校验分支各钉一条：分支改回裸 error 时这里先红。

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

var nonActiveTaskStatuses = []string{
	string(enums.TaskStatusPending),
	string(enums.TaskStatusSuspended),
	string(enums.TaskStatusCompleted),
}

// seedStatusTask 写入一条指定状态的孤儿任务（无实例，走 bare scope）；assignee/owner 为空表示 nil。
func seedStatusTask(t *testing.T, svc *TaskServiceImpl, id, status, assignee, owner string) {
	t.Helper()
	task := &model.WfTask{
		ID:         id,
		TaskDefKey: "approve",
		Name:       "审批",
		TaskType:   constants.TaskTypeUserTask,
		Status:     status,
		TenantID:   "t1",
		CreatedBy:  "system",
		CreatedAt:  time.Now(),
	}
	if assignee != "" {
		task.Assignee = secFixStrPtr(assignee)
	}
	if owner != "" {
		task.Owner = secFixStrPtr(owner)
	}
	require.NoError(t, svc.taskDAO.Create(context.Background(), task))
}

func TestErrorContract_DelegateNonActiveTask(t *testing.T) {
	for _, status := range nonActiveTaskStatuses {
		t.Run(status, func(t *testing.T) {
			svc := newFailClosedSvc(t)
			seedStatusTask(t, svc, "task-delegate", status, "userA", "")
			err := svc.Delegate(context.Background(), Actor{UserID: "userA", UserName: "A", TenantID: "t1"}, "task-delegate", "userB", "帮我办")
			require.ErrorIs(t, err, ErrValidation)
		})
	}
}

func TestErrorContract_ResolveNonActiveDelegatedTask(t *testing.T) {
	for _, status := range []string{string(enums.TaskStatusSuspended), string(enums.TaskStatusCompleted)} {
		t.Run(status, func(t *testing.T) {
			svc := newFailClosedSvc(t)
			seedStatusTask(t, svc, "task-resolve", status, "userB", "userA")
			// 被委派人、原办理人都有归还资格，两人都应拿到同一种拒绝
			for _, actor := range []string{"userB", "userA"} {
				err := svc.Resolve(context.Background(), Actor{UserID: actor, UserName: actor, TenantID: "t1"}, "task-resolve")
				require.ErrorIs(t, err, ErrValidation)
			}
		})
	}
}

// 会签/票签的聚合行是 active 但无办理人：取消签收、审批都不能落到 500。
func TestErrorContract_UnassignedActiveTask(t *testing.T) {
	svc := newFailClosedSvc(t)
	seedStatusTask(t, svc, "task-aggregate", string(enums.TaskStatusActive), "", "")

	for _, actor := range []string{"userA", "userB"} {
		err := svc.Unclaim(context.Background(), Actor{UserID: actor, UserName: actor, TenantID: "t1"}, "task-aggregate")
		require.ErrorIs(t, err, ErrValidation)
	}
	for _, result := range []enums.ApprovalResult{enums.ApprovalResultApproved, enums.ApprovalResultRejected} {
		err := svc.CompleteWithApproval(context.Background(), Actor{UserID: "userA", UserName: "A", TenantID: "t1"},
			&ApprovalRequest{TaskID: "task-aggregate", ApprovalResult: result, Comment: "意见"})
		require.ErrorIs(t, err, ErrConflict, "无办理人任务上的 %s 应按「尚未签收」拒绝", result)
	}
}

func TestErrorContract_ReturnNonActiveTask(t *testing.T) {
	for i, status := range nonActiveTaskStatuses {
		t.Run(status, func(t *testing.T) {
			q := proxyAuditDB(t)
			def := attachmentUploadDefinition(true)
			attachmentSeedProcess(t, q, def)
			instID := fmt.Sprintf("ec-inst-return-%d", i)
			taskID := fmt.Sprintf("t-ec-return-%d", i)
			attachmentSeedInstance(t, q, instID)
			attachmentSeedTask(t, q, taskID, instID, "b", status, "er")

			svc, _ := newRecallSvc(q, def, nil)
			err := svc.Return(
				SetUserToCtx(context.Background(), &Actor{UserID: "er", UserName: "老二", TenantID: "t1"}),
				Actor{UserID: "er", TenantID: "t1"}, taskID, "a", "材料不齐", nil)
			require.ErrorIs(t, err, ErrValidation)
		})
	}
}

func TestErrorContract_ReDriveNonActiveInstance(t *testing.T) {
	for _, status := range []string{string(enums.InstanceStatusSuspended), string(enums.InstanceStatusTerminated)} {
		t.Run(status, func(t *testing.T) {
			q := newDelayRescueTestDB(t)
			rs := newDelayRescueRS(q)
			require.NoError(t, dao.NewInstanceDAOWithQuery(q).Create(context.Background(), &model.WfInstance{
				ID: "inst-re-drive", ProcessID: "proc-d", Name: "d", Status: status,
				TenantID: "t1", CreatedBy: "sys", StartUserID: "s", CreatedAt: time.Now(),
			}))
			err := rs.ReDriveProcessInstance(context.Background(), Actor{UserID: "sys", TenantID: "t1", WorkflowAdmin: true}, "inst-re-drive")
			require.ErrorIs(t, err, ErrValidation)
		})
	}
}
