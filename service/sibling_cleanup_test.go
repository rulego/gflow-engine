package service

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

func TestCancelSiblingActiveTasks_IncludesSuspended(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	instID := "inst-sibling-cleanup"
	mustCreate := func(task *model.WfTask) {
		t.Helper()
		if err := q.WfTask.Create(task); err != nil {
			t.Fatalf("seed task %s: %v", task.ID, err)
		}
	}
	mustCreate(&model.WfTask{
		ID: "t-active", ProcessInstanceID: &instID, TaskDefKey: "approve", Name: "active",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusActive),
		ApprovalType: string(enums.ApprovalTypeAny), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	})
	mustCreate(&model.WfTask{
		ID: "t-suspended", ProcessInstanceID: &instID, TaskDefKey: "approve", Name: "suspended",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusSuspended),
		ApprovalType: string(enums.ApprovalTypeAny), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	})
	mustCreate(&model.WfTask{
		ID: "t-completed", ProcessInstanceID: &instID, TaskDefKey: "approve", Name: "completed",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusCompleted),
		ApprovalType: string(enums.ApprovalTypeAny), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	})

	svc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q)}
	completed := &model.WfTask{ID: "t-active", ProcessInstanceID: &instID, TaskDefKey: "approve"}
	if err := svc.cancelSiblingActiveTasks(ctx, bareScope(q), completed); err != nil {
		t.Fatalf("cancel siblings: %v", err)
	}

	statusOf := func(id string) string {
		t.Helper()
		task, err := q.WfTask.WithContext(ctx).Where(q.WfTask.ID.Eq(id)).First()
		if err != nil {
			t.Fatalf("reload %s: %v", id, err)
		}
		return task.Status
	}
	if got := statusOf("t-suspended"); got != string(enums.TaskStatusTerminated) {
		t.Fatalf("suspended sibling status = %s, want terminated", got)
	}
	if got := statusOf("t-completed"); got != string(enums.TaskStatusCompleted) {
		t.Fatalf("completed task must stay completed, got %s", got)
	}
	if got := statusOf("t-active"); got != string(enums.TaskStatusActive) {
		t.Fatalf("completed task itself must be untouched, got %s", got)
	}
}
