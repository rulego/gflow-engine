package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// seedAggregateRow 种子会签/票签聚合行（ParentID 空、无 assignee、ApprovalType=all）
// 加一张子票，返回父/子任务 ID。
func seedAggregateRow(t *testing.T, engine WorkflowEngine, instanceID, parentID, childAssignee string) (string, string) {
	t.Helper()
	parent := &model.WfTask{
		ID:                parentID,
		Name:              "userTask1",
		TaskDefKey:        "userTask1",
		ProcessID:         "proc-test",
		ProcessInstanceID: &instanceID,
		Status:            string(enums.TaskStatusActive),
		ApprovalType:      string(enums.ApprovalTypeCountersign),
		TenantID:          "tenant-test",
		CreatedBy:         "system",
	}
	require.NoError(t, engine.GetDB().Create(parent).Error, "seed aggregate parent")
	child := &model.WfTask{
		ID:                parentID + "-child",
		Name:              "userTask1",
		TaskDefKey:        "userTask1",
		ProcessID:         "proc-test",
		ProcessInstanceID: &instanceID,
		ParentID:          &parentID,
		Assignee:          &childAssignee,
		Status:            string(enums.TaskStatusActive),
		ApprovalType:      string(enums.ApprovalTypeCountersign),
		TenantID:          "tenant-test",
		CreatedBy:         "system",
	}
	require.NoError(t, engine.GetDB().Create(child).Error, "seed aggregate child")
	return parentID, child.ID
}

// 会签/票签聚合行没有直接办理人：改派/解除分配必须被拒绝（否则破坏计票语义、
// 解除分配把聚合行置 Pending 暴露进候选池）；子票改派不受影响。
func TestReassignAndSetAssignee_RejectAggregateRows(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	instanceID := "inst-agg-guard"
	seedInstance(t, engine, instanceID, "starter-1")
	// 改派成功路径要写改派评论：事件测试最小 schema 不含 wf_task_comment，补建。
	require.NoError(t, engine.GetDB().Exec(`CREATE TABLE IF NOT EXISTS wf_task_comment (
		id TEXT PRIMARY KEY, task_id TEXT, process_instance_id TEXT, tenant_id TEXT,
		user_id TEXT, user_name TEXT, content TEXT, attachments TEXT, created_at DATETIME
	)`).Error)
	parentID, childID := seedAggregateRow(t, engine, instanceID, "task-agg-1", "user-1")

	admin := Actor{UserID: "admin-1", TenantID: "tenant-test", WorkflowAdmin: true}
	ctx := SetUserToCtx(context.Background(), &admin)

	// 改派聚合行 → 拒绝
	_, err := taskSvc.Reassign(ctx, admin, parentID, "user-2", "负载调整")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation)
	require.Contains(t, err.Error(), "aggregate")

	// 解除分配聚合行（SetAssignee 空 userID）→ 拒绝
	err = taskSvc.SetAssignee(ctx, admin, parentID, "")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation)

	// 直接指派聚合行（SetAssignee 非空 userID）→ 拒绝
	err = taskSvc.SetAssignee(ctx, admin, parentID, "user-2")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation)

	// 聚合行未被改写：assignee 仍空、状态仍 active
	var parent model.WfTask
	require.NoError(t, engine.GetDB().First(&parent, "id = ?", parentID).Error)
	require.Nil(t, parent.Assignee)
	require.Equal(t, string(enums.TaskStatusActive), parent.Status)

	// 子票改派不受影响
	_, err = taskSvc.Reassign(ctx, admin, childID, "user-2", "负载调整")
	require.NoError(t, err)
}

// 任务变量损坏时转办按 fail-closed 拒绝（此前静默清空整包变量）。
func TestTransfer_RejectsCorruptTaskVariables(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	instanceID := "inst-transfer-corrupt"
	seedInstance(t, engine, instanceID, "starter-1")
	taskID := seedActiveTask(t, engine, instanceID, "userTask1", "user-cv")

	require.NoError(t, engine.GetDB().Exec("UPDATE wf_task SET variables = ? WHERE id = ?", "{corrupt", taskID).Error)

	fromUser := newUserIdentity("user-cv")
	ctx := SetUserToCtx(context.Background(), fromUser)
	err := taskSvc.Transfer(ctx, *fromUser, taskID, "user-2", "请协助")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation)

	// 事务回滚：变量与归属都没被改写
	var row model.WfTask
	require.NoError(t, engine.GetDB().First(&row, "id = ?", taskID).Error)
	require.NotNil(t, row.Variables)
	require.Equal(t, "{corrupt", *row.Variables)
	require.NotNil(t, row.Assignee)
	require.Equal(t, "user-cv", *row.Assignee)
}

// 任务变量损坏时改派按 fail-closed 拒绝（此前静默清空整包变量）。
func TestReassign_RejectsCorruptTaskVariables(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	instanceID := "inst-reassign-corrupt"
	seedInstance(t, engine, instanceID, "starter-1")
	taskID := seedActiveTask(t, engine, instanceID, "userTask1", "user-cv")

	require.NoError(t, engine.GetDB().Exec("UPDATE wf_task SET variables = ? WHERE id = ?", "{corrupt", taskID).Error)

	admin := Actor{UserID: "admin-1", TenantID: "tenant-test", WorkflowAdmin: true}
	ctx := SetUserToCtx(context.Background(), &admin)
	_, err := taskSvc.Reassign(ctx, admin, taskID, "user-2", "负载调整")
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation)

	var row model.WfTask
	require.NoError(t, engine.GetDB().First(&row, "id = ?", taskID).Error)
	require.NotNil(t, row.Variables)
	require.Equal(t, "{corrupt", *row.Variables)
	require.Equal(t, "user-cv", *row.Assignee)
}

// 自定义审批人解析器返回重复用户时，建票前统一去重（同人不得双票）。
func TestCreateCountersignSubTasks_DedupesDuplicateAssignees(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	instanceID := "inst-cs-dedupe"
	seedInstance(t, engine, instanceID, "starter-1")
	parentTaskID := seedActiveTask(t, engine, instanceID, "userTask1", "starter-1")

	ctx := SetUserToCtx(context.Background(), newUserIdentity("starter-1"))
	require.NoError(t, taskSvc.CreateCountersignSubTasks(ctx, parentTaskID, []string{"user-a", "user-a", "user-b"}, ""))

	var subs []model.WfTask
	require.NoError(t, engine.GetDB().Where("parent_id = ?", parentTaskID).Find(&subs).Error)
	require.Len(t, subs, 2, "重复 assignee 建票前应去重，同人不得双票")
}

// 聚合守卫边界：非聚合格（all 但无子任务、sequential 带子任务、旧版带 assignee 的
// 会签主任务）保持历史行为可改派，不误伤。
func TestReassignAggregateGuard_AllowsNonAggregateShapes(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	instanceID := "inst-agg-edge"
	seedInstance(t, engine, instanceID, "starter-1")
	require.NoError(t, engine.GetDB().Exec(`CREATE TABLE IF NOT EXISTS wf_task_comment (
		id TEXT PRIMARY KEY, task_id TEXT, process_instance_id TEXT, tenant_id TEXT,
		user_id TEXT, user_name TEXT, content TEXT, attachments TEXT, created_at DATETIME
	)`).Error)

	admin := Actor{UserID: "admin-1", TenantID: "tenant-test", WorkflowAdmin: true}
	ctx := SetUserToCtx(context.Background(), &admin)
	asgA := "user-a"
	mkTask := func(id string, assignee *string, approvalType string, parentID *string) string {
		tk := &model.WfTask{
			ID: id, Name: "userTask1", TaskDefKey: "userTask1", ProcessID: "proc-test",
			ProcessInstanceID: &instanceID, ParentID: parentID, Assignee: assignee,
			Status: string(enums.TaskStatusActive), ApprovalType: approvalType,
			TenantID: "tenant-test", CreatedBy: "system",
		}
		require.NoError(t, engine.GetDB().Create(tk).Error)
		return tk.ID
	}

	// 1) all 但无子任务 → 无聚合语义，可改派
	noChild := mkTask("agg-all-nochild", &asgA, string(enums.ApprovalTypeCountersign), nil)
	_, err := taskSvc.Reassign(ctx, admin, noChild, "user-2", "调整")
	require.NoError(t, err)

	// 2) sequential 带子任务（非 all/vote）→ 可改派
	seqParent := mkTask("seq-parent", &asgA, string(enums.ApprovalTypeSequential), nil)
	mkTask("seq-child", &asgA, string(enums.ApprovalTypeSequential), &seqParent)
	_, err = taskSvc.Reassign(ctx, admin, seqParent, "user-2", "调整")
	require.NoError(t, err)

	// 3) 旧版会签主任务带 assignee + 子行 → 保持历史行为可改派
	legacy := mkTask("legacy-all-assignee", &asgA, string(enums.ApprovalTypeCountersign), nil)
	mkTask("legacy-all-assignee-child", &asgA, string(enums.ApprovalTypeCountersign), &legacy)
	_, err = taskSvc.Reassign(ctx, admin, legacy, "user-2", "调整")
	require.NoError(t, err)
}

// Variables 为 JSON "null" 归一为空 map 后正常转办（不 panic）；非对象 JSON
// （数组/字符串）按 ErrValidation 拒绝。
func TestTransfer_ToleratesNullAndRejectsNonObjectVariables(t *testing.T) {
	rec := &recordingListener{}
	engine := buildEngineForEvents(t, rec)
	taskSvc := engine.GetTaskServiceInternal()

	// 短实例 ID：seedActiveTask 拼出的任务 ID ≤ 36（达梦主键列宽）
	instanceID := "inst-tjson"
	seedInstance(t, engine, instanceID, "starter-1")

	// "null" → 视为空 map，转办成功且写入转办标记
	nullTask := seedActiveTask(t, engine, instanceID, "userTask1", "user-null")
	require.NoError(t, engine.GetDB().Exec("UPDATE wf_task SET variables = ? WHERE id = ?", "null", nullTask).Error)
	fromNull := newUserIdentity("user-null")
	require.NoError(t, taskSvc.Transfer(SetUserToCtx(context.Background(), fromNull), *fromNull, nullTask, "user-2", "请协助"))
	var row model.WfTask
	require.NoError(t, engine.GetDB().First(&row, "id = ?", nullTask).Error)
	vars, perr := ParseVariablesJSON(row.Variables)
	require.NoError(t, perr)
	require.Equal(t, "user-null", vars[constants.VarsTransferFrom])

	// 非对象 JSON → ErrValidation 且不 panic
	for i, bad := range []string{"[1,2]", `"str"`} {
		assignee := "user-bad-" + []string{"a", "b"}[i]
		tid := seedActiveTask(t, engine, instanceID, "userTask1", assignee)
		require.NoError(t, engine.GetDB().Exec("UPDATE wf_task SET variables = ? WHERE id = ?", bad, tid).Error)
		from := newUserIdentity(assignee)
		err := taskSvc.Transfer(SetUserToCtx(context.Background(), from), *from, tid, "user-2", "请协助")
		require.ErrorIs(t, err, ErrValidation, "variables=%s", bad)
	}
}
