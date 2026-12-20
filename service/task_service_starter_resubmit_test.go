package service

// 「待修改」任务按实例唯一的落库守卫：退回发起人由驳回路径建任务，同一实例的两个驳回
// 几乎同时到达都会走到 CreateTask，实例行锁内的复判拦下第二张。

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

func starterResubmitRow(id, status string) *model.WfTask {
	vars := `{"` + constants.VarsStarterResubmit + `":"请修改金额"}`
	return &model.WfTask{
		ID:                id,
		ProcessInstanceID: secFixStrPtr("inst-resubmit-unique"),
		ProcessID:         "proc-1",
		TaskDefKey:        "start",
		Name:              "发起",
		TaskType:          constants.TaskTypeUserTask,
		Status:            status,
		Assignee:          secFixStrPtr("starter"),
		Variables:         &vars,
		TenantID:          "t1",
		CreatedBy:         constants.UserSystem,
		CreatedAt:         time.Now(),
	}
}

// 实例上已有未办结的待修改任务时再建一张被拒（ErrStarterResubmitExists）且不落库；
// 普通审批任务不受影响；前一张办结后（发起人重新提交完成）再次被退回可以建新的一张。
func TestCreateTask_StarterResubmitUniquePerInstance(t *testing.T) {
	svc := guardTaskSvc(t)
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-resubmit-unique", ProcessID: "proc-1", Name: "退回单",
		Status: string(enums.InstanceStatusActive), TenantID: "t1",
		StartUserID: "starter", CreatedBy: "starter", CreatedAt: time.Now(),
	}))

	_, err := svc.CreateTask(ctx, SystemActor(), starterResubmitRow("rs-open", string(enums.TaskStatusActive)))
	require.NoError(t, err, "第一张待修改任务正常落库")

	_, err = svc.CreateTask(ctx, SystemActor(), starterResubmitRow("rs-dup", string(enums.TaskStatusActive)))
	require.True(t, errors.Is(err, ErrStarterResubmitExists), "第二张应按已退回处理，实际 %v", err)
	dup, err := svc.taskDAO.Get(ctx, "rs-dup")
	require.NoError(t, err)
	require.Nil(t, dup, "被拦下的那张不落库")

	_, err = svc.CreateTask(ctx, SystemActor(), &model.WfTask{
		ID: "t-normal", ProcessInstanceID: secFixStrPtr("inst-resubmit-unique"), TaskDefKey: "approve",
		Name: "审批", TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusActive),
		Assignee: secFixStrPtr("userA"), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	})
	require.NoError(t, err, "普通审批任务不受待修改任务唯一性影响")

	// 已有任务随实例挂起后仍是未办结，第二张照拦
	_, err = q.WfTask.WithContext(ctx).Where(q.WfTask.ID.Eq("rs-open")).
		UpdateSimple(q.WfTask.Status.Value(string(enums.TaskStatusSuspended)))
	require.NoError(t, err)
	_, err = svc.CreateTask(ctx, SystemActor(), starterResubmitRow("rs-dup-susp", string(enums.TaskStatusActive)))
	require.True(t, errors.Is(err, ErrStarterResubmitExists), "挂起的待修改任务同样算未办结")

	// 前一张已办结：流程再次被退回时可以建新的一张
	_, err = q.WfTask.WithContext(ctx).Where(q.WfTask.ID.Eq("rs-open")).
		UpdateSimple(q.WfTask.Status.Value(string(enums.TaskStatusCompleted)))
	require.NoError(t, err)
	_, err = svc.CreateTask(ctx, SystemActor(), starterResubmitRow("rs-again", string(enums.TaskStatusActive)))
	require.NoError(t, err, "前一张办结后可再建")
	again, err := svc.taskDAO.Get(ctx, "rs-again")
	require.NoError(t, err)
	require.NotNil(t, again)
}
