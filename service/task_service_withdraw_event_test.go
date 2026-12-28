package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

// 只有待签收/挂起任务的实例撤回：仍按首个在途任务派发 withdrawn 事件。
func TestWithdrawByInstance_PendingOnly_EmitsWithdrawnEvent(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	events := make(chan TaskEvent, 8)
	listener := func(_ context.Context, evt TaskEvent) { events <- evt }
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{listener: listener},
	}
	def := actionPermDef(t, map[string]interface{}{"withdraw": true}, []interface{}{
		map[string]interface{}{
			"id": "node-a", "type": "userTask",
			"additionalInfo": map[string]interface{}{"actionPermissions": map[string]interface{}{"withdraw": true}},
		},
	})
	taskSvc := &TaskServiceImpl{
		taskDAO:   dao.NewTaskDAOWithQuery(q),
		hiTaskDAO: dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &withdrawProcEngineDouble{testEngineDouble{runtime: rs, listener: listener},
			recallProcessFake{def: def}},
	}
	require.NoError(t, q.WfProcess.Create(&model.WfProcess{
		ID: "proc-wd-pending-event", ProcessKey: "proc-wd-pending-event", Name: "待签收撤回流程",
		Version: 1, DefinitionJSON: def, Status: string(enums.ProcessStatusActive),
		PublishTime: time.Now(), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-wd-pending-event", ProcessID: "proc-wd-pending-event", Name: "待签收撤回单",
		Status: string(enums.InstanceStatusActive), TenantID: "t1",
		StartUserID: "starter", CreatedBy: "starter", CreatedAt: time.Now(),
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "task-wd-pending", ProcessInstanceID: secFixStrPtr("inst-wd-pending-event"), TaskDefKey: "node-a",
		Name: "审批", TaskType: "userTask", Status: string(enums.TaskStatusPending),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))

	require.NoError(t, taskSvc.WithdrawByInstance(ctx, Actor{UserID: "starter", TenantID: "t1"}, "inst-wd-pending-event", "填错了"))

	timeout := time.After(2 * time.Second)
	for {
		select {
		case evt := <-events:
			if evt.Type != TaskEventWithdrawn {
				continue
			}
			require.Equal(t, "task-wd-pending", evt.TaskID)
			require.Equal(t, "node-a", evt.TaskDefKey)
			require.Equal(t, "inst-wd-pending-event", evt.InstanceID)
			require.Equal(t, "starter", evt.FromUser)
			require.Equal(t, "填错了", evt.Reason)
			return
		case <-timeout:
			t.Fatal("withdraw pending-only instance should emit withdrawn event")
		}
	}
}
