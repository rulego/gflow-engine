package e2e

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// TaskCreator 的 CreateTask 与实例终止/撤回并发：实例行锁把两者串行化，
// 终止/撤回提交后晚到的 CreateTask 一律被终态守卫拒绝，先落库的任务被级联终止，
// 最终运行表不得残留 active/pending/suspended 任务。
func TestConcurrency_CreateTaskVsTerminalMutation(t *testing.T) {
	cases := []struct {
		name string
		op   func(env *e2eTestEnv, instID string) error
	}{
		{
			name: "terminate",
			op: func(env *e2eTestEnv, instID string) error {
				return env.engine.GetRuntimeService().TerminateProcessInstance(
					env.userCtx("admin"), adminActor(), instID, "并发终止")
			},
		},
		{
			name: "withdraw",
			op: func(env *e2eTestEnv, instID string) error {
				return env.engine.GetTaskService().WithdrawByInstance(
					env.userCtxAs("starter"),
					service.Actor{UserID: "starter", UserName: "starter", TenantID: e2eTenantID}, instID, "并发撤回")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newE2EEnv(t)
			env.deploySimpleProcess("race_"+tc.name, "并发终态建任务", "single", []string{"approver_1"}, nil)
			instID := env.startInstance("race_"+tc.name, "starter")
			require.Eventually(t, func() bool {
				return env.firstActiveTaskIDByDefKey(instID, "approval_node") != ""
			}, 3*time.Second, 50*time.Millisecond, "first approval task should exist")
			var processID string
			require.NoError(t, env.db.Raw("SELECT process_id FROM wf_instance WHERE id = ?", instID).
				Scan(&processID).Error)

			const workers = 12
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					assignee := "approver_1"
					_, _ = env.engine.GetTaskService().CreateTask(
						env.userCtxAs("admin"),
						service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true},
						&model.WfTask{
							ProcessInstanceID: &instID,
							ProcessID:         processID,
							TaskDefKey:        "approval_node",
							Name:              "race task",
							TaskType:          "user_task",
							Status:            string(enums.TaskStatusActive),
							Assignee:          &assignee,
							ApprovalType:      string(enums.ApprovalTypeSingle),
							TenantID:          e2eTenantID,
							CreatedBy:         "admin",
							CreatedAt:         time.Now(),
						})
				}()
			}
			opDone := make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				opDone <- tc.op(env, instID)
			}()
			close(start)
			wg.Wait()
			close(opDone)
			require.NoError(t, <-opDone, "terminal mutation should succeed")

			assert.Equal(t, string(enums.InstanceStatusTerminated), env.instanceStatus(instID),
				"instance should end terminated")

			var inFlight int64
			require.NoError(t, env.db.Raw(
				"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND status IN (?,?,?)",
				instID,
				string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended),
			).Scan(&inFlight).Error)
			assert.Zero(t, inFlight, "no in-flight task may survive terminal mutation")

			// 终态后晚到的 CreateTask 必须被拒
			assignee := "approver_1"
			_, err := env.engine.GetTaskService().CreateTask(
				env.userCtxAs("admin"),
				service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true},
				&model.WfTask{
					ProcessInstanceID: &instID,
					ProcessID:         processID,
					TaskDefKey:        "approval_node",
					Name:              "late task",
					TaskType:          "user_task",
					Status:            string(enums.TaskStatusActive),
					Assignee:          &assignee,
					ApprovalType:      string(enums.ApprovalTypeSingle),
					TenantID:          e2eTenantID,
					CreatedBy:         "admin",
					CreatedAt:         time.Now(),
				})
			require.Error(t, err, "CreateTask after terminal status must be rejected")
		})
	}
}
