package e2e

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// TestNeutralHostExample 中性宿主最小接入：仅 Identity + SQLite 方言即可跑通
// 部署→发起→待办→审批→详情/历史，DSL 不含任何 gform 字段。
func TestNeutralHostExample(t *testing.T) {
	dslBytes, err := os.ReadFile("../../examples/neutral_host/dsl.json")
	require.NoError(t, err)
	dsl := string(dslBytes)
	for _, forbidden := range []string{"form", "formKey", "formPermissions", "actionPermissions", "starterScope", "attachments"} {
		require.NotContains(t, dsl, forbidden, "中性宿主 DSL 不得包含 gform 字段 %q", forbidden)
	}

	env := newE2EEnv(t)
	identity := env.mockIdentity()
	// 种子夹具用户归属 tenant1；本包共享引擎跑在 e2eTenantID 下，补齐该租户用户
	identity.AddUser(&service.User{ID: "user001", FirstName: "User", LastName: "1", TenantID: e2eTenantID})
	identity.AddUser(&service.User{ID: "user002", FirstName: "User", LastName: "2", TenantID: e2eTenantID})

	ctx := context.Background()
	admin := service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}
	_, err = env.engine.GetProcessService().Deploy(ctx, admin, &model.WfProcess{
		ProcessKey:     "neutral_host_approval",
		Name:           "Neutral Host Approval",
		DefinitionJSON: dsl,
		CreatedBy:      admin.UserID,
		TenantID:       e2eTenantID,
	}, true)
	require.NoError(t, err)

	starter := service.Actor{UserID: "user002", TenantID: e2eTenantID}
	instanceID, err := env.engine.GetRuntimeService().StartProcessInstanceByKey(ctx, starter,
		"neutral_host_approval", "neutral-host-e2e", map[string]interface{}{"amount": 100})
	require.NoError(t, err)

	approver := service.Actor{UserID: "user001", TenantID: e2eTenantID}
	var taskID string
	waitFor(t, "neutral host pending task", func() bool {
		tasks, _, err := env.engine.GetTaskService().GetTaskList(ctx, approver, &dto.TaskQuery{
			Assignee: "user001",
			PageRequest: dto.PageRequest{
				Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
				PageSize: 10,
			},
		})
		if err != nil || len(tasks) == 0 {
			return false
		}
		taskID = tasks[0].ID
		return true
	})

	require.NoError(t, env.engine.GetTaskService().CompleteWithApproval(ctx, approver, &service.ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultApproved,
		Comment:        "approved",
	}))
	waitFor(t, "neutral host instance completed", func() bool {
		inst, err := env.engine.GetRuntimeService().GetProcessInstance(ctx, starter, instanceID)
		return err == nil && inst.Status == string(enums.InstanceStatusCompleted)
	})

	detail, err := env.engine.GetRuntimeService().GetProcessInstanceDetail(ctx, starter, instanceID)
	require.NoError(t, err)
	require.Equal(t, string(enums.InstanceStatusCompleted), detail.InstanceStatus)

	hist, err := env.engine.GetHistoryService().GetHistoricProcessInstance(ctx, starter, instanceID)
	require.NoError(t, err)
	require.NotNil(t, hist)
	require.Equal(t, instanceID, hist.ID)
}
