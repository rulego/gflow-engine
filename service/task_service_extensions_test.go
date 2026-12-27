package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

// 逾期扫描 limit 超过 DAO 单页上限（200）时：固定页大小翻页，不重复不漏行，并按 limit 截断。
func TestScanOverdueTasks_LimitBeyondMaxPageSize(t *testing.T) {
	q := explicitAuthzDB(t)
	now := time.Now()
	past := now.Add(-time.Hour)
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-overdue", ProcessID: "proc-1", Name: "overdue",
		Status: string(enums.InstanceStatusActive), StartUserID: "u1",
		TenantID: "t1", CreatedBy: "u1", CreatedAt: now,
	}))
	const total = 250
	for i := 0; i < total; i++ {
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: fmt.Sprintf("task-overdue-%03d", i), ProcessInstanceID: strPtr("inst-overdue"),
			TaskDefKey: "approve", Name: "审批", TaskType: "user_task",
			Status: string(enums.TaskStatusActive), Assignee: strPtr("userA"),
			DueDate: &past, TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		}))
	}
	svc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), workflowEngine: &testEngineDouble{}}

	tasks, err := svc.ScanOverdueTasks(context.Background(), total)
	require.NoError(t, err)
	require.Len(t, tasks, total)
	seen := make(map[string]bool, total)
	for _, task := range tasks {
		seen[task.ID] = true
	}
	require.Len(t, seen, total, "跨页扫描不得重复或漏行")

	limited, err := svc.ScanOverdueTasks(context.Background(), 201)
	require.NoError(t, err)
	require.Len(t, limited, 201, "超出 limit 的扫描结果应被裁剪")
}
