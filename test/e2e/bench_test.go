package e2e

// 基准测试：给出引擎核心路径（发起、审批、待办列表）的本地基线。
// 共享 e2e 引擎与内存 SQLite，结果用于同机纵向对比，不做绝对性能门槛。
// 运行：go test -run '^$' -bench . -benchtime 50x ./test/e2e

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// benchSingleNodeDef 单个 userTask（user_a）→ end 的最小流程定义。
func benchSingleNodeDef(processKey string) map[string]interface{} {
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processKey, "name": "基准单节点", "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{
					"id": "node_a", "type": "userTask", "name": "A审批",
					"configuration": map[string]interface{}{
						"approver":    map[string]interface{}{"type": "user", "userIds": []string{"user_a"}},
						"approveMode": "single",
					},
				},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "node_a", "toId": "end", "type": "Success"},
				{"fromId": "node_a", "toId": "end", "type": "Failure"},
			},
		},
	}
}

func deployBenchProcess(tb testing.TB, env *e2eTestEnv, processKey string) {
	tb.Helper()
	raw, err := json.Marshal(benchSingleNodeDef(processKey))
	require.NoError(tb, err, "marshal def")
	_, err = env.engine.GetProcessService().Deploy(env.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey: processKey, Name: "基准单节点", DefinitionJSON: string(raw),
			Status: string(enums.ProcessStatusActive), TenantID: e2eTenantID, CreatedBy: "admin",
		}, true)
	require.NoError(tb, err, "deploy process")
}

// waitBenchTask 等待实例在指定节点出待办（异步驱动），返回任务行。
func waitBenchTask(tb testing.TB, env *e2eTestEnv, instanceID, defKey string) *model.WfTask {
	tb.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var task model.WfTask
		err := env.db.Raw("SELECT * FROM wf_task WHERE process_instance_id = ? AND task_def_key = ? AND status = ? LIMIT 1",
			instanceID, defKey, string(enums.TaskStatusActive)).Scan(&task).Error
		if err == nil && task.ID != "" {
			return &task
		}
		time.Sleep(time.Millisecond)
	}
	tb.Fatalf("等待任务超时: instance=%s node=%s", instanceID, defKey)
	return nil
}

// waitBenchInstanceStatus 等待实例进入指定状态（完结后从历史表读）。
func waitBenchInstanceStatus(tb testing.TB, env *e2eTestEnv, instanceID, want string) {
	tb.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var status string
		_ = env.db.Raw("SELECT status FROM wf_instance WHERE id = ?", instanceID).Scan(&status).Error
		if status == "" {
			_ = env.db.Raw("SELECT status FROM wf_hi_instance WHERE id = ?", instanceID).Scan(&status).Error
		}
		if status == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	tb.Fatalf("等待实例状态超时: instance=%s want=%s", instanceID, want)
}

// cleanupBenchInstance 删除基准迭代产生的实例与任务（在办+归档），保持表规模恒定。
func cleanupBenchInstance(env *e2eTestEnv, instanceID string) {
	env.db.Exec("DELETE FROM wf_task WHERE process_instance_id = ?", instanceID)
	env.db.Exec("DELETE FROM wf_hi_task WHERE process_instance_id = ?", instanceID)
	env.db.Exec("DELETE FROM wf_instance WHERE id = ?", instanceID)
	env.db.Exec("DELETE FROM wf_hi_instance WHERE id = ?", instanceID)
}

// BenchmarkStartProcessInstance 发起流程到首节点待办可见（含事务与异步首驱等待）。
func BenchmarkStartProcessInstance(b *testing.B) {
	env := newE2EEnv(b)
	deployBenchProcess(b, env, "bench_start")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := env.startInstance("bench_start", "starter")
		waitBenchTask(b, env, id, "node_a")
		b.StopTimer()
		cleanupBenchInstance(env, id)
		b.StartTimer()
	}
}

// BenchmarkApproveTask 单节点审批通过：只计 Approve 调用耗时，等待驱动/清理不计时。
func BenchmarkApproveTask(b *testing.B) {
	env := newE2EEnv(b)
	deployBenchProcess(b, env, "bench_approve")
	ctx := env.userCtxAs("user_a")
	actor := service.Actor{UserID: "user_a", TenantID: e2eTenantID}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		id := env.startInstance("bench_approve", "starter")
		task := waitBenchTask(b, env, id, "node_a")
		b.StartTimer()
		if err := env.engine.GetTaskService().Approve(ctx, actor, task.ID, "同意", map[string]interface{}{
			"approved": true, "comment": "同意", "approvedBy": "user_a",
		}); err != nil {
			b.Fatalf("approve: %v", err)
		}
		b.StopTimer()
		waitBenchInstanceStatus(b, env, id, "completed")
		cleanupBenchInstance(env, id)
		b.StartTimer()
	}
}

// BenchmarkGetTodoProcessInstanceList 100 条在办待办下的待办列表首页查询。
func BenchmarkGetTodoProcessInstanceList(b *testing.B) {
	env := newE2EEnv(b)
	deployBenchProcess(b, env, "bench_todo")
	const seed = 100
	ids := make([]string, 0, seed)
	for i := 0; i < seed; i++ {
		ids = append(ids, env.startInstance("bench_todo", "starter"))
	}
	for _, id := range ids {
		waitBenchTask(b, env, id, "node_a")
	}
	ctx := env.userCtx("user_a")
	actor := service.Actor{UserID: "user_a", TenantID: e2eTenantID}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := env.engine.GetRuntimeService().GetTodoProcessInstanceList(ctx, actor, 1, 20, "", nil, "", false); err != nil {
			b.Fatalf("todo list: %v", err)
		}
	}
	b.StopTimer()
	for _, id := range ids {
		cleanupBenchInstance(env, id)
	}
}
