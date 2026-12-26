// Package e2e — 并行/包容网关用例共用的 DSL 构造与断言辅助。
//
// DSL 按设计器产物形态构造：startTask → 网关 → 分支 → join → end，连接只声明
// Success（包容默认分支为 Default），join 不带 Failure 边，与流程设计器的输出一致。
// 同包的 deployForkJoinProcess 等 helper 给分支末节点连了 Failure 边，是另一种约定。
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// gatewayNode 网关用例的节点 DSL（设计器产物形态的子集）。
type gatewayNode = map[string]interface{}

// gwUserTask 审批节点。approveMode 取 single/any/all/sequential。
func gwUserTask(id, approveMode string, users ...string) gatewayNode {
	return gatewayNode{"id": id, "type": "userTask", "name": id, "configuration": gatewayNode{
		"approver": gatewayNode{"type": "user", "userIds": users}, "approveMode": approveMode,
	}}
}

// gwCcTask 抄送节点：同步执行、创建即完成，用作分支里的"纯同步节点"。
func gwCcTask(id string, users ...string) gatewayNode {
	return gatewayNode{"id": id, "type": "ccTask", "name": id, "configuration": gatewayNode{"ccUserIds": users}}
}

// gwDelay 延时节点：等待 delayMs 后续流，用作分支里"自己会续流"的挂起节点。
func gwDelay(id string, delayMs int) gatewayNode {
	return gatewayNode{"id": id, "type": "delay", "name": id,
		"configuration": gatewayNode{"delayMs": fmt.Sprintf("%d", delayMs)}}
}

// gwSubProcess 子流程节点，targetId 为子流程定义的 processKey。
func gwSubProcess(id, targetId string) gatewayNode {
	return gatewayNode{"id": id, "type": "subProcess", "name": id,
		"configuration": gatewayNode{"targetId": targetId}}
}

// gwEdge 连接。relation 为 Success、Default 或包容分支头 nodeKey。
func gwEdge(from, to, relation string) map[string]interface{} {
	return map[string]interface{}{"fromId": from, "toId": to, "type": relation}
}

// gwJoin 合流节点。线上设计器产物不带 timeout 配置（引擎默认 30s）；用例配 1s 或 2s
// 只为缩短等待：要等启动驱动落定的用例取 1s，其余取 2s。
func gwJoin(id string, timeoutSec int) gatewayNode {
	return gatewayNode{"id": id, "type": "join", "name": "合流", "configuration": gatewayNode{"timeout": timeoutSec}}
}

// gwCase 包容分支的一条 case：表达式命中时路由到分支头 then。
func gwCase(expr, then string) map[string]interface{} {
	return map[string]interface{}{"case": expr, "then": then}
}

var gwFork = gatewayNode{"id": "fork", "type": "fork", "name": "并行分支"}

// gwFanOut 生成 网关 → 各分支头 的 Success 连接。
func gwFanOut(gateway string, heads ...string) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(heads))
	for _, h := range heads {
		out = append(out, gwEdge(gateway, h, "Success"))
	}
	return out
}

// gwMergeInto 生成 各分支末节点 → join 的 Success 连接。
func gwMergeInto(join string, tails ...string) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(tails))
	for _, tl := range tails {
		out = append(out, gwEdge(tl, join, "Success"))
	}
	return out
}

// gatewayDef 组装 startTask → first → … → end 的设计器形态流程定义。
func gatewayDef(key, first string, inner []gatewayNode, conns ...map[string]interface{}) map[string]interface{} {
	nodes := []gatewayNode{{"id": "start", "type": "startTask", "name": "发起人"}}
	nodes = append(nodes, inner...)
	nodes = append(nodes, gatewayNode{"id": "end", "type": "end", "name": "结束"})
	all := append([]map[string]interface{}{gwEdge("start", first, "Success")}, conns...)
	return map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": key, "name": key, "root": true},
		"metadata":  map[string]interface{}{"firstNodeIndex": 0, "nodes": nodes, "connections": all},
	}
}

// deployGatewayProcess 部署 startTask → first → … → end 的设计器形态流程，返回流程定义 id。
func (e *e2eTestEnv) deployGatewayProcess(key, first string, inner []gatewayNode, conns ...map[string]interface{}) string {
	e.t.Helper()
	def := gatewayDef(key, first, inner, conns...)
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal def")
	process, err := e.engine.GetProcessService().Deploy(e.userCtx("admin"),
		service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
			ProcessKey: key, Name: key, DefinitionJSON: string(raw),
			Status:    string(enums.ProcessStatusActive),
			TenantID:  e2eTenantID,
			CreatedBy: "admin",
		}, true)
	require.NoError(e.t, err, "deploy "+key)
	return process.ID
}

// deployParallelGateway 部署 startTask → fork → 各分支 → join → end。
// branchHeads 为各分支首节点，branchTails 为各分支汇入 join 的末节点；分支内部的
// 串联边由 inBranch 给出。需要在 join 之后接节点时用 deployGatewayProcess 显式给连接。
func (e *e2eTestEnv) deployParallelGateway(
	key string, inner []gatewayNode, branchHeads, branchTails []string, inBranch ...map[string]interface{},
) {
	e.t.Helper()
	nodes := append([]gatewayNode{gwFork}, inner...)
	nodes = append(nodes, gwJoin("join", 2))
	conns := append(gwFanOut("fork", branchHeads...), gwMergeInto("join", branchTails...)...)
	conns = append(conns, inBranch...)
	conns = append(conns, gwEdge("join", "end", "Success"))
	e.deployGatewayProcess(key, "fork", nodes, conns...)
}

// deployInclusiveGateway 部署 startTask → inclusive(cases) → … ，连接显式给出
// （case 分支头用分支头 nodeKey，默认分支用 Default）。
func (e *e2eTestEnv) deployInclusiveGateway(key string, cases []map[string]interface{}, inner []gatewayNode, conns ...map[string]interface{}) {
	e.t.Helper()
	gateway := gatewayNode{"id": "inc", "type": "inclusive", "name": "包容分支", "configuration": gatewayNode{"cases": cases}}
	nodes := append([]gatewayNode{gateway}, inner...)
	nodes = append(nodes, gwJoin("join", 2))
	e.deployGatewayProcess(key, "inc", nodes, conns...)
}

// ---------------------------------------------------------------------------
// 任务行与状态断言辅助
// ---------------------------------------------------------------------------

// gwTaskRow 任务行快照。实例完结后任务归档到 wf_hi_task，gwTasks 合并两张表。
type gwTaskRow struct {
	DefKey    string
	Status    string
	EndReason string
	Assignee  string
	TaskID    string
}

func (e *e2eTestEnv) gwTasks(instID string) []gwTaskRow {
	e.t.Helper()
	var running, archived []gwTaskRow
	require.NoError(e.t, e.db.Raw(
		"SELECT id AS task_id, task_def_key AS def_key, status, COALESCE(end_reason,'') AS end_reason, COALESCE(assignee,'') AS assignee FROM wf_task WHERE process_instance_id = ?",
		instID).Scan(&running).Error)
	require.NoError(e.t, e.db.Raw(
		"SELECT id AS task_id, task_def_key AS def_key, status, COALESCE(end_reason,'') AS end_reason, COALESCE(assignee,'') AS assignee FROM wf_hi_task WHERE process_instance_id = ?",
		instID).Scan(&archived).Error)
	return append(running, archived...)
}

// gwTaskStates 节点 → 各任务行 "status(endReason)"（排序），用于整体比对。
func (e *e2eTestEnv) gwTaskStates(instID string) map[string][]string {
	e.t.Helper()
	out := map[string][]string{}
	for _, r := range e.gwTasks(instID) {
		s := r.Status
		if r.EndReason != "" {
			s += "(" + r.EndReason + ")"
		}
		out[r.DefKey] = append(out[r.DefKey], s)
	}
	for k := range out {
		sort.Strings(out[k])
	}
	return out
}

// gwCountByStatus 统计 defKey 下状态以 status 开头的任务行数。
func gwCountByStatus(states map[string][]string, defKey, status string) int {
	n := 0
	for _, s := range states[defKey] {
		if strings.HasPrefix(s, status) {
			n++
		}
	}
	return n
}

// gwWaitRowStatus 等到 defKey 的任务行出现且全部为 status。
func (e *e2eTestEnv) gwWaitRowStatus(instID, defKey, status string) []gwTaskRow {
	e.t.Helper()
	var rows []gwTaskRow
	require.Eventually(e.t, func() bool {
		rows = e.gwRows(instID, defKey)
		if len(rows) == 0 {
			return false
		}
		for _, r := range rows {
			if r.Status != status {
				return false
			}
		}
		return true
	}, testdb.WaitBudget(4*time.Second), 30*time.Millisecond, "%s rows should all become %s; got %s", defKey, status, gwDescribe(e.gwTaskStates(instID)))
	return rows
}

// gwWaitActive 等到 defKey 出现在途任务，返回第一条有受理人的在途任务 ID。
func (e *e2eTestEnv) gwWaitActive(instID, defKey string) string {
	e.t.Helper()
	taskID := ""
	require.Eventually(e.t, func() bool {
		for _, r := range e.gwTasks(instID) {
			if r.DefKey == defKey && r.Status == string(enums.TaskStatusActive) && r.Assignee != "" {
				taskID = r.TaskID
				return true
			}
		}
		return false
	}, testdb.WaitBudget(10*time.Second), 50*time.Millisecond, "%s should have an active task with an assignee", defKey)
	return taskID
}

// gwWaitCompleted 等实例完结且任务归档落定，返回 end 任务数。
func (e *e2eTestEnv) gwWaitCompleted(instID string) int64 {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		return e.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, testdb.WaitBudget(5*time.Second), 50*time.Millisecond, "instance should complete; status=%q", e.instanceStatus(instID))
	var endCount int64
	require.Eventually(e.t, func() bool {
		_ = e.db.Raw("SELECT COUNT(*) FROM wf_hi_task WHERE process_instance_id = ? AND task_type = 'end'", instID).Scan(&endCount).Error
		return endCount > 0
	}, testdb.WaitBudget(3*time.Second), 50*time.Millisecond, "wf_hi_task should be populated after completion")
	return endCount
}

// gwApprove 由任务受理人审批 defKey 下第一条在途子任务（会签父聚合行无受理人，跳过）。
func (e *e2eTestEnv) gwApprove(instID, defKey string) {
	e.t.Helper()
	for _, r := range e.gwTasks(instID) {
		if r.DefKey == defKey && r.Status == string(enums.TaskStatusActive) && r.Assignee != "" {
			e.approveAs(r.TaskID, r.Assignee, "ok")
			return
		}
	}
	e.t.Fatalf("%s has no active task with an assignee to approve", defKey)
}

// gwReject 由任务受理人驳回 defKey 下第一条在途子任务。
func (e *e2eTestEnv) gwReject(instID, defKey string) {
	e.t.Helper()
	for _, r := range e.gwTasks(instID) {
		if r.DefKey == defKey && r.Status == string(enums.TaskStatusActive) && r.Assignee != "" {
			e.rejectAs(r.TaskID, r.Assignee, "no")
			return
		}
	}
	e.t.Fatalf("%s has no active task with an assignee to reject", defKey)
}

// gwRows defKey 下的全部任务行（含已归档），用于断言节点只执行了一次。
func (e *e2eTestEnv) gwRows(instID, defKey string) []gwTaskRow {
	e.t.Helper()
	var out []gwTaskRow
	for _, r := range e.gwTasks(instID) {
		if r.DefKey == defKey {
			out = append(out, r)
		}
	}
	return out
}

// gwChildActiveTask 等到父实例名下的子流程出现在途审批任务，返回任务 ID 与受理人。
func (e *e2eTestEnv) gwChildActiveTask(parentInstID string) (taskID, assignee string) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		var row struct{ TaskID, Assignee string }
		if err := e.db.Raw("SELECT id AS task_id, COALESCE(assignee,'') AS assignee FROM wf_task WHERE status = 'active' AND assignee IS NOT NULL AND process_instance_id IN (SELECT id FROM wf_instance WHERE parent_id = ?) LIMIT 1",
			parentInstID).Scan(&row).Error; err != nil || row.TaskID == "" {
			return false
		}
		taskID, assignee = row.TaskID, row.Assignee
		return true
	}, testdb.WaitBudget(3*time.Second), 50*time.Millisecond, "sub-process child should get an active approval task")
	return taskID, assignee
}

// gwChildActiveTasks 等到父实例名下出现 n 条在途审批任务（子流程各一条），返回它们。
func (e *e2eTestEnv) gwChildActiveTasks(parentInstID string, n int) []gwTaskRow {
	e.t.Helper()
	var rows []gwTaskRow
	require.Eventually(e.t, func() bool {
		require.NoError(e.t, e.db.Raw(
			"SELECT id AS task_id, task_def_key AS def_key, status, COALESCE(assignee,'') AS assignee FROM wf_task WHERE status = 'active' AND assignee IS NOT NULL AND assignee <> '' AND process_instance_id IN (SELECT id FROM wf_instance WHERE parent_id = ?)",
			parentInstID).Scan(&rows).Error)
		return len(rows) >= n
	}, testdb.WaitBudget(3*time.Second), 50*time.Millisecond, "sub-process children should get %d active approval tasks", n)
	return rows
}

// gwApproveConcurrently 并发审批几张票，模拟多个触发源落在同一份"全部分支已了结"
// 的状态上。SQLite 对并发写有固有限制，提交失败且仍在途的票按串行补批。
func (e *e2eTestEnv) gwApproveConcurrently(rows ...gwTaskRow) {
	e.t.Helper()
	var wg sync.WaitGroup
	failed := make([]string, len(rows))
	for i, r := range rows {
		wg.Add(1)
		go func(i int, r gwTaskRow) {
			defer wg.Done()
			err := e.engine.GetTaskService().Approve(e.userCtxAs(r.Assignee),
				service.Actor{UserID: r.Assignee, TenantID: e2eTenantID}, r.TaskID, "ok",
				map[string]interface{}{"approved": true, "approvedBy": r.Assignee})
			if err != nil {
				failed[i] = r.TaskID
			}
		}(i, r)
	}
	wg.Wait()
	for _, taskID := range failed {
		if taskID == "" {
			continue
		}
		var row struct{ Assignee, Status string }
		require.NoError(e.t, e.db.Raw(
			"SELECT COALESCE(assignee,'') AS assignee, status FROM wf_task WHERE id = ?", taskID).Scan(&row).Error)
		if row.Status == string(enums.TaskStatusActive) && row.Assignee != "" {
			e.approveAs(taskID, row.Assignee, "ok")
		}
	}
}

// gwBranchRestore 按这些节点的在途任务快照构造恢复请求，返回派发函数。请求形状与
// RestoreProcessInstance 一致（带任务行 id；同一网关下多个节点一起恢复时标记为恢复
// 驱动），但不经它的状态检查。快照与派发分开：审批可以落在两者之间，重现"请求按
// 分支都在途时构造、节点却在审批之后才被异步重入"的交错。nodes 须同属一个分支网关。
func (e *e2eTestEnv) gwBranchRestore(instID string, nodes ...string) func() {
	e.t.Helper()
	var inst struct{ ProcessID, CreatedBy string }
	require.NoError(e.t, e.db.Raw("SELECT process_id, COALESCE(created_by,'') AS created_by FROM wf_instance WHERE id = ?",
		instID).Scan(&inst).Error)
	marked := len(nodes) > 1
	reqs := make([]types.NodeRequest, 0, len(nodes))
	for _, n := range nodes {
		var task struct{ ID, Variables string }
		require.NoError(e.t, e.db.Raw(
			"SELECT id, COALESCE(variables,'') AS variables FROM wf_task WHERE process_instance_id = ? AND task_def_key = ? AND status IN ('active','pending') LIMIT 1",
			instID, n).Scan(&task).Error)
		require.NotEmpty(e.t, task.ID, "%s should have a waiting task row", n)
		md := types.NewMetadata()
		md.PutValue(constants.KeyInstanceID, instID)
		md.PutValue(constants.KeyTenantID, e2eTenantID)
		md.PutValue(constants.KeyProcessID, inst.ProcessID)
		md.PutValue(constants.KeyOwner, inst.CreatedBy)
		md.PutValue(constants.KeyTaskID, task.ID)
		if marked {
			md.PutValue(constants.KeyForkResume, "1")
		}
		data := task.Variables
		if data == "" {
			data = "{}"
		}
		msg := types.NewMsg(0, "wf_restore", types.JSON, md, data)
		reqs = append(reqs, types.NodeRequest{NodeId: n, Msg: &msg, RelationTypes: []string{}})
	}
	exec := e.gwExecution(instID)
	return func() {
		exec.OnMsg(types.NewMsg(0, "RESTORE_TRIGGER", types.JSON, nil, "{}"), types.WithRestoreNodes(reqs...))
	}
}

// ---------------------------------------------------------------------------
// join 放行次数
// ---------------------------------------------------------------------------

// e2eCountNode 只计执行次数的测试节点，放在 join 之后：合流放行几次它就执行几次。
// 不能拿抄送行数代替——实例完结后任务行不再落库，晚到的重复放行不留痕迹。
type e2eCountNode struct{}

var (
	e2eCount             atomic.Int64
	e2eCountRegisterOnce sync.Once
)

func (n *e2eCountNode) Type() string                                     { return "e2eCount" }
func (n *e2eCountNode) New() types.Node                                  { return &e2eCountNode{} }
func (n *e2eCountNode) Init(_ types.Config, _ types.Configuration) error { return nil }
func (n *e2eCountNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	e2eCount.Add(1)
	ctx.TellSuccess(msg)
}
func (n *e2eCountNode) Destroy() {}

// deployWithPostJoinCount 部署 fork → 各分支 → join → count → end，放行计数归零
func (e *e2eTestEnv) deployWithPostJoinCount(key string, inner []gatewayNode, heads, tails []string) {
	e.t.Helper()
	e2eCountRegisterOnce.Do(func() {
		require.NoError(e.t, rulego.Registry.Register(&e2eCountNode{}), "register the count node")
	})
	e2eCount.Store(0)
	nodes := append([]gatewayNode{gwFork}, inner...)
	nodes = append(nodes, gwJoin("join", 1),
		gatewayNode{"id": "count", "type": "e2eCount", "name": "计数"})
	conns := append(gwFanOut("fork", heads...), gwMergeInto("join", tails...)...)
	conns = append(conns, gwEdge("join", "count", "Success"), gwEdge("count", "end", "Success"))
	processID := e.deployGatewayProcess(key, "fork", nodes, conns...)
	exec, err := e.engine.GetRuntimeServiceInternal().GetExecution(context.Background(), processID)
	require.NoError(e.t, err, "get rule engine of "+key)
	e.postJoinCounter = driveCounterOf(e.t, exec)
}

// gwJoinReleases 等实例完结、引擎的在途驱动归零（join 的超时也已结束）后返回 join
// 的放行次数：晚到的重复放行要过一会儿才会落到节点上。
func (e *e2eTestEnv) gwJoinReleases(instID string) int64 {
	e.t.Helper()
	assert.Equal(e.t, int64(1), e.gwWaitCompleted(instID), "instance should complete")
	require.NotNil(e.t, e.postJoinCounter, "gwJoinReleases needs deployWithPostJoinCount")
	e.gwWaitCounterIdleWithin(e.postJoinCounter, testdb.WaitBudget(10*time.Second))
	return e2eCount.Load()
}

// gwAssertStaysActive 等待异步推进落定后断言实例仍在途（并行分支未齐不该推进）。
func (e *e2eTestEnv) gwAssertStaysActive(instID string) {
	e.t.Helper()
	time.Sleep(800 * time.Millisecond)
	assert.Equal(e.t, string(enums.InstanceStatusActive), e.instanceStatus(instID),
		"instance must stay active while a parallel branch is pending")
}

// gwDescribe 把任务行状态拼成可读串，供断言信息使用。
func gwDescribe(states map[string][]string) string {
	keys := make([]string, 0, len(states))
	for k := range states {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, strings.Join(states[k], ",")))
	}
	return strings.Join(parts, " ")
}

// gwActiveRows defKey 下的在途任务；defKey 为空取全部。只计有受理人的行——会签的
// 父聚合行受理人为空，不代表一张待人审批的票。
func (e *e2eTestEnv) gwActiveRows(instID, defKey string) []gwTaskRow {
	e.t.Helper()
	var out []gwTaskRow
	for _, r := range e.gwTasks(instID) {
		if (defKey == "" || r.DefKey == defKey) && r.Status == string(enums.TaskStatusActive) && r.Assignee != "" {
			out = append(out, r)
		}
	}
	return out
}

// driveCounter 规则引擎的在途驱动计数
type driveCounter interface{ GetActiveOperations() int64 }

// gwExecution 取实例所属流程的规则引擎（驱动走它）。
func (e *e2eTestEnv) gwExecution(instID string) types.RuleEngine {
	e.t.Helper()
	var processID string
	require.NoError(e.t, e.db.Raw("SELECT process_id FROM wf_instance WHERE id = ?", instID).Scan(&processID).Error)
	exec, err := e.engine.GetRuntimeServiceInternal().GetExecution(context.Background(), processID)
	require.NoError(e.t, err, "get rule engine of the instance")
	return exec
}

func driveCounterOf(t testing.TB, exec types.RuleEngine) driveCounter {
	counter, ok := exec.(driveCounter)
	require.True(t, ok, "rule engine should expose its in-flight message counter")
	return counter
}

// gwDriveCounter 取实例所属规则引擎的在途计数器。实例完结后运行表行归档，按
// 实例取不到引擎：要跨完结阶段等待时先拿住计数器。
func (e *e2eTestEnv) gwDriveCounter(instID string) driveCounter {
	e.t.Helper()
	return driveCounterOf(e.t, e.gwExecution(instID))
}

// gwWaitDriveIdle 等规则引擎的在途驱动归零。恢复/重驱的 OnMsg 是异步派发，接口
// 返回不代表节点已重入；紧接着审批会与重入交错（见
// TestE2E_ParallelGateway_RestoreRacingWithApproval_DoesNotSkipSiblingBranch）。
// 挂起型节点以 DoOnEnd 结束本次执行，所以驱动落定后计数回到 0。
func (e *e2eTestEnv) gwWaitDriveIdle(instID string) {
	e.t.Helper()
	e.gwWaitCounterIdle(e.gwDriveCounter(instID))
}

// gwWaitCounterIdle 等在途驱动计数归零。join 等挂起分支要等到自己的超时（用例里
// 最长 2s）才放行，上限留足余量
func (e *e2eTestEnv) gwWaitCounterIdle(counter driveCounter) {
	e.t.Helper()
	e.gwWaitCounterIdleWithin(counter, testdb.WaitBudget(6*time.Second))
}

// gwWaitCounterIdleWithin 同 gwWaitCounterIdle，等待上限由调用方给
func (e *e2eTestEnv) gwWaitCounterIdleWithin(counter driveCounter, within time.Duration) {
	e.t.Helper()
	require.Eventually(e.t, func() bool { return counter.GetActiveOperations() == 0 },
		within, 20*time.Millisecond, "engine drive should settle before the next step")
}
