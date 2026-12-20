package e2e

// 流程组合矩阵用例的公共辅助：假智能体执行器、节点与流程定义构造器、断言辅助。
// 全部用例以 combo_ 为前缀命名（processKey、用户名、函数名）。

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

// ---------------------------------------------------------------------------
// 假智能体执行器
// ---------------------------------------------------------------------------

// comboAIExecutor 实现 service.RuleChainExecutor，按用例给定的函数返回智能体输出，
// 并记录每次同步调用的输入载荷。
type comboAIExecutor struct {
	mu     sync.Mutex
	calls  int      // ExecuteAndCollect 累计调用次数
	inputs []string // 每次同步调用的输入载荷
	fn     func(call int, input string) (string, error)
}

func (f *comboAIExecutor) Execute(chainId string, msg types.RuleMsg) error { return nil }

func (f *comboAIExecutor) ExecuteAsync(chainId string, msg types.RuleMsg) {}

func (f *comboAIExecutor) ExecuteAndCollect(chainId string, msg types.RuleMsg, timeout time.Duration) (types.RuleMsg, error) {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.inputs = append(f.inputs, msg.GetData())
	fn := f.fn
	f.mu.Unlock()
	if fn != nil {
		out, err := fn(call, msg.GetData())
		if err != nil {
			return types.RuleMsg{}, err
		}
		return comboAIOutput(out), nil
	}
	return comboAIOutput("分析完成\nAI_DECISION: PASS"), nil
}

// callCount 同步调用次数
func (f *comboAIExecutor) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// inputOf 第 n 次同步调用的输入载荷（n 从 1 起），不存在返回空串
func (f *comboAIExecutor) inputOf(n int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n < 1 || n > len(f.inputs) {
		return ""
	}
	return f.inputs[n-1]
}

// comboAIOutput 构造智能体输出消息：dataType=JSON，正文即 data。
func comboAIOutput(data string) types.RuleMsg {
	return types.NewMsg(0, "agent", types.JSON, types.NewMetadata(), data)
}

// comboUseFakeAI 把假执行器设为 AI 节点的全局执行器，用例结束恢复为未配置。
// AI 节点实例在流程链加载时取执行器，必须在启动实例之前调用。
func comboUseFakeAI(t *testing.T, fn func(call int, input string) (string, error)) *comboAIExecutor {
	t.Helper()
	exec := &comboAIExecutor{fn: fn}
	components.SetAutomationExecutor(exec)
	t.Cleanup(func() { components.SetAutomationExecutor(nil) })
	return exec
}

// ---------------------------------------------------------------------------
// 节点与流程定义构造器
// ---------------------------------------------------------------------------

// comboEnd 结束节点
func comboEnd() map[string]interface{} {
	return map[string]interface{}{"id": "end", "type": "end", "name": "结束"}
}

// comboStart 发起人节点（流程起点标记）
func comboStart() map[string]interface{} {
	return map[string]interface{}{"id": "start", "type": "startTask", "name": "发起人"}
}

// comboUserTask 审批节点：approvers 为指定用户名单，extra 追加或覆盖节点配置。
func comboUserTask(id string, approvers []string, extra map[string]interface{}) map[string]interface{} {
	cfg := map[string]interface{}{
		"approver":    map[string]interface{}{"type": "user", "userIds": approvers},
		"approveMode": "single",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	return map[string]interface{}{"id": id, "type": "userTask", "name": id, "configuration": cfg}
}

// comboUserTaskWithInfo 审批节点，additionalInfo 附加节点级信息（如开启退回）。
func comboUserTaskWithInfo(id string, approvers []string, extra, info map[string]interface{}) map[string]interface{} {
	node := comboUserTask(id, approvers, extra)
	node["additionalInfo"] = info
	return node
}

// comboAI 智能体节点，extra 为节点配置追加项（decision、failureHandler、outputMappings 等）。
func comboAI(id string, extra map[string]interface{}) map[string]interface{} {
	cfg := map[string]interface{}{"agentId": "combo_agent", "timeoutSec": 5}
	for k, v := range extra {
		cfg[k] = v
	}
	return map[string]interface{}{"id": id, "type": "aiAgent", "name": id, "configuration": cfg}
}

// comboConn 连接
func comboConn(from, to, relation string) map[string]interface{} {
	return map[string]interface{}{"fromId": from, "toId": to, "type": relation}
}

// comboLinearDef 线性流程定义：nodes 首尾相接，每个 userTask 与 aiAgent 另接一条
// Failure 边到 end，末尾追加 end 节点。chainExtra 并入 ruleChain（如 additionalInfo）。
func comboLinearDef(key string, nodes []map[string]interface{}, chainExtra map[string]interface{}) map[string]interface{} {
	all := append([]map[string]interface{}{}, nodes...)
	all = append(all, comboEnd())
	conns := []map[string]interface{}{}
	for i := 0; i < len(nodes)-1; i++ {
		conns = append(conns, comboConn(nodeID(nodes[i]), nodeID(nodes[i+1]), "Success"))
	}
	last := nodeID(nodes[len(nodes)-1])
	conns = append(conns, comboConn(last, "end", "Success"))
	for _, n := range nodes {
		if t, _ := n["type"].(string); t == "userTask" || t == "aiAgent" {
			conns = append(conns, comboConn(nodeID(n), "end", "Failure"))
		}
	}
	chain := map[string]interface{}{"id": key, "name": key, "root": true}
	for k, v := range chainExtra {
		chain[k] = v
	}
	return map[string]interface{}{
		"ruleChain": chain,
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          all,
			"connections":    conns,
		},
	}
}

// comboDef 自组流程定义：节点与连接均由调用方给出。
func comboDef(key string, nodes, conns []map[string]interface{}, chainExtra map[string]interface{}) map[string]interface{} {
	chain := map[string]interface{}{"id": key, "name": key, "root": true}
	for k, v := range chainExtra {
		chain[k] = v
	}
	return map[string]interface{}{
		"ruleChain": chain,
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          nodes,
			"connections":    conns,
		},
	}
}

func nodeID(n map[string]interface{}) string {
	id, _ := n["id"].(string)
	return id
}

// comboDeploy 部署流程定义，chain id 与 processKey 同为 key。
func comboDeploy(env *e2eTestEnv, key string, def map[string]interface{}) {
	env.t.Helper()
	env.deployRawProcess(key, key, key, def)
}

// ---------------------------------------------------------------------------
// 断言辅助
// ---------------------------------------------------------------------------

// comboWaitTasks 等待办人名下在指定实例上的在办任务数达到 n，并返回这些任务。
func comboWaitTasks(env *e2eTestEnv, instanceID, assignee string, n int) []*model.WfTask {
	env.t.Helper()
	var rows []*model.WfTask
	require.Eventually(env.t, func() bool {
		rows = env.activeTasksFor(instanceID, assignee)
		return len(rows) == n
	}, 5*time.Second, 50*time.Millisecond, "办人 %s 在实例上的在办任务数应为 %d", assignee, n)
	return rows
}

// comboWaitStatus 等待实例进入指定状态
func comboWaitStatus(env *e2eTestEnv, instanceID, status string) {
	env.t.Helper()
	require.Eventually(env.t, func() bool {
		return env.instanceStatus(instanceID) == status
	}, 5*time.Second, 50*time.Millisecond, "实例状态应为 %s，实际 %s", status, env.instanceStatus(instanceID))
}

// comboVarsOf 解析任务变量 JSON
func comboVarsOf(env *e2eTestEnv, task *model.WfTask) map[string]interface{} {
	env.t.Helper()
	vars := map[string]interface{}{}
	if task.Variables != nil && *task.Variables != "" {
		require.NoError(env.t, json.Unmarshal([]byte(*task.Variables), &vars))
	}
	return vars
}

// comboInstanceVars 读实例变量（运行表与归档表都查）
func comboInstanceVars(env *e2eTestEnv, instanceID string) map[string]interface{} {
	env.t.Helper()
	var raw *string
	require.NoError(env.t, env.db.Raw("SELECT variables FROM wf_instance WHERE id = ?", instanceID).Scan(&raw).Error)
	if raw == nil {
		require.NoError(env.t, env.db.Raw("SELECT variables FROM wf_hi_instance WHERE id = ?", instanceID).Scan(&raw).Error)
	}
	vars := map[string]interface{}{}
	if raw != nil && *raw != "" {
		require.NoError(env.t, json.Unmarshal([]byte(*raw), &vars))
	}
	return vars
}

// comboEndReason 读实例结束原因（运行表与归档表都查）
func comboEndReason(env *e2eTestEnv, instanceID string) string {
	env.t.Helper()
	var reason string
	_ = env.db.Raw("SELECT end_reason FROM wf_instance WHERE id = ?", instanceID).Scan(&reason).Error
	if reason == "" {
		_ = env.db.Raw("SELECT end_reason FROM wf_hi_instance WHERE id = ?", instanceID).Scan(&reason).Error
	}
	return reason
}

// comboAllTasks 实例的全部任务行：运行表与归档表合并，按 task_def_key 分组。
func comboAllTasks(env *e2eTestEnv, instanceID string) map[string][]*model.WfTask {
	env.t.Helper()
	var rows []*model.WfTask
	require.NoError(env.t, env.db.Raw("SELECT * FROM wf_task WHERE process_instance_id = ?", instanceID).Scan(&rows).Error)
	var hi []*model.WfTask
	require.NoError(env.t, env.db.Raw("SELECT * FROM wf_hi_task WHERE process_instance_id = ?", instanceID).Scan(&hi).Error)
	out := map[string][]*model.WfTask{}
	for _, t := range append(rows, hi...) {
		if t == nil {
			continue
		}
		out[t.TaskDefKey] = append(out[t.TaskDefKey], t)
	}
	return out
}

// comboActiveCount 实例在办任务总数
func comboActiveCount(env *e2eTestEnv, instanceID string) int {
	return len(env.activeTasksFor(instanceID, ""))
}

// comboStaysActive 等待 800ms 后断言实例仍为 active（用于「不应自动推进」的断言）
func comboStaysActive(env *e2eTestEnv, instanceID string) {
	env.t.Helper()
	time.Sleep(800 * time.Millisecond)
	require.Equal(env.t, string(enums.InstanceStatusActive), env.instanceStatus(instanceID), "实例应保持 active")
}

// stringPtrOf 取字符串指针的值，空指针返回空串
func stringPtrOf(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// comboTaskStatus 取任务当前状态
func comboTaskStatus(env *e2eTestEnv, taskID string) string {
	env.t.Helper()
	row := env.taskByID(taskID)
	require.NotNil(env.t, row, "任务 %s 应存在", taskID)
	return row.Status
}

// comboActor 构造 e2e 租户下的操作人身份
func comboActor(userID string) service.Actor {
	return service.Actor{UserID: userID, UserName: userID, TenantID: e2eTenantID}
}
