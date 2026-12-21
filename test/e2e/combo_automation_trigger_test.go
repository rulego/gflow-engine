package e2e

import (
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"
)

// recordingChainExecutor 记录 automation 节点触发的目标链，AI 同步调用走默认通过
type recordingChainExecutor struct {
	comboAIExecutor
	mu         sync.Mutex
	executions []string
}

func (f *recordingChainExecutor) Execute(chainId string, msg types.RuleMsg) error {
	f.mu.Lock()
	f.executions = append(f.executions, chainId)
	f.mu.Unlock()
	return nil
}

func (f *recordingChainExecutor) executedChains() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.executions...)
}

// comboAutomation 构造 automation 节点：userTask 通过后非阻塞触发目标规则链
func comboAutomation(id, targetId string) map[string]interface{} {
	return map[string]interface{}{
		"id":            id,
		"type":          "automation",
		"name":          "自动化-" + id,
		"configuration": map[string]interface{}{"targetId": targetId},
	}
}

// TestE2E_Combo_AutomationNode_TriggersAfterApproval 验证 userTask 通过后 automation
// 节点触发目标链：fire-and-forget 不阻塞后续审批节点，触发一次不重复。
func TestE2E_Combo_AutomationNode_TriggersAfterApproval(t *testing.T) {
	env := newE2EEnv(t)
	exec := &recordingChainExecutor{}
	components.SetAutomationExecutor(exec)
	t.Cleanup(func() { components.SetAutomationExecutor(nil) })

	key := "combo_auto_trigger"
	comboDeploy(env, key, comboLinearDef(key, []map[string]interface{}{
		comboUserTask("node_a", []string{"combo_u_a"}, nil),
		comboAutomation("auto_node", "chain_target_x"),
		comboUserTask("node_b", []string{"combo_u_b"}, nil),
	}, nil))

	inst := env.startInstance(key, "combo_starter")
	comboWaitTasks(env, inst, "combo_u_a", 1)
	env.approveAs(env.activeTasksFor(inst, "combo_u_a")[0].ID, "combo_u_a", "同意")

	// automation 是非阻塞触发：node_b 的任务与目标链触发都应发生
	b := comboWaitTasks(env, inst, "combo_u_b", 1)
	require.Eventually(t, func() bool {
		for _, c := range exec.executedChains() {
			if c == "chain_target_x" {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "node_a 通过后 automation 节点应触发目标链,实际触发: %v", exec.executedChains())

	env.approveAs(b[0].ID, "combo_u_b", "同意")
	comboWaitStatus(env, inst, string(enums.InstanceStatusCompleted))
	require.ElementsMatch(t, []string{"chain_target_x"}, exec.executedChains(), "目标链只应触发一次")
}
