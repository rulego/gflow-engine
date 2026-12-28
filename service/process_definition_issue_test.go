package service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func TestNormalizeWithIssues_EndNodeAndSwitchDefault(t *testing.T) {
	def := `{
		"ruleChain": {"id": "rc-d23", "name": "d23"},
		"metadata": {
			"firstNodeIndex": 0,
			"nodes": [
				{"id": "start", "type": "start", "name": "开始"},
				{"id": "app", "type": "userTask", "name": "审批"},
				{"id": "sw", "type": "switch", "name": "条件分支", "configuration": {"cases": []}}
			],
			"connections": [
				{"fromId": "start", "toId": "app", "type": "Success"},
				{"fromId": "app", "toId": "sw", "type": "Success"}
			]
		}
	}`
	p := &model.WfProcess{ProcessKey: "d23", DefinitionJSON: def}
	issues := p.NormalizeWithIssues()
	require.Len(t, issues, 2)

	// issue 1: 自动补 end 节点并连接悬垂尾节点 switch
	require.Equal(t, dto.DefinitionIssueAutoAddedEndNode, issues[0].Code)
	require.Equal(t, "definition.auto_added_end_node", issues[0].Code)
	nodeID, _ := issues[0].Params["nodeId"].(string)
	require.NotEmpty(t, nodeID)
	nodes, _ := issues[0].Params["nodes"].([]string)
	require.Equal(t, []string{"sw"}, nodes)
	require.Equal(t, 1, issues[0].Params["count"])
	require.NotEmpty(t, issues[0].Message)

	// issue 2: 自动补 Default 兜底边
	require.Equal(t, dto.DefinitionIssueAutoAddedSwitchDefault, issues[1].Code)
	require.Equal(t, "definition.auto_added_switch_default", issues[1].Code)
	require.Equal(t, "sw", issues[1].Params["nodeId"])
	require.Equal(t, "条件分支", issues[1].Params["nodeName"])
	require.Equal(t, "switch", issues[1].Params["nodeType"])

	// 定义已被归一化：含 end 节点与 Default 边
	require.Contains(t, p.DefinitionJSON, `"type":"end"`)
	require.Contains(t, p.DefinitionJSON, `"type":"Default"`)

	// JSON tag 契约：code/params/message
	raw, err := json.Marshal(issues[0])
	require.NoError(t, err)
	var obj map[string]any
	require.NoError(t, json.Unmarshal(raw, &obj))
	require.Contains(t, obj, "code")
	require.Contains(t, obj, "params")
	require.Contains(t, obj, "message")

	// 幂等：第二次归一化不再产生 issue，定义不再变化
	normalized := p.DefinitionJSON
	require.Empty(t, p.NormalizeWithIssues())
	require.Equal(t, normalized, p.DefinitionJSON)
}

func TestNormalizeWithIssues_NoIssues(t *testing.T) {
	def := `{
		"ruleChain": {"id": "rc-ok"},
		"metadata": {
			"nodes": [
				{"id": "start", "type": "start"},
				{"id": "sw", "type": "switch", "configuration": {"cases": []}},
				{"id": "end", "type": "end"}
			],
			"connections": [
				{"fromId": "start", "toId": "sw", "type": "Success"},
				{"fromId": "sw", "toId": "end", "type": "Success"},
				{"fromId": "sw", "toId": "end", "type": "Default"}
			]
		}
	}`
	p := &model.WfProcess{DefinitionJSON: def}
	require.Empty(t, p.NormalizeWithIssues())
	require.Equal(t, def, p.DefinitionJSON, "无需归一化时不改定义")
}

func TestNormalizeWithIssues_InvalidJSON(t *testing.T) {
	p := &model.WfProcess{DefinitionJSON: "{not-json"}
	require.Empty(t, p.NormalizeWithIssues())
	require.Equal(t, "{not-json", p.DefinitionJSON)
}

// 旧方法签名/行为保持不变（EnsureEndNode 仍返回 void、EnsureSwitchDefaultEdges 仍返回 gaps）。
func TestLegacyNormalizationMethodsUnchanged(t *testing.T) {
	p := &model.WfProcess{DefinitionJSON: `{
		"metadata": {
			"nodes": [{"id": "sw", "type": "switch"}],
			"connections": []
		}
	}`}
	p.EnsureEndNode()
	require.True(t, strings.Contains(p.DefinitionJSON, `"type":"end"`))
	gaps := p.EnsureSwitchDefaultEdges()
	require.Len(t, gaps, 1)
	require.Equal(t, "sw", gaps[0].NodeID)
	require.Contains(t, gaps[0].Warning(), "默认分支")
}
