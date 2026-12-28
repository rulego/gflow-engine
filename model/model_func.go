/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package model

import (
	"encoding/json"
	"fmt"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/rulego/api/types"
)

// processDefinitionEnvelope 是前端流程设计器保存时输出的
// DefinitionJSON 包裹结构，形如：
//
//	{
//	  "form": {...},
//	  "flow": {...},
//	  "ruleChain": {"id":..., "name":..., "root":..., "debugMode":..., "additionalInfo":...},
//	  "metadata": {"firstNodeIndex":0, "nodes":[...], "connections":[...]}
//	}
//
// 注意：envelope 中的 "ruleChain" 字段值是 RuleChainBaseInfo（id/name/root 等），
// 不是嵌套的完整 types.RuleChain。本结构把它解构后重新组装成 types.RuleChain。
type processDefinitionEnvelope struct {
	Form      json.RawMessage          `json:"form,omitempty"`
	Flow      json.RawMessage          `json:"flow,omitempty"`
	RuleChain *types.RuleChainBaseInfo `json:"ruleChain,omitempty"`
	Metadata  *types.RuleMetadata      `json:"metadata,omitempty"`
}

// ToRuleChain 将流程定义 JSON 转换为 rulego 规则链
// 支持两种 DefinitionJSON 格式：
//  1. 设计器 envelope（顶层 form/flow/ruleChain/metadata 四键）
//  2. 扁平 types.RuleChain（顶层有 ruleChain + metadata 键，与 envelope 无法区分时按此格式解析）
func (p *WfProcess) ToRuleChain() (*types.RuleChain, error) {
	raw := []byte(p.DefinitionJSON)
	if len(raw) == 0 {
		return nil, fmt.Errorf("definition json is empty")
	}

	// 先尝试 envelope 解析
	var env processDefinitionEnvelope
	if err := json.Unmarshal(raw, &env); err == nil {
		// 检测到 envelope：env.RuleChain 或 env.Metadata 至少有一个非空
		if env.RuleChain != nil || env.Metadata != nil {
			chain := &types.RuleChain{}
			if env.RuleChain != nil {
				chain.RuleChain = *env.RuleChain
			}
			if env.Metadata != nil {
				chain.Metadata = *env.Metadata
			}
			// 把 form/flow 等设计器扩展信息塞进 AdditionalInfo，便于后续读取
			if chain.RuleChain.AdditionalInfo == nil {
				chain.RuleChain.AdditionalInfo = map[string]interface{}{}
			}
			if len(env.Form) > 0 {
				var formVal interface{}
				if json.Unmarshal(env.Form, &formVal) == nil {
					chain.RuleChain.AdditionalInfo["form"] = formVal
				}
			}
			if len(env.Flow) > 0 {
				var flowVal interface{}
				if json.Unmarshal(env.Flow, &flowVal) == nil {
					chain.RuleChain.AdditionalInfo["flow"] = flowVal
				}
			}
			return chain, nil
		}
	}

	// 兜底：按扁平 types.RuleChain 解析（顶层有 ruleChain + metadata 字段）
	var ruleChain types.RuleChain
	err := json.Unmarshal(raw, &ruleChain)
	return &ruleChain, err
}

// GetVariablesAsMap 将任务的 variables JSON 解析为 map；未设置或解析失败时返回 nil。
func (t *WfTask) GetVariablesAsMap() map[string]interface{} {
	if t.Variables != nil && *t.Variables != "" {
		var variables map[string]interface{}
		if err := json.Unmarshal([]byte(*t.Variables), &variables); err != nil {
			return nil
		}
		return variables
	}
	return nil
}

// EnsureEndNode 为缺少 end 节点的 DSL 自动补一个 end 节点，并把所有"无出边"的
// 非 end 节点连到它。
//
// 动机：引擎只在 end 节点触发 CompleteProcessInstance（create_task_aspect.go 的
// After 钩子判断 NodeTypeEnd）。DSL 若缺少 end 节点（如外部导入或手工编排的 DSL），
// 最后一个任务节点执行完链就"静默走完"，实例永远停在 active（无任务可办、无终点）。
//
// 本方法在部署/创建时对 DefinitionJSON 做一次性补全：
//  1. 全图无任何 type=="end" 节点时，追加 {id:"node_end", type:"end", name:"结束"}；
//  2. 找出所有未出现在任何 connection.fromId 中的非 end 节点（"悬垂尾节点"），
//     各补一条 {from→end, type:"Success"} 连接——树形模型的链尾/分支尾天然无出边。
//
// 已有 end 节点的 DSL 不动（尊重手工编排）。解析失败不阻断（返回原样）。
// 与 EnsureSwitchDefaultEdges 的顺序：先本方法后它——非穷尽网关的 Default 兜底边
// 才能找到新追加的 end 节点。
func (p *WfProcess) EnsureEndNode() {
	p.ensureEndNodeWithDetails()
}

// ensureEndNodeWithDetails 同 EnsureEndNode 并返回补入的 end 节点 ID 与被连接的
// 悬垂尾节点列表（未补入时返回空）。供结构化 issue 归一化（NormalizeWithIssues）使用。
func (p *WfProcess) ensureEndNodeWithDetails() (string, []string) {
	if p.DefinitionJSON == "" {
		return "", nil
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(p.DefinitionJSON), &doc); err != nil {
		return "", nil
	}
	meta, ok := doc["metadata"].(map[string]interface{})
	if !ok {
		return "", nil
	}
	nodes, ok := meta["nodes"].([]interface{})
	if !ok || len(nodes) == 0 {
		return "", nil
	}
	conns, _ := meta["connections"].([]interface{})

	hasSource := map[string]bool{} // 出现在某条 connection.fromId 的节点
	hasEnd := false
	for _, n := range nodes {
		if m, ok := n.(map[string]interface{}); ok {
			if t, _ := m["type"].(string); t == constants.NodeTypeEnd {
				hasEnd = true
			}
		}
	}
	for _, c := range conns {
		if m, ok := c.(map[string]interface{}); ok {
			if from, _ := m["fromId"].(string); from != "" {
				hasSource[from] = true
			}
		}
	}
	if hasEnd {
		return "", nil
	}

	const endNodeID = "node_end"
	endNode := map[string]interface{}{
		"id":   endNodeID,
		"type": constants.NodeTypeEnd,
		"name": "结束",
	}
	// 追加 end 节点；同 id 已被其它类型节点占用时换后缀避免冲突
	for i := 0; ; i++ {
		id := endNodeID
		if i > 0 {
			id = fmt.Sprintf("%s_%d", endNodeID, i)
		}
		endNode["id"] = id
		dup := false
		for _, n := range nodes {
			if m, ok := n.(map[string]interface{}); ok {
				if nid, _ := m["id"].(string); nid == id {
					dup = true
					break
				}
			}
		}
		if !dup {
			break
		}
	}
	addedID := fmt.Sprintf("%v", endNode["id"])
	nodes = append(nodes, endNode)

	// 所有"无出边"的非 end 节点连到 end
	var connected []string
	for _, n := range nodes {
		m, ok := n.(map[string]interface{})
		if !ok {
			continue
		}
		id, _ := m["id"].(string)
		if id == "" || id == endNode["id"] || hasSource[id] {
			continue
		}
		conns = append(conns, map[string]interface{}{
			"fromId": id, "toId": endNode["id"], "type": "Success",
		})
		connected = append(connected, id)
	}

	meta["nodes"] = nodes
	meta["connections"] = conns
	if b, err := json.Marshal(doc); err == nil {
		p.DefinitionJSON = string(b)
	}
	return addedID, connected
}

// NormalizeWithIssues 执行部署期定义归一化（补 end 节点 + 补条件分支 Default 兜底边）
// 并返回结构化 issue 列表（code + params，见 types/dto/definition_issue.go）。
// 旧方法 EnsureEndNode/EnsureSwitchDefaultEdges 保持不变；中文告警日志由部署方兼容保留。
func (p *WfProcess) NormalizeWithIssues() []dto.DefinitionIssue {
	if p == nil {
		return nil
	}
	var issues []dto.DefinitionIssue
	if addedID, connected := p.ensureEndNodeWithDetails(); addedID != "" {
		issues = append(issues, dto.DefinitionIssue{
			Code: dto.DefinitionIssueAutoAddedEndNode,
			Params: map[string]any{
				"nodeId": addedID,
				"nodes":  connected,
				"count":  len(connected),
			},
			Message: "end node auto-added and dangling nodes connected",
		})
	}
	for _, gap := range p.EnsureSwitchDefaultEdges() {
		issues = append(issues, dto.DefinitionIssue{
			Code: dto.DefinitionIssueAutoAddedSwitchDefault,
			Params: map[string]any{
				"nodeId":   gap.NodeID,
				"nodeName": gap.NodeName,
				"nodeType": gap.NodeType,
			},
			Message: "default branch auto-added to end node",
		})
	}
	return issues
}

// rulego 的 switch/inclusive 节点无 case 匹配时都会发 Default 关系(switch_node.go/inclusive_node.go)，
// 若 DSL 未布 Default 出边，TellNext 找不到目标→DoOnEnd 静默结束分支→实例停留在 active
// 且无任何待办任务（运行期无法恢复，必须在部署期兜底）。
//
// 本方法在部署/创建时对 DefinitionJSON 做一次性补全：每个 switch/jsSwitch/msgTypeSwitch/inclusive 若无
// Default 出边，补一条 {from→end, type:"Default"}(BPMN default-flow 语义：无 case 命中走 default→完成)。
// 已有 Default 边不动；找不到 end 节点则跳过。解析失败不阻断(返回原样)。
//
// 返回被自动补边的节点列表（按节点在 DSL 里的出现顺序），供部署方提示
// 「条件全不命中时实例会直接完结」这一后果；没有补边时返回 nil。
func (p *WfProcess) EnsureSwitchDefaultEdges() []SwitchDefaultGap {
	if p.DefinitionJSON == "" {
		return nil
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(p.DefinitionJSON), &doc); err != nil {
		return nil
	}
	meta, ok := doc["metadata"].(map[string]interface{})
	if !ok {
		return nil
	}
	nodes, ok := meta["nodes"].([]interface{})
	if !ok {
		return nil
	}
	conns, _ := meta["connections"].([]interface{})

	var endIds []string
	haveDefault := map[string]bool{}
	var gaps []SwitchDefaultGap
	for _, n := range nodes {
		m, ok := n.(map[string]interface{})
		if !ok {
			continue
		}
		id, _ := m["id"].(string)
		typ, _ := m["type"].(string)
		switch typ {
		case constants.NodeTypeSwitch, constants.NodeTypeJsSwitch, constants.NodeTypeMsgTypeSwitch, constants.NodeTypeInclusive:
			gaps = append(gaps, SwitchDefaultGap{NodeID: id, NodeName: nodeName(m), NodeType: typ})
		}
		if typ == constants.NodeTypeEnd {
			endIds = append(endIds, id)
		}
	}
	for _, c := range conns {
		m, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if t, _ := m["type"].(string); t == "Default" {
			if from, _ := m["fromId"].(string); from != "" {
				haveDefault[from] = true
			}
		}
	}
	if len(endIds) == 0 {
		return nil
	}
	target := endIds[len(endIds)-1]
	changed := false
	patched := make([]SwitchDefaultGap, 0, len(gaps))
	for _, gap := range gaps {
		if gap.NodeID == "" || haveDefault[gap.NodeID] {
			continue
		}
		conns = append(conns, map[string]interface{}{
			"fromId": gap.NodeID, "toId": target, "type": "Default",
		})
		patched = append(patched, gap)
		changed = true
	}
	if !changed {
		return nil
	}
	meta["connections"] = conns
	if b, err := json.Marshal(doc); err == nil {
		p.DefinitionJSON = string(b)
	}
	return patched
}

// nodeName 取节点显示名；缺省回退节点 id。
func nodeName(m map[string]interface{}) string {
	if name, _ := m["name"].(string); name != "" {
		return name
	}
	id, _ := m["id"].(string)
	return id
}

// SwitchDefaultGap 缺 Default 出边的分支节点。部署/装载期会被自动补一条
// 默认分支直达结束节点，宿主可据此在部署入口向部署方输出提示。
type SwitchDefaultGap struct {
	NodeID   string `json:"nodeId"`   // 节点 id
	NodeName string `json:"nodeName"` // 节点显示名（缺省时回退为节点 id）
	NodeType string `json:"nodeType"` // 节点类型（switch/jsSwitch/msgTypeSwitch/inclusive）
}

// Warning 单个节点的提示文案（与部署期 WARN 同一文案）：说明补成了什么、
// 条件全不命中时的后果、以及希望继续流转时该怎么办。
func (g SwitchDefaultGap) Warning() string {
	return fmt.Sprintf("条件分支节点「%s」（类型 %s）未配置默认分支，系统已自动补一条指向结束节点的默认分支：该节点所有条件都不满足时流程将直接结束，不再产生后续审批任务；如需继续流转，请在流程设计中为该节点显式配置默认分支。", g.NodeName, g.NodeType)
}

// ScanSwitchDefaultGaps 列出定义里缺 Default 出边的分支节点（补边前口径，
// 与 EnsureSwitchDefaultEdges 判定完全一致：四类分支节点、只看顶层
// metadata.connections、出边 type=="Default" 且 fromId 匹配）。宿主可在部署
// 入口对补边前的定义调用本函数，把返回的逐条 Warning 提示给部署方。
// 解析失败或无缺口时返回空切片。
//
// 与 EnsureSwitchDefaultEdges 不同，本函数不要求定义里已有 end 节点：两条真实
// 路径（部署归一、装载归一）都是 EnsureEndNode 先行，缺口最终一定会被补成
// Default→end，文案统一按「已自动补成默认分支直达结束」表述即自洽。
func ScanSwitchDefaultGaps(definitionJSON string) []SwitchDefaultGap {
	gaps := []SwitchDefaultGap{}
	if definitionJSON == "" {
		return gaps
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(definitionJSON), &doc); err != nil {
		return gaps
	}
	meta, ok := doc["metadata"].(map[string]interface{})
	if !ok {
		return gaps
	}
	nodes, ok := meta["nodes"].([]interface{})
	if !ok {
		return gaps
	}
	conns, _ := meta["connections"].([]interface{})

	haveDefault := map[string]bool{}
	for _, c := range conns {
		m, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if t, _ := m["type"].(string); t == "Default" {
			if from, _ := m["fromId"].(string); from != "" {
				haveDefault[from] = true
			}
		}
	}
	for _, n := range nodes {
		m, ok := n.(map[string]interface{})
		if !ok {
			continue
		}
		typ, _ := m["type"].(string)
		switch typ {
		case constants.NodeTypeSwitch, constants.NodeTypeJsSwitch, constants.NodeTypeMsgTypeSwitch, constants.NodeTypeInclusive:
		default:
			continue
		}
		id, _ := m["id"].(string)
		if id == "" || haveDefault[id] {
			continue
		}
		gaps = append(gaps, SwitchDefaultGap{NodeID: id, NodeName: nodeName(m), NodeType: typ})
	}
	return gaps
}
