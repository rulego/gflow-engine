package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rulego/gflow-engine/model"
)

// 流程类型取值：wf_process.process_type 与 DSL additionalInfo.processType。
const (
	ProcessTypeMain = "main"
	ProcessTypeSub  = "sub"
)

// ProcessTypeFromDSL 取 DSL ruleChain.additionalInfo.processType；缺失/非法按 main。
func ProcessTypeFromDSL(def string) string {
	if def == "" {
		return ProcessTypeMain
	}
	var doc struct {
		RuleChain struct {
			AdditionalInfo struct {
				ProcessType string `json:"processType"`
			} `json:"additionalInfo"`
		} `json:"ruleChain"`
	}
	if json.Unmarshal([]byte(def), &doc) != nil {
		return ProcessTypeMain
	}
	if doc.RuleChain.AdditionalInfo.ProcessType == ProcessTypeSub {
		return ProcessTypeSub
	}
	return ProcessTypeMain
}

// IsSubProcess 定义是否为子流程：只认显式声明（列或 DSL 写了 sub）。
//
// 子流程身份由流程属主在创建/发布时标记，不由别人引用决定：任何有流程设计
// 权限的人把子流程节点指向一个普通审批流，不能让它对所有人消失、不能单独
// 发起。所以不做「被引用即子流程」的推断。
func IsSubProcess(p *model.WfProcess) bool {
	if p == nil {
		return false
	}
	return p.ProcessType == ProcessTypeSub || ProcessTypeFromDSL(p.DefinitionJSON) == ProcessTypeSub
}

// SubProcessReferencedKeys 返回 defs 里被 subProcess 节点 targetId 引用的流程键集合
// （排除自引用）。只用于存量「主流程引用主流程」的提示，不参与子流程判定。
func SubProcessReferencedKeys(defs []*model.WfProcess) map[string]bool {
	refs := make(map[string]bool)
	for _, p := range defs {
		if p == nil || p.ProcessKey == "" {
			continue
		}
		for _, n := range subProcessNodeDefs(p.DefinitionJSON) {
			if n.Target != "" && n.Target != p.ProcessKey {
				refs[n.Target] = true
			}
		}
	}
	return refs
}

// checkStandaloneSubProcessStart 独立发起拦截：声明为 sub 的流程只能由主流程的
// subProcess 节点触发（ErrValidation）。内部子实例走 StartSubProcessInstance →
// prepareInstanceStart，不经过这里。
func (s *RuntimeServiceImpl) checkStandaloneSubProcessStart(_ context.Context, def *model.WfProcess) error {
	if !IsSubProcess(def) {
		return nil
	}
	name := def.Name
	if name == "" {
		name = def.ProcessKey
	}
	return fmt.Errorf("流程「%s」是子流程，只能由主流程的子流程节点触发，不能单独发起: %w", name, ErrValidation)
}

// SubProcessTargetIssue subProcess 节点目标的一处问题。两类都只做发布后提醒、不拦
// 部署：目标不存在可能只是父流程先于子流程发布（导入顺序常见），运行期
// ResolveSubProcessTarget 找不到目标时节点按 Failure 边处理；目标类型不是子流程是
// 存量「主流程引用主流程」的常见形态，新流程由设计器候选列表收窄来约束。
type SubProcessTargetIssue struct {
	NodeID  string `json:"nodeId"`
	Target  string `json:"target"`
	Exists  bool   `json:"exists"`
	IsSub   bool   `json:"isSub"`
	Warning string `json:"-"`
}

// InspectSubProcessTargets 核对 definition 里每个 subProcess 节点的目标。
// targetType 按 processKey 给出目标 active 版本的类型（main / sub，不存在为空串）。
func InspectSubProcessTargets(definition string, targetType map[string]string) []SubProcessTargetIssue {
	if targetType == nil {
		targetType = map[string]string{}
	}
	var issues []SubProcessTargetIssue
	for _, n := range subProcessNodeDefs(definition) {
		iss := SubProcessTargetIssue{NodeID: n.ID, Target: n.Target}
		switch {
		case strings.TrimSpace(n.Target) == "":
			iss.Warning = "子流程节点「" + n.ID + "」未选择目标流程"
		case targetType[n.Target] == "":
			iss.Exists = false
			iss.Warning = fmt.Sprintf("子流程节点「%s」的目标流程「%s」尚未发布，运行到此节点时请确保该流程已启用", n.ID, n.Target)
		case targetType[n.Target] != ProcessTypeSub:
			iss.Exists, iss.IsSub = true, false
			iss.Warning = fmt.Sprintf("子流程节点「%s」引用的「%s」是主流程类型，建议在流程管理里把它标记为子流程，否则它也可以被单独发起", n.ID, n.Target)
		default:
			continue
		}
		issues = append(issues, iss)
	}
	return issues
}
