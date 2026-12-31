package service

import (
	"context"
	"encoding/json"
	"fmt"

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

// IsDeclaredSubProcess 定义是否显式声明为子流程：列值或 DSL 声明为 sub。
// DSL 回退兼容发布曾丢列值的存量数据。
func IsDeclaredSubProcess(p *model.WfProcess) bool {
	if p == nil {
		return false
	}
	return p.ProcessType == ProcessTypeSub || ProcessTypeFromDSL(p.DefinitionJSON) == ProcessTypeSub
}

// SubProcessReferencedKeys 返回被 subProcess 节点 targetId 引用的流程键集合（排除自引用）。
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

// SubProcessKeySetFromDefs 汇总子流程键：显式声明 + 被其他定义引用。
// 调用方只传 active 定义，父流程停用后引用失效。
func SubProcessKeySetFromDefs(defs []*model.WfProcess) map[string]bool {
	set := SubProcessReferencedKeys(defs)
	for _, p := range defs {
		if p != nil && p.ProcessKey != "" && IsDeclaredSubProcess(p) {
			set[p.ProcessKey] = true
		}
	}
	return set
}

// IsSubProcessDefinition 单条定义是否按子流程对待：显式声明，或流程键命中 subKeys。
// 停用/草稿行不在 active 派生集合里，靠显式声明识别。
func IsSubProcessDefinition(p *model.WfProcess, subKeys map[string]bool) bool {
	if p == nil {
		return false
	}
	if IsDeclaredSubProcess(p) {
		return true
	}
	return p.ProcessKey != "" && subKeys[p.ProcessKey]
}

// checkStandaloneSubProcessStart 独立发起拦截：显式声明或被其他 active 流程引用时
// 拒绝（ErrValidation）。内部子实例走 StartSubProcessInstance，不经过这里。
func (s *RuntimeServiceImpl) checkStandaloneSubProcessStart(ctx context.Context, def *model.WfProcess) error {
	if def == nil {
		return nil
	}
	name := def.Name
	if name == "" {
		name = def.ProcessKey
	}
	if IsDeclaredSubProcess(def) {
		return fmt.Errorf("流程「%s」是子流程，只能由主流程的子流程节点触发，不能单独发起: %w", name, ErrValidation)
	}
	if s.processDAO == nil {
		return nil
	}
	refs, err := s.processDAO.ListActiveWithSubProcessNodes(ctx, def.TenantID, def.ID)
	if err != nil {
		return fmt.Errorf("failed to resolve subProcess references: %w", err)
	}
	if SubProcessReferencedKeys(refs)[def.ProcessKey] {
		return fmt.Errorf("流程「%s」被其他流程作为子流程引用，只能由主流程触发，不能单独发起: %w", name, ErrValidation)
	}
	return nil
}
