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

package components

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/utils/maps"
)

// ApproverConfig 审批人配置，按 Type 消费对应字段。
type ApproverConfig struct {
	// Type 审批人类型：user（指定成员）/role（指定角色，产生待认领任务须经身份服务展开）/
	// dept（指定部门，产生待认领任务）/manager（部门负责人，配合 Levels 取第 N 级、
	// 配合 Scope 指定范围：primary 缺省/一级部门/指定部门）/directManager（直属上级，
	// 按人员资料直属上级链取第 N 级）/initiatorSelect（发起人自选，Expression 为审批人
	// 表达式模板）/initiatorSelf（发起人自己）/multiLevelManager（连续多级部门负责人，
	// Levels<0 表示直到最上层）/multiLevelDirectManager（连续多级直属上级）
	Type       string   `json:"type"`
	UserIds    []string `json:"userIds"`
	RoleIds    []string `json:"roleIds"`
	DeptIds    []string `json:"deptIds"`
	Levels     int      `json:"levels"`
	Expression string   `json:"expression"`
	// Scope 部门负责人（manager）解析范围：primary（缺省，从主部门沿部门树向上取第一个
	// 非本人且启用的负责人）/firstLevel（主部门所在一级部门即顶层部门负责人）/
	// specified（DeptIds 分别取部门负责人）。其它类型忽略。
	Scope string `json:"scope"`
}

// VoteRule 票签通过阈值（approveMode=vote 专用）。
type VoteRule struct {
	// Type 阈值类型：majority（过半）/percent（按百分比）/count（固定票数）
	Type string `json:"type"`
	// Value percent 取 1~100；count 为票数；majority 不消费
	Value float64 `json:"value"`
}

// RejectConfig 驳回配置。
type RejectConfig struct {
	// Strategy 驳回策略：terminate（终止实例，缺省）/toStarter（跳回开始节点）/
	// toPrev（跳到上一个 userTask 节点）/toNode（跳到 Target 指定节点，
	// Target 必须是链中存在的节点 ID，部署期校验）。
	// 运行期跳转失败时按节点 Reject/Failure 出边兜底，均无则终止。
	Strategy string `json:"strategy"`
	// Target toNode 策略的目标节点 ID
	Target string `json:"target"`
}

// Normalize 归一化 userTask 配置：空缺省值落定。枚举值均为大小写敏感的
// 精确取值（camelCase），这里不做大小写改写。
func (c *UserTaskNodeConfiguration) Normalize() {
	c.ApproveMode = strings.TrimSpace(c.ApproveMode)
	if c.ApproveMode == "" {
		c.ApproveMode = string(enums.ApprovalTypeSingle)
	}
	c.Approver.Type = strings.TrimSpace(c.Approver.Type)
	c.SelfApproval = strings.TrimSpace(c.SelfApproval)
	if c.SelfApproval == "" {
		c.SelfApproval = string(enums.SelfApprovalTypeNone)
	}
	c.Reject.Strategy = strings.TrimSpace(c.Reject.Strategy)
	if c.Reject.Strategy == "" {
		c.Reject.Strategy = RejectStrategyTerminate
	}
	c.EmptyApproverPolicy = strings.TrimSpace(c.EmptyApproverPolicy)
	if c.EmptyApproverPolicy == "" {
		c.EmptyApproverPolicy = EmptyApproverPolicyTenantAdmin
	}
	// vote 未配阈值时按过半处理
	if enums.ApprovalType(c.ApproveMode) == enums.ApprovalTypeVote && c.VoteRule == nil {
		c.VoteRule = &VoteRule{Type: string(enums.CountersignTypeMajority)}
	}
	// 层级类缺省取第 1 级；multiLevelManager / multiLevelDirectManager 的负值（审到最上层）保留
	switch enums.CandidateType(c.Approver.Type) {
	case enums.CandidateTypeDeptManager, enums.CandidateTypeDirectManager,
		enums.CandidateTypeMultiLevelManager, enums.CandidateTypeMultiLevelDirectManager:
		if c.Approver.Levels == 0 {
			c.Approver.Levels = 1
		}
	}
	c.Approver.Scope = strings.TrimSpace(c.Approver.Scope)
}

// approvalRuleJSON 生成落库到 wf_task.approval_rule 的规则串：
// 票签为 voteRule 的 JSON（复用会签阈值判定），其余模式为空（service 层按各模式缺省判定）。
func (c *UserTaskNodeConfiguration) approvalRuleJSON() string {
	if enums.ApprovalType(c.ApproveMode) != enums.ApprovalTypeVote || c.VoteRule == nil {
		return ""
	}
	b, err := json.Marshal(c.VoteRule)
	if err != nil {
		return ""
	}
	return string(b)
}

// Validate 校验 userTask 配置，返回问题列表（空=通过）。部署期调用，
// 把配置错误拦在写入前而不是运行期。
func (c *UserTaskNodeConfiguration) Validate() []string {
	var issues []string
	add := func(format string, args ...interface{}) {
		issues = append(issues, fmt.Sprintf(format, args...))
	}

	// 审批人类型校验走解析策略注册表：内置类型与宿主注册的自定义类型同源，
	// 未注册的类型在此拦截为不支持。
	if r := LookupApproverResolver(enums.CandidateType(c.Approver.Type)); r != nil {
		issues = append(issues, r.Validate(&c.Approver)...)
	} else {
		add("approver.type %q is not supported", c.Approver.Type)
	}

	if !enums.IsValidUserTaskApprovalType(enums.ApprovalType(c.ApproveMode)) {
		add("approveMode %q is not supported", c.ApproveMode)
	}
	if c.VoteRule != nil {
		if enums.ApprovalType(c.ApproveMode) != enums.ApprovalTypeVote {
			add("voteRule only applies to approveMode=vote")
		} else {
			switch enums.CountersignType(c.VoteRule.Type) {
			case enums.CountersignTypeMajority:
			case enums.CountersignTypePercent:
				if c.VoteRule.Value <= 0 || c.VoteRule.Value > 100 {
					add("voteRule.value %v out of range for percent (must be > 0 and <= 100)", c.VoteRule.Value)
				}
			case enums.CountersignTypeCount:
				if c.VoteRule.Value < 1 {
					add("voteRule.value %v out of range for count", c.VoteRule.Value)
				} else if enums.CandidateType(c.Approver.Type) == enums.CandidateTypeUser {
					// 静态成员数不足时部署期拦下；动态类型人数未知，由运行时按总票数收敛。
					if required, count := int(c.VoteRule.Value), len(dedupeIDs(nonEmptyIDs(c.Approver.UserIds))); required > count {
						add("voteRule.value %d exceeds approver.userIds count %d", required, count)
					}
				}
			default:
				add("voteRule.type %q is not supported", c.VoteRule.Type)
			}
		}
	}

	if !enums.IsValidSelfApprovalType(enums.SelfApprovalType(c.SelfApproval)) {
		add("selfApproval %q is not supported", c.SelfApproval)
	} else if enums.CandidateType(c.Approver.Type) == enums.CandidateTypeInitiatorSelf &&
		enums.SelfApprovalType(c.SelfApproval) == enums.SelfApprovalTypeSkip {
		add("approver.type=initiatorSelf with selfApproval=skip leaves no assignee")
	}

	issues = append(issues, validateTimeoutPolicy(c.Timeout)...)

	if !isValidUserTaskRejectStrategy(c.Reject.Strategy) {
		add("reject.strategy %q is not supported", c.Reject.Strategy)
	}
	if c.Reject.Strategy == RejectStrategyToNode && strings.TrimSpace(c.Reject.Target) == "" {
		add("reject.target is required for reject.strategy=toNode")
	}

	if !isValidEmptyApproverPolicy(c.EmptyApproverPolicy) {
		add("emptyApproverPolicy %q is not supported", c.EmptyApproverPolicy)
	}
	return issues
}

// validateTimeoutPolicy 校验超时策略：时长为正且不超上限，动作为内置动作或已注册的
// 自定义动作；提醒调度三键校验格式与互斥。userTask 与 waitTask 共用。
func validateTimeoutPolicy(p *TimeoutPolicy) []string {
	if p == nil {
		return nil
	}
	var issues []string
	switch {
	case p.DueInMinutes <= 0:
		issues = append(issues, "timeout.dueInMinutes must be positive")
	case p.DueInMinutes > TimeoutDueInMinutesMax:
		issues = append(issues, fmt.Sprintf("timeout.dueInMinutes must not exceed %d", TimeoutDueInMinutesMax))
	}
	switch p.Action {
	case "", TimeoutActionRemind, TimeoutActionAutoApprove, TimeoutActionAutoReject:
	default:
		if !service.IsTimeoutActionRegistered(p.Action) {
			issues = append(issues, fmt.Sprintf("timeout.action %q is not supported", p.Action))
		}
	}
	issues = append(issues, validateTimeoutRemindSchedule(p)...)
	return issues
}

// validateTimeoutRemindSchedule 提醒调度三键（提前量/每日定点/重复间隔）：
// 提前量不越扫描窗口上限、不小于等于超时时长；每日定点严格 HH:mm；重复间隔
// 只认正整数+单位；提前量与每日定点互斥，不留运行期歧义。
func validateTimeoutRemindSchedule(p *TimeoutPolicy) []string {
	var issues []string
	if p.RemindLeadMinutes < 0 {
		issues = append(issues, "timeout.remindLeadMinutes must not be negative")
	} else if p.RemindLeadMinutes > TimeoutRemindLeadMax {
		issues = append(issues, fmt.Sprintf("timeout.remindLeadMinutes must not exceed %d", TimeoutRemindLeadMax))
	}
	if p.RemindLeadMinutes > 0 && p.DueInMinutes > 0 && p.RemindLeadMinutes >= p.DueInMinutes {
		issues = append(issues, "timeout.remindLeadMinutes must be less than timeout.dueInMinutes")
	}
	if p.RemindDailyAt != "" && !service.ValidRemindDailyAt(p.RemindDailyAt) {
		issues = append(issues, fmt.Sprintf("timeout.remindDailyAt %q must be HH:mm (00:00-23:59)", p.RemindDailyAt))
	}
	if p.RemindRepeat != "" {
		if _, ok := service.ParseRemindRepeat(p.RemindRepeat); !ok {
			issues = append(issues, fmt.Sprintf("timeout.remindRepeat %q must be a positive integer followed by s/m/h/d", p.RemindRepeat))
		}
	}
	if p.RemindLeadMinutes > 0 && p.RemindDailyAt != "" {
		issues = append(issues, "timeout.remindLeadMinutes and timeout.remindDailyAt are mutually exclusive; keep one")
	}
	return issues
}

// validateUserTaskNodeConfig 供部署期校验入口调用的 map 形态包装。
// nodeID 与 graph 用于 reject.target 等跨节点引用校验（graph 为 nil 时仅做本节点校验）。
func validateUserTaskNodeConfig(cfg map[string]interface{}, nodeID string, graph *service.ChainGraph) []string {
	var c UserTaskNodeConfiguration
	if err := maps.Map2Struct(cfg, &c); err != nil {
		return []string{"configuration parse: " + err.Error()}
	}
	c.Normalize()
	issues := c.Validate()
	if c.Reject.Strategy == RejectStrategyToStarter {
		// toStarter 语义是整条链从头重走：链首下游只要出现并行网关，
		// 重启就会向分支重复派发或重复投喂汇合点，部署期直接拦截。
		if chainStartRestartForked(graph) {
			issues = append(issues, "reject.strategy=toStarter restarts the chain whose downstream crosses fork/join/inclusive; cross-branch rollback is not supported")
		}
	} else if target, ok := rejectRollbackTarget(graph, nodeID, &c); ok {
		if !graph.HasNode(target) {
			issues = append(issues, fmt.Sprintf("reject.target %q not found in chain nodes", target))
		} else if !graph.UpstreamReachable(nodeID, target) {
			// 回退目标必须是拓扑上游节点：指向下游会跳过未审节点，指向并行分支
			// 则与本节点没有先后关系。运行期还要求目标在本实例已执行过（链首
			// startTask 走退回发起人语义除外）。
			issues = append(issues, fmt.Sprintf("reject.target %q is not an upstream node of %q; rollback target must be a passed node", target, nodeID))
		} else if graph.RollbackRegionForked(target, nodeID) {
			// 回退路径穿过 fork/inclusive 时各分支会被重复派发任务，穿过 join 时
			// 兄弟分支的消息不再到来、汇合点永久等待。
			issues = append(issues, fmt.Sprintf("rollback path from %q to %q crosses fork/join/inclusive; cross-branch rollback is not supported", target, nodeID))
		}
	}
	return issues
}

// chainStartRestartForked 判断从链首节点重跑整条链是否会经过并行网关。
// graph 缺失或链首未解析时按不经过处理。
func chainStartRestartForked(graph *service.ChainGraph) bool {
	if graph == nil || graph.StartNodeID == "" {
		return false
	}
	visited := map[string]bool{graph.StartNodeID: true}
	queue := []string{graph.StartNodeID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if service.IsParallelGateway(graph.NodeTypes[cur]) {
			return true
		}
		for _, next := range graph.Forward[cur] {
			if !visited[next] {
				visited[next] = true
				queue = append(queue, next)
			}
		}
	}
	return false
}

// rejectRollbackTarget 解析驳回策略的生效回退目标，与运行期跳转同口径：
// toNode 取 reject.target，toPrev 取最近的审批节点（service.PrevUserTaskNodeID）。
// ok=false 表示无需目标校验，运行期对未配置目标、无前驱、graph 缺失都有降级路径。
// toStarter 的链首重跑检查见 chainStartRestartForked。
func rejectRollbackTarget(graph *service.ChainGraph, nodeID string, c *UserTaskNodeConfiguration) (string, bool) {
	if graph == nil {
		return "", false
	}
	switch c.Reject.Strategy {
	case RejectStrategyToNode:
		target := strings.TrimSpace(c.Reject.Target)
		return target, target != ""
	case RejectStrategyToPrev:
		target := service.PrevUserTaskNodeID(graph, nodeID)
		return target, target != ""
	}
	return "", false
}
