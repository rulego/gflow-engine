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
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// handleRejection 处理审批拒绝后的流程走向
//
// 拒绝处理不依赖流程设计器画 Failure 出边（未画该边时消息会丢失，实例永远卡在
// active 状态），而是直接驱动实例状态。
//
// 策略解析（reject.strategy）：
//   - 空字符串 / "terminate"：直接调用 RuntimeService.TerminateProcessInstance（默认）
//   - "toStarter"：退回发起人——给发起人建「待修改」任务，流程停在发起人，
//     发起人修改后重新提交才继续
//   - "toPrev"：调用 ExecuteNext 跳到上一个 userTask 节点
//   - "toNode"：调用 ExecuteNext 跳到 reject.target 指定的节点（目标为开始节点时
//     按 toStarter 处理）
//   - 其他未知值：兜底 terminate，避免实例卡死
//
// 跳转失败时的兜底（rejectEdgeRelation）：若节点定义了 Reject/Failure 出边则按实际
// 命中的关系走 rulego 分支，否则 terminate。
func (n *UserTaskNode) handleRejection(ctx types.RuleContext, msg types.RuleMsg, instanceID string) {
	strategy := strings.TrimSpace(n.Config.Reject.Strategy)
	logrus.Infof("Node %s rejected, strategy=%q, instance=%s", n.GetSelfId(), strategy, instanceID)

	switch strategy {
	case "", RejectStrategyTerminate:
		// 默认策略：终止流程。
		// 仅在真正终止路径触发 rejected 事件，避免后续 jump 回退到 terminate 时误通知。
		n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回")
		terminateInstance(n.RuntimeService, n.GetSelfId(), ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：终止流程")
		return
	case RejectStrategyToStarter:
		if rejectRestartTouchesGateway(nodeGraphFromDefinition(ctx), getStartNodeID(ctx)) {
			n.degradeCrossBranchRejection(ctx, msg, instanceID)
			return
		}
		n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回，回退至发起人")
		n.jumpToStartNode(ctx, msg, instanceID)
		return
	case RejectStrategyToPrev:
		prevNodeID := n.resolvePrevUserTaskNodeID(ctx, instanceID)
		if prevNodeID != "" && n.rejectJumpCrossesParallel(ctx, prevNodeID) {
			n.degradeCrossBranchRejection(ctx, msg, instanceID)
			return
		}
		if prevNodeID == "" {
			logrus.Warnf("cannot find previous approval node for %s, fallback", n.GetSelfId())
			n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：找不到上一个审批节点，降级处理")
			return
		}
		n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回，回退至上一审批节点")
		n.jumpToNode(ctx, msg, instanceID, prevNodeID, false)
		return
	case RejectStrategyToNode:
		if strings.TrimSpace(n.Config.Reject.Target) == "" {
			logrus.Warnf("Node %s reject.strategy=toNode but reject.target empty, fallback", n.GetSelfId())
			n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：未配置 reject.target，降级处理")
			return
		}
		target := strings.TrimSpace(n.Config.Reject.Target)
		if n.rejectJumpCrossesParallel(ctx, target) {
			n.degradeCrossBranchRejection(ctx, msg, instanceID)
			return
		}
		executed, checkErr := n.rejectTargetExecuted(ctx, instanceID, target)
		if checkErr != nil {
			// 校验自身失败不改变驳回去向，照常回跳；读库故障不能升级成终止实例
			logrus.WithError(checkErr).WithField("target", target).Warn("reject target execution check failed, jump anyway")
		} else if !executed {
			logrus.WithFields(logrus.Fields{"node": n.GetSelfId(), "target": target}).Warn("reject target node has not been executed in this instance, fallback")
			n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：跳转目标节点尚未执行，降级处理")
			return
		}
		n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回，回退至指定节点 "+target)
		n.jumpToNode(ctx, msg, instanceID, target, false)
		return
	}

	// 未识别的策略值：兜底 terminate，避免实例卡死
	logrus.Warnf("Node %s has unknown rejectStrategy=%q, terminating as fallback", n.GetSelfId(), strategy)
	n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回")
	terminateInstance(n.RuntimeService, n.GetSelfId(), ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：未识别的驳回策略，默认终止")
}

// rejectTargetExecuted 判断 toNode 目标是否能在当前实例合法回跳：
// 目标是链首 startTask 时按退回发起人处理，无需已完成任务；其余节点必须在
// 当前实例已有已完成任务记录，避免跳进未执行过的条件分支并绕过网关条件。
func (n *UserTaskNode) rejectTargetExecuted(ctx types.RuleContext, instanceID, target string) (bool, error) {
	if target == getStartNodeID(ctx) && nodeTypeOf(ctx, target) == StartTaskNodeType {
		return true, nil
	}
	if n.TaskService == nil {
		return false, fmt.Errorf("task service unavailable")
	}
	query := &dto.TaskQuery{InstanceID: &instanceID, TaskDefKey: target}
	query.Status = []string{string(enums.TaskStatusCompleted)}
	tasks, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()), query)
	if err != nil {
		return false, err
	}
	for _, t := range tasks {
		if t != nil && t.TaskDefKey == target && t.Status == string(enums.TaskStatusCompleted) {
			return true, nil
		}
	}
	return false, nil
}

// fireRejectedEvent 异步触发 rejected 事件；terminate 与 jump 回退路径均派发，
// Reason 区分回退目标，TaskDefKey 定位被驳回的节点。
func (n *UserTaskNode) fireRejectedEvent(ctx types.RuleContext, msg types.RuleMsg, instanceID, reason string) {
	if n.TaskEventListener == nil {
		return
	}
	processID := n.getProcessID(msg)
	tenantID := metaValue(msg, constants.KeyTenantID)
	// 查实例：StartUserID 用于定向通知，流程名/事件后状态随事件携带供通知装配
	var startUserID, processName, instStatus string
	if n.RuntimeService != nil {
		if inst, err := n.RuntimeService.GetProcessInstance(ctx.GetContext(), service.ActorFromCtx(ctx.GetContext()), instanceID); err == nil && inst != nil {
			startUserID = inst.StartUserID
			processName = inst.Name
			instStatus = inst.Status
		}
	}
	// 驳回人：API 驱动经链元数据透传（见 executeNextLocked），取不到再回退
	// 执行 ctx 绑定的 Actor。
	fromUser := operatorFromCtx(ctx.GetContext())
	if fromUser == "" {
		fromUser = msg.GetMetadata().GetValue(constants.KeyOperator)
	}
	// 代审被代人：RuleContext 不携带调用链 ctx，派发器的 ctx 注入在这里取不到，
	// 只能从链元数据回读（代审驳回方向的通知依赖它）
	onBehalfOf := msg.GetMetadata().GetValue(constants.KeyOnBehalfOf)
	// TaskID 尽力回查当前节点任务，任务已归档则留空
	taskDefKey := n.GetSelfId()
	var taskID string
	if n.TaskService != nil {
		if t, err := n.TaskService.GetTaskByDefKey(ctx.GetContext(), instanceID, taskDefKey); err == nil && t != nil {
			taskID = t.ID
		}
	}
	listener := n.TaskEventListener
	evt := service.TaskEvent{
		Type:                service.TaskEventRejected,
		TaskID:              taskID,
		TaskDefKey:          taskDefKey,
		InstanceID:          instanceID,
		ProcessID:           processID,
		TenantID:            tenantID,
		ProcessName:         processName,
		StartUserID:         startUserID,
		InstanceStatusAfter: instStatus,
		TaskName:            n.GetSelfName(),
		FromUser:            fromUser,
		OnBehalfOf:          onBehalfOf,
		Reason:              reason,
		Timestamp:           time.Now(),
	}
	evt.Comment = n.latestRejectComment(ctx, instanceID)
	if startUserID != "" {
		evt.ToUsers = []string{startUserID}
	}
	service.DispatchTaskEvent(listener, evt, ctx.GetContext())
}

// hasRejectEdge 通过 ChainCtx.Definition() 查询当前节点是否有 Reject/Failure 出边，
// 返回实际存在的出边关系类型；都没有时返回空串。
//
// 安全兜底用途：
//   - handleRejection 的默认策略是 terminate，不依赖 Reject 边
//   - 但当 jumpToNode/jumpToStartNode 等运行时跳转失败时，调用本方法检查
//     节点是否定义了 Reject 出边；若存在则走 rulego 自定义分支，
//     让流程设计师有机会自定义错误处理；不存在才降级 terminate
//   - 这样即使 rejectStrategy 配置错误或目标节点丢失，也不会让实例永久卡死
func (n *UserTaskNode) rejectEdgeRelation(ctx types.RuleContext) string {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return ""
	}
	selfID := ctx.GetSelfId()
	for _, conn := range def.Metadata.Connections {
		if conn.FromId == selfID && conn.Type == RelationReject {
			return RelationReject
		}
	}
	for _, conn := range def.Metadata.Connections {
		if conn.FromId == selfID && conn.Type == types.Failure {
			return types.Failure
		}
	}
	return ""
}

// fallbackRejection 跳转失败时的兜底处理：优先走 Reject/Failure 出边，否则 terminate。
// 出边关系必须按实际命中的类型下发——TellNext 只按给定关系找下游节点，
// 只发 Reject 而链上只有 Failure 边时消息会被静默丢弃，实例永久卡在 active。
func (n *UserTaskNode) fallbackRejection(ctx types.RuleContext, msg types.RuleMsg, instanceID, reason string) {
	if relation := n.rejectEdgeRelation(ctx); relation != "" {
		logrus.Warnf("Node %s falling back to %s edge after reject jump failure", n.GetSelfId(), relation)
		ctx.TellNext(msg, relation)
		return
	}
	terminateInstance(n.RuntimeService, n.GetSelfId(), ctx, msg, instanceID, reason)
}

// jumpToStartNode 退回流程开始节点（取 Metadata.FirstNodeIndex 对应的节点作为开始），
// 即退回发起人修改
func (n *UserTaskNode) jumpToStartNode(ctx types.RuleContext, msg types.RuleMsg, instanceID string) {
	if n.RuntimeService == nil {
		logrus.Errorf("RuntimeService not injected, cannot jump to start node for instance %s", instanceID)
		ctx.TellFailure(msg, fmt.Errorf("reject: runtime service unavailable"))
		return
	}
	startNodeID := getStartNodeID(ctx)
	if startNodeID == "" {
		logrus.Errorf("cannot resolve start node id for instance %s, fallback", instanceID)
		n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：开始节点缺失，降级处理")
		return
	}
	n.jumpToNode(ctx, msg, instanceID, startNodeID, true)
}

// jumpToNode 跳到指定节点。toStarter 为退回发起人策略；指定节点策略的目标是
// 发起人节点时同样按退回发起人处理：流程停在发起人的「待修改」任务上，不从头重跑。
// 链首直接是审批节点的流程里，指定该节点仍是普通的跳转重审。
func (n *UserTaskNode) jumpToNode(ctx types.RuleContext, msg types.RuleMsg, instanceID, targetNodeID string, toStarter bool) {
	if n.RuntimeService == nil {
		logrus.Errorf("RuntimeService not injected, cannot jump to %s", targetNodeID)
		ctx.TellFailure(msg, fmt.Errorf("reject: runtime service unavailable"))
		return
	}
	// 目标节点存在性校验：ExecuteNext 对不存在的 startNodeId 静默成功（不报错也不路由），
	// 不拦截则 reject.strategy=toNode 配错目标时实例永久卡死 active。
	if !n.nodeExists(ctx, targetNodeID) {
		logrus.Warnf("reject jump target node %s not found in definition, fallback", targetNodeID)
		n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：跳转目标节点不存在，降级处理")
		return
	}
	if !toStarter {
		toStarter = targetNodeID == getStartNodeID(ctx) && nodeTypeOf(ctx, targetNodeID) == StartTaskNodeType
	}
	// 退回原因取本节点刚被驳回那张任务上的意见，区域清理会把这些任务归档
	reason := ""
	if toStarter {
		reason = n.latestRejectComment(ctx, instanceID)
	}
	n.resetRejectRegion(ctx, instanceID, targetNodeID)
	if toStarter {
		n.returnToStarter(ctx, msg, instanceID, targetNodeID, reason)
		return
	}
	// 回跳带上当前消息变量（即驳回人任务的最新快照）：传 nil 会让 ExecuteNext
	// 落回实例行上的发起初值，重审人看到旧表单，各节点累计的表单修改全部丢失。
	// 净化后下传，防上一轮投票结果残留在重建任务上。
	jumpVars := rejectJumpVars(msg)
	if err := n.RuntimeService.ExecuteNext(ctx.GetContext(), instanceID, targetNodeID, jumpVars); err != nil {
		logrus.Errorf("jump to node %s failed: %v", targetNodeID, err)
		// 跳转失败：优先尝试 Reject/Failure 边（设计师预留的错误分支），找不到才 terminate
		n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：跳转失败，降级处理")
		return
	}
	// 跳转成功后用空 relationType 收尾当前节点，避免触发 Failure 分支重复终止
	ctx.DoOnEnd(msg, nil, "")
}

// resetRejectRegion 驳回回跳前清理重执行区域上一轮的任务与子实例。
func (n *UserTaskNode) resetRejectRegion(ctx types.RuleContext, instanceID, targetNodeID string) {
	// 驳回回跳必须清理参与跳转节点上一轮的任务，否则：
	//  1) 路径上节点重入时 getExistingTasks 返回旧 Completed 任务，立即被判定已完成，
	//     节点被静默自动通过，驳回语义被绕过；
	//  2) 驳回节点自身的 Completed(Rejected) 任务不清理时，流程回流到本节点会再次
	//     触发 handleRejection，形成无限驳回回跳循环。
	// 清理范围是"目标节点到当前节点"的重执行区域（目标+可达自身的 userTask/aiAgent/
	// waitTask；startTask 是 marker）。区域外的并行分支不受影响，清掉仍在办理中的
	// 兄弟分支任务会让汇合点永远凑不齐。
	graph := nodeGraphFromDefinition(ctx)
	if n.TaskService != nil {
		for _, nodeID := range rejectResetNodes(graph, targetNodeID, n.GetSelfId()) {
			if archived, err := n.TaskService.SupersedeNodeTasks(ctx.GetContext(), instanceID, nodeID, "驳回后重新审批"); err != nil {
				// 清理失败不阻断跳转（best-effort），但记录告警便于排查
				logrus.WithError(err).WithField("node", nodeID).
					Warn("SupersedeNodeTasks failed before reject jump; stale tasks may cause silent misjudgment")
			} else if archived > 0 {
				logrus.WithField("node", nodeID).WithField("archived", archived).
					Info("superseded stale tasks before reject jump")
			}
		}
	} else {
		logrus.WithField("targetNode", targetNodeID).
			Warn("TaskService not injected, cannot supersede stale tasks before reject jump")
	}
	// 区域内的子流程节点：上一轮的子实例作废，重走经过时重新启动子流程
	if n.RuntimeService != nil {
		for _, nodeID := range rejectRegionSubProcessNodes(graph, targetNodeID, n.GetSelfId()) {
			if err := n.RuntimeService.VoidSubProcessChildren(ctx.GetContext(), instanceID, nodeID, service.SubProcessVoidReasonReject); err != nil {
				logrus.WithError(err).WithField("node", nodeID).
					Warn("void subProcess children before reject jump failed; stale child may be reused")
			}
		}
	}
}

// latestRejectComment 取本节点最近一张已驳回任务上的审批意见；取不到返回空串。
func (n *UserTaskNode) latestRejectComment(ctx types.RuleContext, instanceID string) string {
	if n.TaskService == nil {
		return ""
	}
	query := &dto.TaskQuery{InstanceID: &instanceID, TaskDefKey: n.GetSelfId()}
	tasks, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()), query)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instanceID).Warn("read reject comment failed; starter resubmit task carries no reason")
		return ""
	}
	var latest *model.WfTask
	for _, t := range tasks {
		if t == nil || t.Status != string(enums.TaskStatusCompleted) || t.EndReason == nil ||
			*t.EndReason != string(enums.ApprovalResultRejected) || t.Comment == nil || *t.Comment == "" {
			continue
		}
		if latest == nil || taskEndedAfter(t, latest) {
			latest = t
		}
	}
	if latest == nil {
		return ""
	}
	return *latest.Comment
}

// taskEndedAfter 按结束时间比较两任务先后；缺结束时间的行排在前。
func taskEndedAfter(a, b *model.WfTask) bool {
	if a.EndedAt == nil {
		return false
	}
	if b.EndedAt == nil {
		return true
	}
	return a.EndedAt.After(*b.EndedAt)
}

// returnToStarter 退回发起人：给发起人建「待修改」任务后结束本节点执行。
// 建任务失败时与跳转失败同口径兜底。
func (n *UserTaskNode) returnToStarter(ctx types.RuleContext, msg types.RuleMsg, instanceID, startNodeID, reason string) {
	deps := starterResubmitDeps{runtime: n.RuntimeService, tasks: n.TaskService, listener: n.TaskEventListener}
	if err := createStarterResubmitTask(ctx, msg, deps, instanceID, startNodeID, rejectJumpVars(msg), reason); err != nil {
		logrus.Errorf("return to starter failed for instance %s: %v", instanceID, err)
		n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：退回发起人失败，降级处理")
		return
	}
	ctx.DoOnEnd(msg, nil, "")
}

// nodeGraph 流程定义的邻接表视图，供重执行区域计算使用。
type nodeGraph struct {
	nodeTypes map[string]string   // nodeID -> node type
	forward   map[string][]string // nodeID -> 下游节点ID
	backward  map[string][]string // nodeID -> 上游节点ID
}

// nodeGraphFromDefinition 把规则链定义转成邻接表。定义缺失时返回 nil。
func nodeGraphFromDefinition(ctx types.RuleContext) *nodeGraph {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return nil
	}
	g := &nodeGraph{
		nodeTypes: make(map[string]string, len(def.Metadata.Nodes)),
		forward:   make(map[string][]string),
		backward:  make(map[string][]string),
	}
	for _, nd := range def.Metadata.Nodes {
		g.nodeTypes[nd.Id] = nd.Type
	}
	for _, conn := range def.Metadata.Connections {
		g.forward[conn.FromId] = append(g.forward[conn.FromId], conn.ToId)
		g.backward[conn.ToId] = append(g.backward[conn.ToId], conn.FromId)
	}
	return g
}

// rejectResetNodes 计算驳回回跳需要清理任务的重执行区域：
// 从 target 正向可达、且能到达 self 的带任务节点（含 target 与 self 自身），
// 即审批节点与 AI 节点——AI 节点名下挂着人工兜底票。
// 区域外节点（如另一条并行分支）不在回流路径上，其任务——尤其是仍在办理中的——
// 必须保持原状，否则汇合点永远凑不齐。
// 环路用 visited 集合防死循环；self 或 target 不在图中时退化为只清理两者自身。
func rejectResetNodes(g *nodeGraph, target, self string) []string {
	return regionNodesOf(g, target, self, resettableNodeType)
}

// rejectRegionSubProcessNodes 重执行区域内的子流程节点。重走会再次经过这些节点，
// 上一轮的子实例要先作废，否则重入时被当作已完成而跳过。
func rejectRegionSubProcessNodes(g *nodeGraph, target, self string) []string {
	return regionNodesOf(g, target, self, func(nodeType string) bool {
		return nodeType == SubProcessNodeType
	})
}

// regionNodesOf 取重执行区域（target 正向可达 ∩ self 反向可达，含两端）内类型命中
// keep 的节点。图缺失、self 或 target 不在图中时，落在两者自身上按类型判定。
func regionNodesOf(g *nodeGraph, target, self string, keep func(nodeType string) bool) []string {
	if g == nil {
		return nil
	}
	reachableFromTarget := bfsSet(g.forward, target)
	reachesSelf := bfsSet(g.backward, self)
	seen := make(map[string]bool)
	out := make([]string, 0, 4)
	add := func(id string) {
		if id == "" || seen[id] || !keep(g.nodeTypes[id]) {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	add(target)
	add(self)
	for id := range reachableFromTarget {
		if reachesSelf[id] {
			add(id)
		}
	}
	return out
}

// resettableNodeType 重走时需要清掉上一轮任务的节点类型：审批节点的旧完成态会让
// 重入被静默判成已办；AI 节点名下的人工兜底票若留着，重入时沿旧的人工结论放行，
// 改过的表单不再经过 AI 与人工复审。
func resettableNodeType(nodeType string) bool {
	// waitTask 的旧 completed 行也必须清：留着会让节点重入时被静默跳过，
	// 无法等待新信号。
	return nodeType == UserTaskNodeType || nodeType == AIAgentNodeType || nodeType == WaitTaskNodeType
}

// rejectJumpCrossesParallel 判断回退目标的重执行区域是否穿过并行网关
// （fork/join/inclusive）。目标为空（toPrev 无前驱等）时按不穿过处理，
// 交由既有降级路径收尾。部署期校验拦截新定义，这里兜底存量定义与
// 绕过校验的写入路径。
func (n *UserTaskNode) rejectJumpCrossesParallel(ctx types.RuleContext, target string) bool {
	return rejectRegionCrossesParallel(nodeGraphFromDefinition(ctx), target, n.GetSelfId())
}

// degradeCrossBranchRejection 跨并行分支回退的降级收尾：不执行跳转，沿节点
// 预留的 Reject/Failure 出边走，否则终止实例。rejected 事件的 Reason 与
// end_reason 均带降级原因，保证通知与审批记录口径一致。
func (n *UserTaskNode) degradeCrossBranchRejection(ctx types.RuleContext, msg types.RuleMsg, instanceID string) {
	logrus.Warnf("Node %s rollback crosses a parallel gateway, degrading", n.GetSelfId())
	n.fireRejectedEvent(ctx, msg, instanceID, "审批驳回，回退路径跨并行分支")
	n.fallbackRejection(ctx, msg, instanceID, constants.EndReasonPrefixRejected+"：回退路径跨并行分支，降级终止")
}

// rejectRegionCrossesParallel 判断 target→self 的重执行区域（target 正向可达 ∩
// self 反向可达，与部署期 RollbackRegionForked 同口径）内是否出现并行网关：
// 重入 fork/inclusive 会向各分支重复派发任务，重入 join 会因兄弟分支的消息
// 不再到来而永久等待。
func rejectRegionCrossesParallel(g *nodeGraph, target, self string) bool {
	if g == nil || target == "" {
		return false
	}
	reachableFromTarget := bfsSet(g.forward, target)
	reachesSelf := bfsSet(g.backward, self)
	for id := range reachableFromTarget {
		if reachesSelf[id] && service.IsParallelGateway(g.nodeTypes[id]) {
			return true
		}
	}
	return false
}

// rejectRestartTouchesGateway 判断从链首节点重跑整条链是否会经过并行网关。
// toStarter 的语义是从头重走，链首下游出现任何并行网关都意味着重启后分支
// 重复派发或汇合点被重复投喂。
func rejectRestartTouchesGateway(g *nodeGraph, startNodeID string) bool {
	if g == nil || startNodeID == "" {
		return false
	}
	for id := range bfsSet(g.forward, startNodeID) {
		if service.IsParallelGateway(g.nodeTypes[id]) {
			return true
		}
	}
	return false
}

// bfsSet 从 start 沿邻接表可达的全部节点（含 start 自身，若存在于表中）。
func bfsSet(adj map[string][]string, start string) map[string]bool {
	visited := make(map[string]bool)
	if start == "" {
		return visited
	}
	queue := []string{start}
	visited[start] = true
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, next := range adj[cur] {
			if !visited[next] {
				visited[next] = true
				queue = append(queue, next)
			}
		}
	}
	return visited
}

// nodeExists 判断目标节点是否存在于当前流程定义。jumpToNode 跳转前校验，
// 防 ExecuteNext 对不存在的 startNodeId 静默成功导致实例卡死。
func (n *UserTaskNode) nodeExists(ctx types.RuleContext, nodeID string) bool {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return false
	}
	for _, nd := range def.Metadata.Nodes {
		if nd.Id == nodeID {
			return true
		}
	}
	return false
}

// rejectJumpVars 从消息载荷取驳回回跳要继承的变量快照：消息数据即驳回人
// 任务的最新合并变量（Complete 下传）。非对象载荷（fork-join 后的分支消息
// 数组等）返回 nil，ExecuteNext 按无快照处理。
func rejectJumpVars(msg types.RuleMsg) map[string]interface{} {
	jsonData, err := msg.GetJsonData()
	if err != nil {
		return nil
	}
	v, ok := jsonData.(map[string]interface{})
	if !ok {
		return nil
	}
	return service.StripReentrySnapshot(v)
}

// findPrevUserTaskNodeID 取 reject.strategy=toPrev 的回退目标。解析规则在
// service.PrevUserTaskNodeID，与部署期校验同一个函数。
func (n *UserTaskNode) findPrevUserTaskNodeID(ctx types.RuleContext) string {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return ""
	}
	return service.PrevUserTaskNodeID(service.BuildChainGraph(def), ctx.GetSelfId())
}

// resolvePrevUserTaskNodeID 取 toPrev 的实际回退目标。条件分支汇合后拓扑上游可能
// 有多个审批节点，拓扑解析按连接边顺序取第一个；这里在候选集里取本实例最近完成且
// 通过的节点，没有历史记录时退回拓扑解析。
func (n *UserTaskNode) resolvePrevUserTaskNodeID(ctx types.RuleContext, instanceID string) string {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return ""
	}
	graph := service.BuildChainGraph(def)
	fallback := service.PrevUserTaskNodeID(graph, ctx.GetSelfId())
	if instanceID == "" || n.TaskService == nil || graph == nil {
		return fallback
	}
	candidates := prevUserTaskCandidates(graph, ctx.GetSelfId())
	if len(candidates) == 0 {
		return fallback
	}
	if len(candidates) == 1 {
		for id := range candidates {
			return id
		}
	}
	query := &dto.TaskQuery{InstanceID: &instanceID}
	tasks, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()), query)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instanceID).
			Warn("resolve previous approval node from task history failed; fallback to topology")
		return fallback
	}
	var latest *model.WfTask
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeUserTask || t.TaskDefKey == "" || t.TaskDefKey == ctx.GetSelfId() {
			continue
		}
		if t.Status != string(enums.TaskStatusCompleted) {
			continue
		}
		if t.EndReason == nil || *t.EndReason != string(enums.ApprovalResultApproved) {
			continue
		}
		if !candidates[t.TaskDefKey] {
			continue
		}
		if latest == nil || taskMoreRecentThan(t, latest) {
			latest = t
		}
	}
	if latest != nil {
		return latest.TaskDefKey
	}
	return fallback
}

// prevUserTaskCandidates 按 service.PrevUserTaskNodeID 的同口径回溯上游（并行网关为
// 边界、遇 userTask 停止），返回可能成为回退目标的全部 userTask 节点。
func prevUserTaskCandidates(graph *service.ChainGraph, selfID string) map[string]bool {
	candidates := map[string]bool{}
	if graph == nil || selfID == "" {
		return candidates
	}
	visited := map[string]bool{selfID: true}
	queue := append([]string(nil), graph.Backward[selfID]...)
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if id == "" || visited[id] {
			continue
		}
		visited[id] = true
		nodeType := graph.NodeTypes[id]
		if nodeType == constants.NodeTypeUserTask {
			candidates[id] = true
			continue
		}
		if !service.IsParallelGateway(nodeType) {
			queue = append(queue, graph.Backward[id]...)
		}
	}
	return candidates
}

// taskMoreRecentThan 判断 a 是否比 b 更近：先比完成时间，相同再比创建时间与任务 ID。
func taskMoreRecentThan(a, b *model.WfTask) bool {
	ae, be := time.Time{}, time.Time{}
	if a.EndedAt != nil {
		ae = *a.EndedAt
	}
	if b.EndedAt != nil {
		be = *b.EndedAt
	}
	if !ae.Equal(be) {
		return ae.After(be)
	}
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return a.CreatedAt.After(b.CreatedAt)
	}
	return a.ID > b.ID
}
