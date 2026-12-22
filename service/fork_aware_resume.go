// 分支网关（并行/包容）里的挂起节点（审批、子流程、延时、同步 AI）以 DoOnEnd 结束
// 所在的那一轮驱动，续流发生在另一次 OnMsg 里，分支的消息到不了原来那一轮里的
// join。审批后因此不能走 types.WithStartNode 单节点路径：join 的 TellCollect 丢掉
// fork 父上下文，永远收不齐兄弟分支的消息。
//
// 起始节点在分支网关的分支体内、且所有兄弟分支都已了结时，用 types.WithRestoreNodes
// 做 multi-node 恢复：processRestoreNodes 以分支的最近公共祖先为父重建上下文，join
// 在同一轮驱动里收齐消息。
//
// 分支了结只看任务行：没有任务行的节点不算未完成（条件路由未命中的分支从未执行，
// 挂起节点之后没走到的节点由恢复驱动沿真实路径补跑）。恢复入口沿分支内已执行的
// 路径选：后段没执行就重入最靠后的挂起节点，后段已执行就越过路径末节点按 Success
// 续流，不重跑已执行的节点。
//
// 分支里只有延时和同步节点时各分支的消息都送到当前这一轮驱动，join 自己放行，
// 不做恢复；join 先等到超时而把后到的消息丢掉时，过一段复核补一次恢复（见
// verifyNaturalJoin）。合流恢复按分支任务行去重，同一份"全部分支了结"的状态只派发一次。
// 分支网关内再嵌套分支网关不支持：部署期拦截，运行期报错。支持范围见
// docs/parallel-limitations.md。

package service

import (
	"context"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cast"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// suspendNodeTypes 是会让流程暂停、需要外部触发的节点类型集合。
// 这些节点在 multi-node 恢复时都需要重新 OnMsg 检查"是否已完成"。
//
// aiAgent 仅在同步模式（configuration.async=false 或缺省）下才真正暂停
// 主流程。异步模式立即 TellSuccess、主流程不暂停，由 isSuspendNode 单独判断
// 跳过，避免恢复时重发 LLM 请求造成重复扣费。
var suspendNodeTypes = map[string]bool{
	constants.NodeTypeUserTask:   true,
	constants.NodeTypeAIAgent:    true,
	constants.NodeTypeDelay:      true,
	constants.NodeTypeSubProcess: true,
}

// redrivableSuspendTypes 重入不产生副作用的挂起节点：任务已全部完成时只 TellSuccess
// （顺序审批推进下一张票、子流程见到子实例已结束续流、同步 AI 命中输出缓存）。
// delay 不在其中：重入会重新计时，恢复时只能越过它续流。
var redrivableSuspendTypes = map[string]bool{
	constants.NodeTypeUserTask:   true,
	constants.NodeTypeAIAgent:    true,
	constants.NodeTypeSubProcess: true,
}

// forkResumeDecision describes how ExecuteNext should drive the workflow
// after a suspend node is approved/resumed.
type forkResumeDecision int

const (
	// forkResumeSingle: startNodeId is not part of a detectable fork-join
	// pattern, or the start node itself still has work to advance. Use the
	// single-node ExecuteNext path (WithStartNode).
	forkResumeSingle forkResumeDecision = iota
	// forkResumeMulti: every sibling branch is settled. Drive multi-node
	// restore via WithRestoreNodes so the join can collect all branch
	// messages in one RunSnapshot. reqs carries per-branch NodeRequests
	// with each branch's task variables for proper merge semantics.
	forkResumeMulti
	// forkResumeSkip: startNodeId is part of a fork-join but other sibling
	// branches are still pending. Do nothing — the last sibling to complete
	// will trigger forkResumeMulti. pendingBranches lists which nodes are
	// still unsettled (for observability/logging).
	forkResumeSkip
	// forkResumeNatural: 激活的分支里没有"换一轮驱动才续流"的节点（只有延时和
	// 同步节点），各分支的消息都会送到引擎当前这一轮驱动的 join，由它自己放行；
	// 再做恢复会让 join 之后的节点重复执行。join 已因超时结束时后到的消息被丢弃，
	// 由 verifyNaturalJoin 过一段复核。
	forkResumeNatural
)

// ErrUnsupportedForkTopology 表示流程定义包含当前 fork-aware resume 不支持的
// 拓扑（嵌套分支网关等）。返回此错误而不是静默 fallback，让上层能立刻发现
// 问题而不是看到实例卡死。
var ErrUnsupportedForkTopology = fmt.Errorf("unsupported fork topology")

// forkGraphCache 缓存 processID → *forkGraph。避免每次 ExecuteNext 重新解析 JSON。
//
// 失效：InvalidateForkGraphCache(processID)，ProcessService.Delete / Update（就地改
// definition_json，processID 不变）都会调用。正常 Deploy 以新版本（新 processID）发布，
// 不会命中老缓存。
var (
	forkGraphCache    sync.Map
	forkGraphCacheMu  sync.Mutex
	forkGraphCacheGen uint64
)

// invalidateForkGraphLocal 清本地缓存并递增代次；与 loadForkGraph 的回填共用
// 同一把锁，防止失效前读到的旧拓扑在失效后被写回并永久驻留。
func invalidateForkGraphLocal(processID string) {
	forkGraphCacheMu.Lock()
	forkGraphCacheGen++
	forkGraphCache.Delete(processID)
	forkGraphCacheMu.Unlock()
}

// forkGraphInvalidateHook 跨副本失效广播钩子（双实例时由 gflow 注入：PUBLISH 到 redis）。
// nil（单机或未注入）时 InvalidateForkGraphCache 仅清本地。
// 读写加锁：允许运行期替换钩子而不触发数据竞争。
var (
	forkGraphHookMu         sync.RWMutex
	forkGraphInvalidateHook func(processID string)
)

// SetForkGraphInvalidateHook 注入跨副本失效广播钩子（gflow 启动时调）。
// 钩子负责把失效事件广播到集群其他副本（如 Redis pub/sub）。
func SetForkGraphInvalidateHook(h func(processID string)) {
	forkGraphHookMu.Lock()
	defer forkGraphHookMu.Unlock()
	forkGraphInvalidateHook = h
}

// getForkGraphHook 并发安全读取当前钩子（可能为 nil）。
func getForkGraphHook() func(processID string) {
	forkGraphHookMu.RLock()
	defer forkGraphHookMu.RUnlock()
	return forkGraphInvalidateHook
}

// InvalidateForkGraphCache 从缓存中移除指定 processID 的 forkGraph，并触发跨副本
// 失效广播（双实例下让其他副本也清掉，避免 ProcessService.Update 改 definition_json
// 后其他副本仍用老拓扑判断恢复路径）。ProcessService.Delete / Update 调用此函数。
func InvalidateForkGraphCache(processID string) {
	if processID == "" {
		return
	}
	invalidateForkGraphLocal(processID)
	if hook := getForkGraphHook(); hook != nil {
		hook(processID)
	}
}

// ApplyRemoteInvalidate 仅清本地缓存（不广播），供跨副本订阅收到远程失效消息时调用，
// 避免收到自己广播的消息又触发广播形成循环。
func ApplyRemoteInvalidate(processID string) {
	if processID == "" {
		return
	}
	invalidateForkGraphLocal(processID)
}

// forkResumeOutcome 封装 analyzeForkResume 的返回。multi 路径下 reqs 是
// WithRestoreNodes 的输入；skip 路径下 pendingBranches 用于日志。
type forkResumeOutcome struct {
	decision        forkResumeDecision
	reqs            []types.NodeRequest
	pendingBranches []string // 仅 forkResumeSkip 时有意义
	// forkID / rows 仅 forkResumeMulti：合流恢复的派发去重键
	forkID string
	rows   []string
}

// analyzeForkResume walks the rule chain definition to detect a fork-join
// pattern around startNodeId and decides how ExecuteNext should resume.
//
// 错误处理策略：
//   - 解析失败、DAO 错误：fallback 到 single-node（保守，不阻塞线性流程）
//   - 不支持的拓扑（嵌套分支网关）：返回 ErrUnsupportedForkTopology
//     让上层报错给用户（避免静默卡死）
func (s *RuntimeServiceImpl) analyzeForkResume(
	ctx context.Context,
	inst *model.WfInstance,
	startNodeId string,
) (*forkResumeOutcome, error) {
	if inst == nil || inst.ProcessID == "" || startNodeId == "" {
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}
	if s.processDAO == nil || s.taskDAO == nil {
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}

	graph, err := s.loadForkGraph(ctx, inst.ProcessID)
	if err != nil {
		logrus.WithError(err).WithField("processId", inst.ProcessID).
			Warn("fork-aware resume: failed to load process definition; falling back to single-node path")
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}

	// 不在任何分支网关的分支体内（线性流程，或合流之后的节点）：单节点路径。
	// 合流之后的节点上溯也能找到网关，但 join 的祖先里有它不代表受它管辖。
	forkID := graph.branchGatewayOf(startNodeId)
	if forkID == "" {
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}

	// 拒绝嵌套分支网关：当前算法对嵌套行为不正确。
	if graph.hasNestedFork(forkID) {
		return nil, fmt.Errorf("%w: nested fork detected under fork %s; "+
			"flatten the workflow or avoid fork inside fork branches", ErrUnsupportedForkTopology, forkID)
	}

	siblings := graph.children[forkID]
	if len(siblings) < 2 {
		// Fork with fewer than 2 children — not a real fan-out.
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}

	branchRoots := sortedKeys(siblings)

	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, inst.ID)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", inst.ID).
			Warn("fork-aware resume: failed to load tasks; falling back to single-node path")
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}
	// 一个节点可能对应多条 wf_task（会签子任务、顺序审批多轮等）。节点视为了结
	// 仅当该 key 下所有行都终态且至少一张 completed。
	tasksByKey := indexTasksByKey(tasks)

	// 本节点自己还有事要推进：只重入本节点，不碰 join。
	if reason := s.startNodeReentryReason(ctx, inst, graph, startNodeId, tasksByKey); reason != "" {
		logrus.WithField("startNodeId", startNodeId).
			Info("fork-aware resume: " + reason + "; driving start node via single-node path")
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}

	// 包容分支（inclusive）按条件部分激活：路由未命中的分支从未 OnMsg，
	// 其子树不会有任何 wf_task 行。这些分支既不算 pending，也不能进 multi-node
	// 恢复（否则会把没走过的分支凭空执行一遍）。fork（并行）总是全量激活。
	notActivated := notActivatedBranches(graph, forkID, branchRoots, tasksByKey)
	if len(notActivated) > 0 {
		logrus.WithField("forkId", forkID).
			WithField("notActivatedBranches", sortedKeys(notActivated)).
			Info("fork-aware resume: inclusive branches not activated by routing; excluded from resume")
	}

	// 全部分支了结才做 multi-node 恢复。
	pendingBranches := make([]string, 0)
	for _, root := range branchRoots {
		if notActivated[root] {
			continue
		}
		pendingBranches = append(pendingBranches, graph.unsettledNodesInBranch(root, tasksByKey, func(nodeId string, rows []*model.WfTask) bool {
			return s.nodeSettled(ctx, inst, graph, nodeId, rows)
		})...)
	}
	if len(pendingBranches) > 0 {
		return &forkResumeOutcome{decision: forkResumeSkip, pendingBranches: pendingBranches}, nil
	}

	// 没有哪条激活的分支要换一轮驱动才续流：各分支的消息都送到了引擎当前这一轮
	// 驱动里的 join，它自己会放行。此时再恢复，join 之后的节点会被重复执行。
	branchResumesInNewRun := false
	for _, root := range branchRoots {
		if !notActivated[root] && graph.branchResumesInNewRun(root, tasksByKey) {
			branchResumesInNewRun = true
			break
		}
	}
	if !branchResumesInNewRun {
		logrus.WithField("forkId", forkID).
			Info("fork-aware resume: every branch delivers to the running join; no restore needed")
		return &forkResumeOutcome{decision: forkResumeNatural}, nil
	}

	outcome, ok := s.multiRestoreOutcome(inst, graph, forkID, branchRoots, notActivated, tasksByKey)
	if !ok {
		return &forkResumeOutcome{decision: forkResumeSingle}, nil
	}
	return outcome, nil
}

// multiRestoreOutcome 全部分支了结时每条分支的恢复请求。纯同步分支（没有任何执行
// 过的挂起节点）在初始 OnMsg 时已跑完，跳过驱动：它的消息由 join 的排空兜底补齐，
// 副作用节点不能重跑；该分支的局部 msg 不会出现在 join 的 merge 结果里，分支里
// 同步节点写入的变量都在 instance.Variables 里。没有可驱动的分支时 ok 为 false。
func (s *RuntimeServiceImpl) multiRestoreOutcome(
	inst *model.WfInstance, graph *forkGraph, forkID string, branchRoots []string,
	notActivated map[string]bool, tasksByKey map[string][]*model.WfTask,
) (*forkResumeOutcome, bool) {
	reqs := make([]types.NodeRequest, 0, len(branchRoots))
	skippedSyncBranches := make([]string, 0)
	for _, root := range branchRoots {
		if notActivated[root] {
			continue
		}
		req, ok := s.branchRestoreRequest(inst, graph, root, tasksByKey)
		if !ok {
			skippedSyncBranches = append(skippedSyncBranches, root)
			continue
		}
		reqs = append(reqs, req)
	}
	if len(reqs) == 0 {
		logrus.WithField("forkId", forkID).
			WithField("syncBranches", skippedSyncBranches).
			Info("fork-aware resume: all branches are sync-only; falling back to single-node path")
		return nil, false
	}
	if len(skippedSyncBranches) > 0 {
		logrus.WithField("forkId", forkID).
			WithField("skippedSyncBranches", skippedSyncBranches).
			WithField("restoreBranches", len(reqs)).
			Info("fork-aware resume: mixed branches detected; sync-only branches skipped in multi-node restore")
	}
	return &forkResumeOutcome{
		decision: forkResumeMulti,
		reqs:     reqs,
		forkID:   forkID,
		rows:     forkBranchRows(graph, branchRoots, tasksByKey),
	}, true
}

// naturalJoinGrace 复核"join 自己放行"前等待的时间：join 收齐消息后，后继节点的
// 任务行毫秒级出现，留足余量再判定它没有放行
const naturalJoinGrace = 5 * time.Second

// verifyNaturalJoin 复核 forkResumeNatural。join 等前驱等到超时后结束，之后送到的
// 消息被丢弃：分支里只有延时和同步节点、而延时比 join 的超时还长时，最后一条分支
// 了结却没有放行，实例停在 active。过一段再查，实例仍在途、各分支仍已了结且
// join 之后的节点一个都没执行过，就按 multi-node 恢复把 join 重新执行一次。
// nodeID 为分支体内触发判定的节点。
func (s *RuntimeServiceImpl) verifyNaturalJoin(processInstanceID, nodeID string) {
	time.AfterFunc(naturalJoinGrace, func() {
		defer func() {
			if e := recover(); e != nil {
				logrus.WithField("instanceId", processInstanceID).Errorf("fork join natural-join check panicked: %v", e)
			}
		}()
		err := s.withDriveGate(context.Background(), processInstanceID, func(ctx context.Context) error {
			s.restoreUnreleasedJoin(ctx, processInstanceID, nodeID)
			return nil
		})
		if err != nil {
			logrus.WithError(err).WithField("instanceId", processInstanceID).
				Warn("fork join resume: natural-join check failed")
		}
	})
}

// restoreUnreleasedJoin 实例仍在途、各分支仍已了结而 join 没有放行时派发 multi-node
// 恢复。须持有实例的驱动门闩调用。
func (s *RuntimeServiceImpl) restoreUnreleasedJoin(ctx context.Context, processInstanceID, nodeID string) {
	inst, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil || inst == nil || inst.Status != string(enums.InstanceStatusActive) {
		return
	}
	outcome, err := s.analyzeForkResume(ctx, inst, nodeID)
	if err != nil || outcome.decision != forkResumeNatural {
		return
	}
	graph, err := s.loadForkGraph(ctx, inst.ProcessID)
	if err != nil {
		return
	}
	forkID := graph.branchGatewayOf(nodeID)
	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, inst.ID)
	if err != nil {
		return
	}
	tasksByKey := indexTasksByKey(tasks)
	if graph.joinReleased(forkID, tasksByKey) {
		return
	}
	// 每条激活的分支都送一条消息：join 按前驱收齐才放行，缺一条就要等到超时
	branchRoots := sortedKeys(graph.children[forkID])
	notActivated := notActivatedBranches(graph, forkID, branchRoots, tasksByKey)
	reqs := make([]types.NodeRequest, 0, len(branchRoots))
	for _, root := range branchRoots {
		if notActivated[root] {
			continue
		}
		if req, ok := s.settledBranchDelivery(inst, graph, root, tasksByKey); ok {
			reqs = append(reqs, req)
		}
	}
	if len(reqs) == 0 {
		return
	}
	s.driveForkRestore(ctx, inst, &forkResumeOutcome{
		decision: forkResumeMulti,
		reqs:     reqs,
		forkID:   forkID,
		rows:     forkBranchRows(graph, branchRoots, tasksByKey),
	}, "natural-join-check", nodeID)
}

// settledBranchDelivery 已了结分支送进 join 的恢复请求。有挂起节点的分支沿用
// planBranchRestore 选出的入口；只有同步节点的分支没有可重入的节点，越过路径末
// 节点续流——节点都已执行过，借它的出边只为把消息送进 join。
func (s *RuntimeServiceImpl) settledBranchDelivery(
	inst *model.WfInstance, graph *forkGraph, root string, tasksByKey map[string][]*model.WfTask,
) (types.NodeRequest, bool) {
	if req, ok := s.branchRestoreRequest(inst, graph, root, tasksByKey); ok {
		return req, true
	}
	path := graph.walkExecutedPath(root, tasksByKey)
	if len(path.nodes) == 0 {
		return types.NodeRequest{}, false
	}
	tail := path.nodes[len(path.nodes)-1]
	if !graph.nextIsJoin(tail) {
		return types.NodeRequest{}, false
	}
	return restoreHopRequest(tail, s.buildBranchResumeMsg(inst, tail, tasksByKey[tail])), true
}

// driveForkRestore 派发一次 multi-node 恢复。先取引擎再登记派发：取引擎失败不占用
// 这份分支状态的派发名额，后续触发还能再派发。
func (s *RuntimeServiceImpl) driveForkRestore(
	ctx context.Context, inst *model.WfInstance, outcome *forkResumeOutcome, entry, startNodeId string,
) {
	e, err := s.GetExecution(ctx, inst.ProcessID)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"instanceId": inst.ID, "startNodeId": startNodeId,
		}).Warn("fork join resume: get execution failed")
		return
	}
	fields := logrus.Fields{"instanceId": inst.ID, "startNodeId": startNodeId, "entry": entry}
	if !s.claimForkRestore(ctx, inst.ID, outcome.forkID, outcome.rows) {
		logrus.WithFields(fields).
			Debug("fork join resume: restore already dispatched for this branch state; skip")
		return
	}
	logrus.WithFields(fields).Info("fork join resume: multi-node restore")
	e.OnMsg(types.NewMsg(0, inst.ID, types.JSON, buildInstanceEnvelope(inst), "{}"),
		types.WithRestoreNodes(outcome.reqs...), driveFailureLogger(inst.ID, entry))
}

// notActivatedBranches 分支网关下路由未命中的分支。包容分支按条件部分激活，未命中
// 的分支从未 OnMsg，其子树不会有任何 wf_task 行；并行分支总是全量激活，返回空。
func notActivatedBranches(
	graph *forkGraph, forkID string, branchRoots []string, tasksByKey map[string][]*model.WfTask,
) map[string]bool {
	notActivated := make(map[string]bool, len(branchRoots))
	if graph.nodeType[forkID] != constants.NodeTypeInclusive {
		return notActivated
	}
	for _, root := range branchRoots {
		if !graph.branchHasAnyTask(root, tasksByKey) {
			notActivated[root] = true
		}
	}
	return notActivated
}

// startNodeReentryReason 起始节点自身是否还有事要推进：有则返回原因，调用方只重入
// 本节点（单节点路径），不做 multi-node 恢复。重入不产生副作用——userTask 见任务
// 已全部完成只会 TellSuccess；顺序审批推进下一张票；驳回在此执行驳回策略。
func (s *RuntimeServiceImpl) startNodeReentryReason(
	ctx context.Context,
	inst *model.WfInstance,
	graph *forkGraph,
	startNodeId string,
	tasksByKey map[string][]*model.WfTask,
) string {
	nodeType := graph.nodeType[startNodeId]
	rows := tasksByKey[startNodeId]
	switch {
	case nodeType == constants.NodeTypeUserTask && rowsHaveRejected(rows):
		// 驳回策略（终止/回退）必须立即执行：等到兄弟分支审批才处理，被驳回的
		// 单据会继续流转
		return "approval rejected on start node; reject strategy must run now"
	case nodeType == constants.NodeTypeUserTask && sequentialApprovalPending(graph, startNodeId, rows):
		// 顺序审批的下一张票要等节点重入才创建；任务行全部了结不代表节点完成
		return "sequential approval has a next approver to create"
	case nodeType == constants.NodeTypeSubProcess && s.subProcessChildStateOf(ctx, inst, graph, startNodeId) == subChildTerminated:
		// 子流程被终止的失败要立即传给父流程，不能等兄弟分支
		return "subProcess child terminated; failure must propagate now"
	case graph.hasUnreachedSuspendAfter(startNodeId, tasksByKey):
		// 下游还有没走到的挂起节点（审批之后还有下一审批或延时）：multi-node 恢复
		// 缺这条分支的入口，走单节点路径重入本节点，由它的续流创建下游挂起节点
		return "downstream suspend node not reached yet"
	}
	return ""
}

// rowsHaveRejected 节点任务行里是否有已驳回的审批（只看节点自身的行，会签子任务
// 的驳回会汇总到父聚合行）
func rowsHaveRejected(rows []*model.WfTask) bool {
	for _, r := range rows {
		if r.Status == string(enums.TaskStatusCompleted) && r.EndReason != nil &&
			*r.EndReason == string(enums.ApprovalResultRejected) &&
			(r.ParentID == nil || *r.ParentID == "") {
			return true
		}
	}
	return false
}

// sequentialApprovalPending 顺序审批节点是否还有后续审批人：后续子任务按需创建，
// 没有在途行且已完成数没到审批人数即待推进。审批人缓存缺失时按待推进处理，
// 节点重入后会重新解析。
func sequentialApprovalPending(graph *forkGraph, nodeId string, rows []*model.WfTask) bool {
	if cast.ToString(graph.nodeConfig[nodeId]["approveMode"]) != string(enums.ApprovalTypeSequential) {
		return false
	}
	completed, assignees := 0, 0
	for _, r := range rows {
		if r.ParentID != nil && *r.ParentID != "" {
			continue
		}
		if r.Status != string(enums.TaskStatusCompleted) {
			if !isTerminalTaskStatus(r.Status) {
				return false
			}
			continue
		}
		completed++
		if n := sequentialAssigneeCount(r.Variables); n > assignees {
			assignees = n
		}
	}
	if completed == 0 {
		return false
	}
	return assignees == 0 || completed < assignees
}

// sequentialAssigneeCount 从任务变量读顺序审批人缓存（_sequentialAssignees）的长度
func sequentialAssigneeCount(vars *string) int {
	if vars == nil || *vars == "" {
		return 0
	}
	parsed, err := ParseVariablesJSON(vars)
	if err != nil {
		return 0
	}
	arr, ok := parsed[constants.KeySequentialAssignees].([]interface{})
	if !ok {
		return 0
	}
	return len(arr)
}

// subChildState 父实例下归属某个 subProcess 节点的子流程状态
type subChildState int

const (
	subChildUnknown subChildState = iota
	subChildRunning
	subChildCompleted
	subChildTerminated
)

// subProcessChildStateOf 查询 subProcess 节点名下的子流程状态。解析或查询失败按
// 未知处理：调用方不据此恢复也不据此放行
func (s *RuntimeServiceImpl) subProcessChildStateOf(
	ctx context.Context, inst *model.WfInstance, graph *forkGraph, nodeId string,
) subChildState {
	target := cast.ToString(graph.nodeConfig[nodeId]["targetId"])
	if target == "" {
		return subChildUnknown
	}
	childProcID, ok := s.ResolveSubProcessTarget(ctx, inst.TenantID, target)
	if !ok {
		return subChildUnknown
	}
	terminated, err := s.SubProcessChildTerminated(ctx, inst.ID, nodeId, childProcID)
	if err != nil {
		return subChildUnknown
	}
	if terminated {
		return subChildTerminated
	}
	active, completed, err := s.SubProcessChildState(ctx, inst.ID, nodeId, childProcID)
	if err != nil {
		return subChildUnknown
	}
	switch {
	case completed:
		return subChildCompleted
	case active:
		return subChildRunning
	}
	return subChildUnknown
}

// nodeSettled 节点的任务行是否全部了结。子流程刚结束时它自己的任务行还挂在
// pending（重入 TellNext 后才由切面完成），按子流程状态判定；触发判定的可能是
// 兄弟分支的节点，所以不限于哪一个是起始节点
func (s *RuntimeServiceImpl) nodeSettled(
	ctx context.Context, inst *model.WfInstance, graph *forkGraph, nodeId string, rows []*model.WfTask,
) bool {
	if allRowsSettled(rows) {
		return true
	}
	if graph.nodeType[nodeId] == constants.NodeTypeSubProcess {
		return s.subProcessChildStateOf(ctx, inst, graph, nodeId) == subChildCompleted
	}
	return false
}

// branchRestoreRequest 构造一条已了结分支的恢复请求，让它的消息送达 join。
// ok 为 false 表示纯同步分支（没有执行过的挂起节点），不需要驱动。
//
// rulego 的 TellCollect 按"消息从哪个节点来"合并分支结果，请求节点必须落在
// 分支的真实路径上，join 才认得这条分支。
func (s *RuntimeServiceImpl) branchRestoreRequest(
	inst *model.WfInstance, graph *forkGraph, root string, tasksByKey map[string][]*model.WfTask,
) (types.NodeRequest, bool) {
	entry, hop, ok := planBranchRestore(graph, root, tasksByKey)
	if !ok {
		return types.NodeRequest{}, false
	}
	msg := s.buildBranchResumeMsg(inst, entry, tasksByKey[entry])
	if !hop {
		// 重入非审批节点时沿用它在途的那一行：不带 task_id 的话切面会再建一行，
		// 旧行永远 pending。重入后同一份分支状态的任务行不变，派发去重才认得出来
		if graph.nodeType[entry] != constants.NodeTypeUserTask {
			for _, r := range tasksByKey[entry] {
				if !isTerminalTaskStatus(r.Status) {
					msg.Metadata.PutValue(constants.KeyTaskID, r.ID)
					break
				}
			}
		}
		return restoreNodeRequest(entry, msg), true
	}
	return restoreHopRequest(entry, msg), true
}

// planBranchRestore 沿分支内已执行的路径选出恢复入口。
//
// 路径后段没执行（挂起节点之后的抄送/服务节点要到合流时才跑）：重入路径上最靠后
// 的挂起节点，hop=false。
// 路径已走到 join：末节点是可重入的挂起节点就重入它；末节点是 delay 或同步节点
// （审批通过后分支已自行推进过），越过它按 Success 续流，hop=true——重入 delay
// 会重新计时，重入同步节点会重复副作用。
func planBranchRestore(graph *forkGraph, root string, tasksByKey map[string][]*model.WfTask) (entry string, hop bool, ok bool) {
	path := graph.walkExecutedPath(root, tasksByKey)
	if path.lastSuspend == "" {
		return "", false, false
	}
	tail := path.nodes[len(path.nodes)-1]
	if !graph.nextIsJoin(tail) || (tail == path.lastSuspend && redrivableSuspendTypes[graph.nodeType[tail]]) {
		return path.lastSuspend, false, true
	}
	return tail, true, true
}

// loadForkGraph 从缓存或解析流程定义。流程定义不可变，缓存永久有效。
// 回填前核对失效代次：解析期间若定义被 Update/Delete 并触发失效，丢弃本次
// 结果重读，避免旧拓扑写回缓存。
func (s *RuntimeServiceImpl) loadForkGraph(ctx context.Context, processID string) (*forkGraph, error) {
	var last *forkGraph
	for attempt := 0; attempt < 2; attempt++ {
		if cached, ok := forkGraphCache.Load(processID); ok {
			return cached.(*forkGraph), nil
		}
		forkGraphCacheMu.Lock()
		gen := forkGraphCacheGen
		forkGraphCacheMu.Unlock()

		processDef, err := s.processDAO.Get(ctx, processID)
		if err != nil {
			return nil, fmt.Errorf("get process definition: %w", err)
		}
		if processDef == nil {
			return nil, fmt.Errorf("process definition not found: %s", processID)
		}
		graph, err := parseForkGraph(processDef)
		if err != nil {
			return nil, fmt.Errorf("parse rule chain: %w", err)
		}
		last = graph

		forkGraphCacheMu.Lock()
		if forkGraphCacheGen == gen {
			forkGraphCache.Store(processID, graph)
			forkGraphCacheMu.Unlock()
			return graph, nil
		}
		forkGraphCacheMu.Unlock()
	}
	// 持续发生失效（极端并发更新）：返回本次解析结果但不回填缓存
	return last, nil
}

// buildBranchResumeMsg 构造 multi-node 恢复时单个分支用的 msg。
//
// 变量优先级：
//  1. task.Variables（分支局部变量，最准确）
//  2. instance.Variables（流程变量，fallback）
//
// metadata 复用 ExecuteNext 主 msg 的字段（tenant/instance/process/owner）。
//
// 不注入 task_id（与 RestoreProcessInstance 不同）：
// multi-node 恢复时 suspend 节点已 Completed，userTask 走自己的 task 复用
// 逻辑不需要 task_id；这里只设置基础 metadata，重入非审批节点时沿用的任务行
// 由 branchRestoreRequest 注入。沿消息传下去的 task_id 不影响后续节点：切面只在
// task 属于当前节点时才跳过建行。
//
// 对 delay 类型的 task，额外注入 _delayOffsetMs（从 CreatedAt 计算的已等待
// 毫秒数），让 delay 节点恢复时跳过已等待时间，不会从头重新计时。逻辑参照
// RestoreProcessInstance（runtime_service_impl.go::RestoreProcessInstance）。
func (s *RuntimeServiceImpl) buildBranchResumeMsg(
	inst *model.WfInstance,
	exitNodeId string,
	rows []*model.WfTask,
) types.RuleMsg {
	var taskVars *string
	if len(rows) > 0 {
		taskVars = rows[0].Variables
	}
	variablesStr := resolveDriveVariables(taskVars, inst.Variables)

	md := buildInstanceEnvelope(inst)
	md.PutValue(constants.KeyForkResume, "1")
	if len(rows) > 0 {
		// delay 节点恢复时跳过已等待的时间。和 RestoreProcessInstance 的
		// delay 偏移逻辑保持一致。
		if rows[0].TaskType == constants.TaskTypeDelay && !rows[0].CreatedAt.IsZero() {
			offset := time.Since(rows[0].CreatedAt).Milliseconds()
			if offset < 0 {
				offset = 0
			}
			md.PutValue(constants.KeyDelayOffsetMs, fmt.Sprintf("%d", offset))
		}
	}
	return types.NewMsg(0, "wf_fork_resume", types.JSON, md, variablesStr)
}

// allRowsSettled 判断一个 taskDefKey 的 wf_task 是否整体了结：全部行终态且至少
// 一张 completed。或签/票签的取消票置 Terminated 但行保留，只认 completed 会让
// fork 分支永远凑不齐、join 收不齐消息。
func allRowsSettled(rows []*model.WfTask) bool {
	if len(rows) == 0 {
		return false
	}
	completed := 0
	for _, r := range rows {
		if r.Status == string(enums.TaskStatusCompleted) {
			completed++
			continue
		}
		if !isTerminalTaskStatus(r.Status) {
			return false
		}
	}
	return completed > 0
}

// forkBranchRows 分支内全部任务行的 ID（有序），标识"这一份分支状态"：分支重走
// 必然产生新任务行。只看 ID 不看状态——合流恢复自己会改任务行（重入节点的行由
// pending 置为 completed），同一份状态上的重复触发必须落到同一组 ID 上。
func forkBranchRows(graph *forkGraph, branchRoots []string, tasksByKey map[string][]*model.WfTask) []string {
	ids := make([]string, 0)
	for _, root := range branchRoots {
		for _, n := range graph.branchNodes(root) {
			for _, r := range tasksByKey[n] {
				ids = append(ids, r.ID)
			}
		}
	}
	sort.Strings(ids)
	return ids
}

// forkRestoreClaims 已派发过合流恢复的分支状态：instanceId|forkId -> 派发时分支内的
// 任务行。多个触发源在同一份"全部分支了结"的状态上各判一次（两个审批同时提交、两个
// 子流程同时结束、恢复与审批交错）时只让第一个派发，join 之后的节点只执行一次。
var forkRestoreClaims sync.Map

// forkRestoreClaimTTL 登记保留时长：进程内条目与跨副本占位共用
const forkRestoreClaimTTL = 10 * time.Minute

type forkRestoreClaim struct {
	rows []string // 有序
	at   time.Time
}

// covers 当前分支任务行是否仍属于已登记的那一份：行只会因实例完结归档而减少，
// 出现登记时没有的行才说明分支重走过。
func (c forkRestoreClaim) covers(rows []string) bool {
	i := 0
	for _, id := range rows {
		for i < len(c.rows) && c.rows[i] < id {
			i++
		}
		if i >= len(c.rows) || c.rows[i] != id {
			return false
		}
	}
	return true
}

// claimForkRestore 登记一次合流恢复派发；同一实例同一网关的同一份分支状态已派发过
// 则返回 false，调用方跳过派发。进程内按任务行比对；部署了分布式锁时再按任务行摘要
// 占位，两个副本同时触发也只有一个派发。占位失败（锁服务故障）按派发处理。
// 重启后的恢复与 ForceResume 不受已派发记录约束。
func (s *RuntimeServiceImpl) claimForkRestore(ctx context.Context, instanceID, forkID string, rows []string) bool {
	now := time.Now()
	forkRestoreClaims.Range(func(k, v any) bool {
		if c, ok := v.(forkRestoreClaim); ok && now.Sub(c.at) > forkRestoreClaimTTL {
			forkRestoreClaims.Delete(k)
		}
		return true
	})
	key := instanceID + "|" + forkID
	if v, ok := forkRestoreClaims.Load(key); ok && v.(forkRestoreClaim).covers(rows) {
		return false
	}
	if s.workflowEngine != nil {
		if locker := s.workflowEngine.GetLocker(); locker != nil {
			h := fnv.New64a()
			for _, id := range rows {
				_, _ = h.Write([]byte(id))
				_, _ = h.Write([]byte{'\n'})
			}
			distKey := fmt.Sprintf("bpm:fork-restore:%s:%s:%x", instanceID, forkID, h.Sum64())
			_, acquired, err := locker.TryLock(ctx, distKey, forkRestoreClaimTTL)
			if err != nil {
				logrus.WithError(err).WithField("instanceId", instanceID).
					Warn("fork restore: cross-replica claim failed, proceed")
			} else if !acquired {
				return false
			}
		}
	}
	forkRestoreClaims.Store(key, forkRestoreClaim{rows: rows, at: now})
	return true
}

// forkGraph is a parsed view of the rule chain definition with just enough
// information to detect fork-join topology.
type forkGraph struct {
	nodeType    map[string]string              // nodeId -> type
	nodeConfig  map[string]types.Configuration // nodeId -> 节点配置
	parents     map[string]map[string]bool     // nodeId -> set of parent nodeIds
	children    map[string]map[string]bool     // nodeId -> set of child nodeIds
	edgeType    map[string]map[string]string   // from -> to -> 连接关系类型
	asyncAgents map[string]bool                // nodeId -> true if aiAgent async mode (skip as suspend)
	// branchOwner 分支体内的节点 -> 所属分支网关，首次查询时建索引
	branchIndexOnce sync.Once
	branchOwner     map[string]string
}

// parseForkGraph builds a forkGraph from the process definition. Handles
// both the flat types.RuleChain JSON and the designer envelope
// (form/flow/ruleChain/metadata) via WfProcess.ToRuleChain.
//
// aiAgent 的 async 标志从 configuration.async 读取。async=true 的 aiAgent
// 不算暂停型节点（主流程立即 TellSuccess，不需要等待）。
func parseForkGraph(processDef *model.WfProcess) (*forkGraph, error) {
	chain, err := processDef.ToRuleChain()
	if err != nil {
		return nil, fmt.Errorf("parse rule chain: %w", err)
	}
	return newForkGraph(chain), nil
}

// newForkGraph 从规则链定义建图
func newForkGraph(chain *types.RuleChain) *forkGraph {
	g := &forkGraph{
		nodeType:    make(map[string]string, len(chain.Metadata.Nodes)),
		nodeConfig:  make(map[string]types.Configuration, len(chain.Metadata.Nodes)),
		parents:     make(map[string]map[string]bool),
		children:    make(map[string]map[string]bool),
		edgeType:    make(map[string]map[string]string),
		asyncAgents: make(map[string]bool),
	}
	for _, n := range chain.Metadata.Nodes {
		if n.Id == "" {
			continue
		}
		g.nodeType[n.Id] = n.Type
		g.nodeConfig[n.Id] = n.Configuration
		if n.Type == constants.NodeTypeAIAgent && isAiAgentAsync(n.Configuration) {
			g.asyncAgents[n.Id] = true
		}
	}
	addEdge := func(from, to, relation string) {
		if g.children[from] == nil {
			g.children[from] = make(map[string]bool)
		}
		g.children[from][to] = true
		if g.parents[to] == nil {
			g.parents[to] = make(map[string]bool)
		}
		g.parents[to][from] = true
		if g.edgeType[from] == nil {
			g.edgeType[from] = make(map[string]string)
		}
		g.edgeType[from][to] = relation
	}
	for _, c := range chain.Metadata.Connections {
		if c.FromId == "" || c.ToId == "" {
			continue
		}
		addEdge(c.FromId, c.ToId, c.Type)
	}
	return g
}

// isFailureEdge from 到 to 的边是否 Failure 边：只在节点失败时才走，不属于续流路径
func (g *forkGraph) isFailureEdge(from, to string) bool {
	return g.edgeType[from][to] == types.Failure
}

// indexTasksByKey 实例任务行按节点分组
func indexTasksByKey(tasks []*model.WfTask) map[string][]*model.WfTask {
	tasksByKey := make(map[string][]*model.WfTask, len(tasks))
	for _, t := range tasks {
		if t.TaskDefKey == "" {
			continue
		}
		tasksByKey[t.TaskDefKey] = append(tasksByKey[t.TaskDefKey], t)
	}
	return tasksByKey
}

// isAiAgentAsync reads configuration.async as bool. Defends against
// missing key (treated as sync, the documented default in ai_agent_node.go),
// wrong type (cast.ToBool semantics: strings like "true" → true).
func isAiAgentAsync(cfg types.Configuration) bool {
	if cfg == nil {
		return false
	}
	v, ok := cfg["async"]
	if !ok {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x == "true" || x == "True" || x == "TRUE"
	default:
		return false
	}
}

// isSuspendNode 判断节点是否为"暂停型"：会让主流程等待，需要 multi-node 恢复
// 时重新 OnMsg。对 aiAgent 单独处理：async=true 不算暂停（主流程不停）。
func (g *forkGraph) isSuspendNode(nodeId string) bool {
	t := g.nodeType[nodeId]
	if !suspendNodeTypes[t] {
		return false
	}
	if t == constants.NodeTypeAIAgent && g.asyncAgents[nodeId] {
		return false
	}
	return true
}

// isBranchingNode 判断节点类型是否为"分支网关"：会同时激活多条分支，需要 join 汇聚。
// 当前支持 fork（并行分支）和 inclusive（包容分支）。switch（条件路由）是排他路由，
// 只走一条分支，不需要 join，不算分支网关。
func isBranchingNode(nodeType string) bool {
	return nodeType == constants.NodeTypeFork || nodeType == constants.NodeTypeInclusive
}

// isConditionalNode 判断节点是否为条件路由：只激活命中的出边，它后面没有任务行的
// 节点是没走到，不是没完成。
func (g *forkGraph) isConditionalNode(nodeId string) bool {
	switch g.nodeType[nodeId] {
	case constants.NodeTypeSwitch, constants.NodeTypeJsSwitch, constants.NodeTypeMsgTypeSwitch,
		constants.NodeTypeInclusive:
		return true
	}
	return false
}

// branchGatewayOf 节点所属的分支网关：节点落在某个 fork/inclusive 的分支体内
// （join 之前）时返回该网关 ID，否则 ""。线性流程与合流之后的节点都不在分支体内，
// 那里的节点照常走单节点路径。同时落在多个网关的分支体内时归节点 ID 最小的网关，
// 结果与 map 遍历顺序无关。
func (g *forkGraph) branchGatewayOf(nodeId string) string {
	g.branchIndexOnce.Do(func() {
		g.branchOwner = make(map[string]string)
		gateways := make([]string, 0)
		for id, t := range g.nodeType {
			if isBranchingNode(t) {
				gateways = append(gateways, id)
			}
		}
		sort.Strings(gateways)
		for _, id := range gateways {
			for _, root := range sortedKeys(g.children[id]) {
				for _, n := range g.branchNodes(root) {
					if _, taken := g.branchOwner[n]; !taken {
						g.branchOwner[n] = id
					}
				}
			}
		}
	})
	return g.branchOwner[nodeId]
}

// findForkAncestor BFS up the parent chain to find the nearest ancestor
// (excluding startNodeId itself) that is a branching node (fork or inclusive).
// Returns "" if none.
func (g *forkGraph) findForkAncestor(start string) string {
	if start == "" {
		return ""
	}
	visited := map[string]bool{start: true}
	queue := []string{start}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur != start && isBranchingNode(g.nodeType[cur]) {
			return cur
		}
		for _, p := range sortedKeys(g.parents[cur]) {
			if !visited[p] {
				visited[p] = true
				queue = append(queue, p)
			}
		}
	}
	return ""
}

// hasNestedFork 检查 forkID 的子树里是否还有其他分支网关节点（fork 或 inclusive）。
// 嵌套分支网关不支持，报错让用户感知。
// 扫描止于 join：join 之后已脱离本 fork 的分支体，顺序并行块（两个网关前后相接）
// 属受支持拓扑，不是「fork 分支内再 fork」。
func (g *forkGraph) hasNestedFork(forkID string) bool {
	return g.nestedBranchingNode(forkID) != ""
}

// nestedBranchingNode 分支网关 forkID 的分支体内（止于 join）的第一个嵌套分支网关
// 节点，没有返回 ""。
func (g *forkGraph) nestedBranchingNode(forkID string) string {
	if forkID == "" {
		return ""
	}
	visited := map[string]bool{forkID: true}
	queue := []string{}
	for _, c := range sortedKeys(g.children[forkID]) {
		if g.nodeType[c] == constants.NodeTypeJoin {
			continue
		}
		queue = append(queue, c)
		visited[c] = true
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if isBranchingNode(g.nodeType[cur]) {
			return cur
		}
		for _, c := range sortedKeys(g.children[cur]) {
			// join 是分支汇聚点，越过它会把合流之后的节点误算进本 fork 的子树
			//（与 branchNodes 同一边界）
			if !visited[c] && g.nodeType[c] != constants.NodeTypeJoin {
				visited[c] = true
				queue = append(queue, c)
			}
		}
	}
	return ""
}

// branchNodes 分支子树内的全部节点（含 root，按 BFS 顺序），止于 join。
// join 是分支汇聚点，越过它会把合流之后的节点误算进本分支。
func (g *forkGraph) branchNodes(root string) []string {
	if root == "" {
		return nil
	}
	visited := map[string]bool{root: true}
	nodes := []string{root}
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, k := range sortedKeys(g.children[cur]) {
			if visited[k] || g.nodeType[k] == constants.NodeTypeJoin {
				continue
			}
			visited[k] = true
			nodes = append(nodes, k)
			queue = append(queue, k)
		}
	}
	return nodes
}

// hasTaskRows 节点是否执行过：执行过的节点都会留下任务行
// （userTask/ccTask 自建，其余节点由 TaskCreator 切面建）
func hasTaskRows(tasksByKey map[string][]*model.WfTask, nodeId string) bool {
	rows, ok := tasksByKey[nodeId]
	return ok && len(rows) > 0
}

// unsettledNodesInBranch 分支子树内执行过而任务行未了结的节点。没有任务行的节点
// 不算：条件路由未命中的分支从未执行，挂起节点之后还没走到的节点由恢复驱动补跑。
func (g *forkGraph) unsettledNodesInBranch(
	root string, tasksByKey map[string][]*model.WfTask, settled func(nodeId string, rows []*model.WfTask) bool,
) []string {
	var pending []string
	for _, n := range g.branchNodes(root) {
		rows := tasksByKey[n]
		if len(rows) == 0 || settled(n, rows) {
			continue
		}
		pending = append(pending, n)
	}
	return pending
}

// branchResumesInNewRun 分支里是否有"挂起后换一轮驱动才续流"的节点：userTask 等审批、
// subProcess 等子流程、同步 aiAgent 转人工兜底。它们以 DoOnEnd 结束所在的那一轮驱动，
// 续流发生在另一次 OnMsg 里，分支的消息到不了那一轮驱动里的 join——join 只能靠
// multi-node 恢复放行。延时节点到期后在排程它的那一轮驱动里续流，同步节点当场送达，
// 都不算。aiAgent 仅同步模式且名下有 userTask 型兜底待办时才算：正常返回的同步
// AI 在原驱动里 TellSuccess，异步 AI 不停主流程。
func (g *forkGraph) branchResumesInNewRun(root string, tasksByKey map[string][]*model.WfTask) bool {
	for _, n := range g.branchNodes(root) {
		rows := tasksByKey[n]
		if len(rows) == 0 {
			continue
		}
		switch g.nodeType[n] {
		case constants.NodeTypeUserTask, constants.NodeTypeSubProcess:
			return true
		case constants.NodeTypeAIAgent:
			if g.asyncAgents[n] {
				continue
			}
			for _, r := range rows {
				if r.TaskType == constants.TaskTypeUserTask {
					return true
				}
			}
		}
	}
	return false
}

// hasUnreachedSuspendAfter start 的下游是否还有没走到的挂起节点：沿无条件边向下
// （不越过条件路由和 join），碰到没有任务行的挂起节点即成立。条件路由后面走不走
// 取决于条件，不在此判定。
func (g *forkGraph) hasUnreachedSuspendAfter(start string, tasksByKey map[string][]*model.WfTask) bool {
	if start == "" {
		return false
	}
	visited := map[string]bool{start: true}
	queue := sortedKeys(g.children[start])
	for i := 0; i < len(queue); i++ {
		cur := queue[i]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if g.nodeType[cur] == constants.NodeTypeJoin || g.isConditionalNode(cur) {
			continue
		}
		if g.isSuspendNode(cur) && !hasTaskRows(tasksByKey, cur) {
			return true
		}
		queue = append(queue, sortedKeys(g.children[cur])...)
	}
	return false
}

// hasUnexecutedSuccessor 节点之后（沿非 Failure 边可达、止于 join）是否还有没执行的
// 节点。After 切面在节点 tell 之后、后继派发之前执行，此刻后继没有任务行说明它
// 正要在这个驱动里接着跑——这时做恢复会把后继再跑一遍。
func (g *forkGraph) hasUnexecutedSuccessor(start string, tasksByKey map[string][]*model.WfTask) bool {
	if start == "" {
		return false
	}
	visited := map[string]bool{start: true}
	queue := nonFailureChildren(g, start)
	for i := 0; i < len(queue); i++ {
		cur := queue[i]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if g.nodeType[cur] == constants.NodeTypeJoin {
			continue
		}
		if !hasTaskRows(tasksByKey, cur) {
			return true
		}
		queue = append(queue, nonFailureChildren(g, cur)...)
	}
	return false
}

// nonFailureChildren 节点沿非 Failure 边的子节点（有序）
func nonFailureChildren(g *forkGraph, nodeId string) []string {
	children := make([]string, 0, len(g.children[nodeId]))
	for _, k := range sortedKeys(g.children[nodeId]) {
		if !g.isFailureEdge(nodeId, k) {
			children = append(children, k)
		}
	}
	return children
}

// joinsOf 分支网关各分支汇入的 join（去重、有序）：分支体内节点的子节点里的 join
func (g *forkGraph) joinsOf(forkID string) []string {
	seen := make(map[string]bool)
	joins := make([]string, 0)
	for _, root := range sortedKeys(g.children[forkID]) {
		for _, n := range g.branchNodes(root) {
			for _, c := range sortedKeys(g.children[n]) {
				if g.nodeType[c] == constants.NodeTypeJoin && !seen[c] {
					seen[c] = true
					joins = append(joins, c)
				}
			}
		}
	}
	sort.Strings(joins)
	return joins
}

// joinReleased 分支网关的 join 是否已放行：任一 join 之后有节点执行过。join 之后沿
// Success 或 Failure 边（超时处理分支）跑到了节点都算。没有 join 的网关不是分支
// 汇聚的形态，按已放行处理，调用方不做恢复。
func (g *forkGraph) joinReleased(forkID string, tasksByKey map[string][]*model.WfTask) bool {
	joins := g.joinsOf(forkID)
	if len(joins) == 0 {
		return true
	}
	for _, join := range joins {
		if g.downstreamExecuted(join, tasksByKey) {
			return true
		}
	}
	return false
}

// downstreamExecuted start 之后可达的节点里是否有执行过的
func (g *forkGraph) downstreamExecuted(start string, tasksByKey map[string][]*model.WfTask) bool {
	visited := map[string]bool{start: true}
	queue := sortedKeys(g.children[start])
	for i := 0; i < len(queue); i++ {
		cur := queue[i]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if hasTaskRows(tasksByKey, cur) {
			return true
		}
		queue = append(queue, sortedKeys(g.children[cur])...)
	}
	return false
}

// executedPath 分支内沿已执行节点走出的路径
type executedPath struct {
	nodes []string // 按执行顺序
	// lastSuspend 路径上最后一个挂起节点，没有则 ""
	lastSuspend string
}

// walkExecutedPath 从分支根沿"执行过"的节点前进，每步取子节点里第一个执行过的。
// 流程定义是树形，已执行的子节点就是条件路由命中的那一支。
func (g *forkGraph) walkExecutedPath(root string, tasksByKey map[string][]*model.WfTask) executedPath {
	var p executedPath
	visited := map[string]bool{}
	cur := root
	for cur != "" && !visited[cur] && hasTaskRows(tasksByKey, cur) && g.nodeType[cur] != constants.NodeTypeJoin {
		visited[cur] = true
		p.nodes = append(p.nodes, cur)
		if g.isSuspendNode(cur) {
			p.lastSuspend = cur
		}
		cur = ""
		for _, k := range sortedKeys(g.children[p.nodes[len(p.nodes)-1]]) {
			if hasTaskRows(tasksByKey, k) {
				cur = k
				break
			}
		}
	}
	return p
}

// nextIsJoin 节点的子节点里是否有 join：路径是否已走到汇合点
func (g *forkGraph) nextIsJoin(nodeId string) bool {
	for k := range g.children[nodeId] {
		if g.nodeType[k] == constants.NodeTypeJoin {
			return true
		}
	}
	return false
}

// restoreNodeRequest 构造重入节点本体的恢复请求。
// 关键：RelationTypes 必须是非 nil 空切片。rulego 的 SetExecuteNodes 对
// 「单节点 + RelationTypes==nil」会降级为 WithStartNode 式自启动（清空
// restoreNodeInfo，不重建分支父上下文）——join 的 TellCollect 丢失 LCA
// 上下文，包容分支仅一条分支激活时实例永远卡在 active。空切片（len==0）
// 既绕开该捷径，又让 processRestoreNodes 的 isFirst=len(RelationTypes)==0
// 保持「执行节点自身」语义。
func restoreNodeRequest(nodeId string, msg types.RuleMsg) types.NodeRequest {
	return types.NodeRequest{
		NodeId:        nodeId,
		RelationTypes: []string{},
		Msg:           &msg,
	}
}

// restoreHopRequest 构造"越过节点"的恢复请求：不执行节点本体，直接按它的
// Success 出边续流。用于路径末节点已经执行过的情况——重入会重复执行
// （delay 重新计时、服务节点重复调用）。消息带上节点 ID，TaskCreator.After
// 据此跳过该节点的任务完成（早已完成）。
func restoreHopRequest(nodeId string, msg types.RuleMsg) types.NodeRequest {
	msg.Metadata.PutValue(constants.KeyForkResumeHop, nodeId)
	return types.NodeRequest{
		NodeId:        nodeId,
		RelationTypes: []string{types.Success},
		Msg:           &msg,
	}
}

// branchHasAnyTask 判断分支子树内是否有任何节点产生过 wf_task 行。
// 用于 inclusive 部分激活场景识别"路由未命中的分支"：这种分支从未 OnMsg，
// 其子树不会有任何任务记录。遍历以 join 节点为边界（join 是分支汇聚点，
// 越过它会误把 join 之后链路的任务算进来）。
func (g *forkGraph) branchHasAnyTask(root string, tasksByKey map[string][]*model.WfTask) bool {
	if root == "" {
		return false
	}
	visited := map[string]bool{root: true}
	queue := []string{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if rows, ok := tasksByKey[cur]; ok && len(rows) > 0 {
			return true
		}
		for k := range g.children[cur] {
			if visited[k] || g.nodeType[k] == constants.NodeTypeJoin {
				continue
			}
			visited[k] = true
			queue = append(queue, k)
		}
	}
	return false
}

// sortedKeys 返回 map key 排序后的切片，保证 BFS 遍历顺序确定。
func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
