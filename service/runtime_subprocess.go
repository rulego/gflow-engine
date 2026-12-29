package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/sirupsen/logrus"
	"gorm.io/gorm"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// StartSubProcessInstance 启动子流程实例（call activity 语义）：
// child.ParentID=parentInstanceID（创建时写入）；记 parentNodeID 供子完成回调恢复父流程。
func (s *RuntimeServiceImpl) StartSubProcessInstance(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string, variables map[string]interface{}) (string, error) {
	parent, err := s.instanceDAO.Get(ctx, parentInstanceID)
	if err != nil {
		return "", fmt.Errorf("failed to get parent instance: %w", err)
	}
	if parent == nil {
		return "", fmt.Errorf("%w: parent instance %s", ErrInstanceNotFound, parentInstanceID)
	}
	// 仅 active 父实例允许启动子流程
	if parent.Status != string(enums.InstanceStatusActive) {
		return "", fmt.Errorf("parent instance %s is %s, cannot start subProcess: %w",
			parentInstanceID, parent.Status, ErrConflict)
	}
	// 递归深度 + 环检测：防止环状子流程（A→B→A）或嵌套过深打挂引擎
	if err := s.checkSubProcessDepth(ctx, parentInstanceID, childProcessDefID); err != nil {
		return "", err
	}
	childDef, err := s.processDAO.Get(ctx, childProcessDefID)
	if err != nil {
		return "", fmt.Errorf("failed to get child process def: %w", err)
	}
	if childDef == nil {
		return "", fmt.Errorf("%w: child process def %s", ErrNotFound, childProcessDefID)
	}
	// 防御性租户比对：子流程定义必须与父实例同租户，阻断跨租户子流程注入。
	if childDef.TenantID != parent.TenantID {
		return "", fmt.Errorf("subProcess child def %s belongs to tenant %q, parent tenant %q: %w",
			childProcessDefID, childDef.TenantID, parent.TenantID, ErrPermissionDenied)
	}
	// CreatedBy/StartUserID 现均存发起人"用户 ID"（见 startInstanceCore 注释），父实例并不保存
	// 展示名；子流程发起人只继承用户 ID，UserName 留空由展示层按 ID 批量查名。
	initiator := Actor{UserID: parent.StartUserID, TenantID: parent.TenantID}
	// 子流程继承父流程业务变量:subProcess 节点目前传 nil variables,子实例会丢失父数据,
	// 子链内的条件节点拿不到父变量。调用方未显式传变量时,从父实例 variables(启动业务变量)
	// 加载,让子链能读到父数据。
	if len(variables) == 0 {
		if pv, err := ParseVariablesJSON(parent.Variables); err == nil && len(pv) > 0 {
			variables = pv
		}
	}
	// 记下启动它的父节点，子流程节点按 (父实例, 节点) 判定子实例归属。
	// 嵌套时继承来的父变量带着父实例自己的该键，这里无条件覆盖成本节点 ID。
	if variables == nil {
		variables = make(map[string]interface{}, 1)
	}
	variables[constants.VarsSubProcessParentNode] = parentNodeID
	childID := s.idGenerator.GenerateInstanceID()
	child, engine, msg, err := s.prepareInstanceStart(ctx, childDef, initiator, "", variables, false, parentInstanceID, childID)
	if err != nil {
		return "", err
	}
	// 在父实例行锁内复核状态并创建子实例：与终止/挂起/退回互斥，
	// 避免父实例已终止或作废子流程后又插入晚到的子实例。
	if err := s.withInstanceTx(ctx, parentInstanceID, func(scope *InstanceScope) error {
		cur, gerr := scope.Instances().Get(ctx, parentInstanceID)
		if gerr != nil {
			return fmt.Errorf("failed to re-check parent instance: %w", gerr)
		}
		if cur == nil {
			return fmt.Errorf("%w: parent instance %s", ErrInstanceNotFound, parentInstanceID)
		}
		if cur.Status != string(enums.InstanceStatusActive) {
			return fmt.Errorf("parent instance %s is %s, cannot start subProcess: %w",
				parentInstanceID, cur.Status, ErrConflict)
		}
		if cerr := scope.Instances().Create(ctx, child); cerr != nil {
			return fmt.Errorf("failed to create subProcess instance: %w", cerr)
		}
		return nil
	}); err != nil {
		if errors.Is(err, ErrInstanceTerminal) {
			return "", fmt.Errorf("parent instance %s is terminal, cannot start subProcess: %w", parentInstanceID, ErrConflict)
		}
		return "", err
	}
	// 先存映射（同步），再异步驱动——避免子异步完成早于映射写入的竞态；
	// 异步驱动同时避免子流程同步完成重入父 OnMsg。
	s.subProcessParentNodes.Store(childID, parentNodeID)
	if engine != nil {
		// OnMsg panic 兜底：终止子实例，避免子实例滞留。
		go func() {
			defer func() {
				if r := recover(); r != nil {
					logrus.Errorf("subProcess child %s OnMsg panicked: %v", childID, r)
					// 用独立 context（调用方 ctx 可能已取消）以内部模式终止子实例。
					actx := WithInternalCallingMode(context.Background())
					reason := fmt.Sprintf("subProcess child panicked: %v", r)
					if terr := s.TerminateProcessInstance(actx, SystemActor(), childID, reason); terr != nil {
						logrus.WithError(terr).Errorf("failed to terminate panicked subProcess child %s", childID)
					}
				}
			}()
			// 持双门闩（见 acquireDriveGates）；独立 ctx：调用方取消不应中断取闩
			releaseGates, gerr := s.acquireDriveGates(context.Background(), childID)
			if gerr != nil {
				logrus.WithError(gerr).WithField("childId", childID).
					Error("subProcess child drive skipped: acquire drive gate failed")
				return
			}
			defer releaseGates()
			// 等门闩期间父流程可能已把子实例级联终止/归档，复读确认仍为 Active 再驱动
			if inst, ierr := s.reloadInstanceForDrive(context.Background(), childID); ierr != nil {
				logrus.WithError(ierr).WithField("childId", childID).
					Warn("subProcess child state recheck failed; continue driving")
			} else if inst == nil || inst.Status != string(enums.InstanceStatusActive) {
				status := ""
				if inst != nil {
					status = inst.Status
				}
				logrus.WithField("childId", childID).WithField("status", status).
					Info("subProcess child drive skipped: child is no longer active")
				return
			}
			engine.OnMsg(msg, s.driveFailureLogger(context.Background(), childID, "subprocess"))
		}()
	}
	return childID, nil
}

// maxSubProcessDepth 子流程嵌套深度上限默认值（见 config.DefaultLimits）。
const maxSubProcessDepth = 10

// checkSubProcessDepth 沿父实例链回溯，检测环状递归（childProcessDefID 已在祖先链中）或嵌套过深。
func (s *RuntimeServiceImpl) checkSubProcessDepth(ctx context.Context, parentInstanceID, childProcessDefID string) error {
	maxDepth := limitsOf(s.workflowEngine).MaxSubProcessDepth
	depth := 0
	curID := parentInstanceID
	for curID != "" {
		depth++
		if depth > maxDepth {
			return fmt.Errorf("subProcess 嵌套深度超过上限 %d", maxDepth)
		}
		inst, err := s.instanceDAO.Get(ctx, curID)
		if err != nil {
			// 读不到祖先链就不能证明没有环/没有超深：fail-closed
			return fmt.Errorf("subProcess 深度检测读取祖先实例 %s 失败: %w", curID, err)
		}
		if inst == nil {
			break
		}
		// 祖先链中已有该流程定义的实例 → 环状递归（A→B→A 或 A→A 自环）
		if inst.ProcessID == childProcessDefID {
			return fmt.Errorf("subProcess 递归环检测到：流程 %s 已在祖先链中", childProcessDefID)
		}
		if inst.ParentID == nil || *inst.ParentID == "" {
			break
		}
		curID = *inst.ParentID
	}
	return nil
}

// deriveSubProcessParentNode 从 DB 重推导父流程的 subProcess 节点ID（持久化回退，重启后内存映射丢失时用）。
// 链路：子流程定义.ruleChain.id → 父实例.流程定义 → 父链里 targetId 匹配的 subProcess 节点。
func (s *RuntimeServiceImpl) deriveSubProcessParentNode(ctx context.Context, parentInstanceID, childProcessDefID string) (string, bool) {
	childDef, err := s.processDAO.Get(ctx, childProcessDefID)
	if err != nil || childDef == nil {
		return "", false
	}
	childAlias := extractRuleChainID(childDef.DefinitionJSON)
	if childAlias == "" {
		return "", false
	}
	parent, err := s.instanceDAO.Get(ctx, parentInstanceID)
	if err != nil || parent == nil {
		return "", false
	}
	parentDef, err := s.processDAO.Get(ctx, parent.ProcessID)
	if err != nil || parentDef == nil {
		return "", false
	}
	return findSubProcessNodeByTarget(parentDef.DefinitionJSON, childAlias)
}

// subProcessNodeDef 流程定义里的子流程节点：节点ID 与子链 targetId。
type subProcessNodeDef struct {
	ID     string
	Target string
}

// subProcessNodeDefs 解析流程定义里的全部 subProcess 节点，定义不可解析时返回空。
func subProcessNodeDefs(def string) []subProcessNodeDef {
	var doc struct {
		Metadata struct {
			Nodes []struct {
				ID   string `json:"id"`
				Type string `json:"type"`
				Cfg  struct {
					TargetId string `json:"targetId"`
				} `json:"configuration"`
			} `json:"nodes"`
		} `json:"metadata"`
	}
	if json.Unmarshal([]byte(def), &doc) != nil {
		return nil
	}
	out := make([]subProcessNodeDef, 0, 2)
	for _, n := range doc.Metadata.Nodes {
		if n.Type == constants.NodeTypeSubProcess {
			out = append(out, subProcessNodeDef{ID: n.ID, Target: n.Cfg.TargetId})
		}
	}
	return out
}

// findSubProcessNodeByTarget 在流程定义里找 type=subProcess 且 configuration.targetId==target 的节点ID。
func findSubProcessNodeByTarget(def, target string) (string, bool) {
	for _, n := range subProcessNodeDefs(def) {
		if n.Target == target {
			return n.ID, true
		}
	}
	return "", false
}

// ResolveSubProcessTarget 把 subProcess targetId（子链 ruleChain.id）解析为子流程定义ID。
// 内存映射在收到部署请求的副本上由 PreloadChain 注册；多实例部署时发起与部署
// 可能落在不同副本：命中先校验映射行仍是 active 版本（子流程在另一副本重新部署
// 后，本副本的映射会指向已停用旧版本），失效即废弃映射走 DB 重解析自愈；未命中
// 回落 DB 按 processKey 查 active 版本（多版本历史行并存，必须带 status 过滤），
// 回填映射并预载链自愈，此后该副本与部署侧同口径。
func (s *RuntimeServiceImpl) ResolveSubProcessTarget(ctx context.Context, tenantID, ruleChainID string) (string, bool) {
	key := tenantID + "|" + ruleChainID
	if v, ok := s.subProcessTargets.Load(key); ok {
		mapped := v.(string)
		// 命中校验：子流程启动本身伴随多次 DB 写，一次主键读成本可忽略
		if proc, err := s.processDAO.Get(ctx, mapped); err == nil && proc != nil &&
			proc.Status == string(enums.ProcessStatusActive) {
			return mapped, true
		}
		s.subProcessTargets.Delete(key)
	}
	if tenantID == "" || ruleChainID == "" {
		return "", false
	}
	proc, err := s.processDAO.GetActiveByKey(ctx, tenantID, ruleChainID)
	if err != nil {
		// 查无此 key = 子流程未部署，静默返回由调用方报「未注册」；其余错误（DB
		// 瞬断等）是异常路径，留痕避免静默吞成「未注册」误导排查
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			logrus.WithError(err).WithField("processKey", ruleChainID).
				Warn("subProcess target fallback query failed")
		}
		return "", false
	}
	if proc == nil || proc.Status != string(enums.ProcessStatusActive) {
		return "", false
	}
	// 自愈：回填映射并把子链预载进本副本租户池（幂等），后续 TellFlow 直接命中
	if err := s.PreloadChain(tenantID, proc.ID, proc.DefinitionJSON); err != nil {
		logrus.WithError(err).WithField("processId", proc.ID).
			Warn("subProcess target fallback preload failed; resolution still valid")
	}
	return proc.ID, true
}

// subProcessParentNodeOf 读子实例变量里记录的父流程 subProcess 节点ID（启动子实例时写入）。
func subProcessParentNodeOf(child *model.WfInstance) (string, bool) {
	if child == nil {
		return "", false
	}
	vars, err := ParseVariablesJSON(child.Variables)
	if err != nil {
		return "", false
	}
	node, ok := vars[constants.VarsSubProcessParentNode].(string)
	return node, ok && node != ""
}

// subProcessChildBelongsToNode 判断子实例是否归属指定的 subProcess 节点，按子实例
// 变量 _subProcessParentNode 判定。没有该键的存量子实例回退按子流程定义匹配
// （与 deriveSubProcessParentNode 同口径），同一子链被同一父流程的多个节点引用时
// 区分不了。
func subProcessChildBelongsToNode(child *model.WfInstance, parentNodeID, childProcessDefID string) bool {
	if child == nil {
		return false
	}
	if node, ok := subProcessParentNodeOf(child); ok {
		return node == parentNodeID
	}
	return childProcessDefID != "" && child.ProcessID == childProcessDefID
}

// subProcessChildMatches 归属判定的完整口径：带保留键的子实例只认节点ID；存量无键
// 子实例先按 defID 精确匹配，再按子链 key 匹配。只按 defID 认孩子有一个存量窗口：
// 父实例停在 subProcess 节点期间子流程被重新部署（新版本=新 defID），父节点重入时
// 认不出旧版本子实例 → 重复启动一条子流程（副作用执行两遍）。key 匹配只兜无键
// 存量行，带键行不得借 key 被其他节点认领。
func (s *RuntimeServiceImpl) subProcessChildMatches(ctx context.Context, child *model.WfInstance, parentNodeID, childProcessDefID, childProcessKey string) bool {
	if subProcessChildBelongsToNode(child, parentNodeID, childProcessDefID) {
		return true
	}
	if child == nil || childProcessKey == "" || s.processDAO == nil {
		return false
	}
	if _, keyed := subProcessParentNodeOf(child); keyed {
		return false
	}
	proc, err := s.processDAO.Get(ctx, child.ProcessID)
	if err != nil || proc == nil {
		return false
	}
	return proc.ProcessKey == childProcessKey
}

// processKeyOfDef 解析子流程定义ID→子链 key；查不到（已删的历史版本行/DB 瞬断）
// 返回空串，退化回仅 defID 匹配。
func (s *RuntimeServiceImpl) processKeyOfDef(ctx context.Context, defID string) string {
	if defID == "" || s.processDAO == nil {
		return ""
	}
	proc, err := s.processDAO.Get(ctx, defID)
	if err != nil || proc == nil {
		return ""
	}
	return proc.ProcessKey
}

// SubProcessChildState 查询父实例下、归属指定 subProcess 节点的子流程状态：
// active（在跑）/ completed（已归档完成）。查询失败返回 err：调用方（subProcess 节点）
// 必须走 Failure 边，不允许在未知状态下重复启动子实例。
func (s *RuntimeServiceImpl) SubProcessChildState(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string) (active, completed bool, err error) {
	childKey := s.processKeyOfDef(ctx, childProcessDefID)
	live, err := s.instanceDAO.ListActiveByParentID(ctx, parentInstanceID)
	if err != nil {
		return false, false, fmt.Errorf("failed to query active subProcess children: %w", err)
	}
	for _, c := range live {
		if s.subProcessChildMatches(ctx, c, parentNodeID, childProcessDefID, childKey) {
			active = true
			break
		}
	}
	archived, err := s.hiInstanceDAO.ListByParentID(ctx, parentInstanceID)
	if err != nil {
		return false, false, fmt.Errorf("failed to query completed subProcess children: %w", err)
	}
	for _, c := range archived {
		if s.subProcessChildMatches(ctx, c, parentNodeID, childProcessDefID, childKey) && !subprocessChildVoided(c) {
			completed = true
			break
		}
	}
	return active, completed, nil
}

// SubProcessChildTerminated 指定 subProcess 节点名下是否有被终止(reject terminate)的
// 归档子实例。供父 subProcess 节点区分"子正常完成走 Success" vs "子被终止走 Failure 边"。
// 查询失败返回 err，由调用方决定失败处置。
func (s *RuntimeServiceImpl) SubProcessChildTerminated(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string) (bool, error) {
	childKey := s.processKeyOfDef(ctx, childProcessDefID)
	archived, err := s.hiInstanceDAO.ListByParentID(ctx, parentInstanceID)
	if err != nil {
		return false, fmt.Errorf("failed to query terminated subProcess children: %w", err)
	}
	for _, c := range archived {
		if c != nil && c.Status == string(enums.InstanceStatusTerminated) &&
			s.subProcessChildMatches(ctx, c, parentNodeID, childProcessDefID, childKey) &&
			!subprocessChildVoided(c) {
			return true, nil
		}
	}
	return false, nil
}

// 父流程退回/驳回后作废子实例时写进结束原因的说明，跟在作废标记之后。
// SubProcessVoidReasonFailureConsumed 供父节点消费“子被终止”失败边时打标：不打的
// 话终止归档行永久记忆，父流程经 Failure 分支修复后再流经本节点时永远起不来新子实例。
const (
	SubProcessVoidReasonReturn          = "父流程退回重审"
	SubProcessVoidReasonReject          = "父流程驳回重审"
	SubProcessVoidReasonFailureConsumed = "失败边已消费"
)

// subprocessChildVoided 子实例是否已随父流程重走作废（归档行 end_reason 带作废标记）。
// 作废的子实例不再参与节点的续跑与失败判定：父流程重入该节点时重新启动子流程。
func subprocessChildVoided(child *model.WfInstance) bool {
	return child != nil && child.EndReason != nil &&
		strings.HasPrefix(*child.EndReason, constants.EndReasonPrefixReturnedVoid)
}

// subProcessVoidTarget 作废某 subProcess 节点子实例的归属依据。
type subProcessVoidTarget struct {
	// 节点引用的子流程定义，没有保留键的存量子实例按它认定归属
	childDefID string
	childKey   string
	// legacyIDs 没有保留键、按子流程定义或子链 key 认定归属本节点的子实例
	legacyIDs map[string]bool
}

// subProcessVoider 父流程退回写路径作废子流程子实例所需的内部能力，由运行时服务实现。
// 退回在已持有实例行锁的事务内调用，不经另开事务的 VoidSubProcessChildren。
type subProcessVoider interface {
	resolveSubProcessVoidTarget(ctx context.Context, parent *model.WfInstance, parentNodeID string) (*subProcessVoidTarget, error)
	voidSubProcessChildrenInTx(ctx context.Context, tx *query.Query, parentID, parentNodeID string, target *subProcessVoidTarget, reason string) ([]*TaskEvent, []string, error)
	afterSubProcessChildrenVoided(scope *InstanceScope, events []*TaskEvent, voided []string, ctx context.Context) error
}

// resolveSubProcessVoidTarget 汇总作废子实例的归属依据。节点的子流程定义与存量无键
// 子实例的归属都要读流程表，在事务外完成。子流程定义解析不到时仍按保留键认领
// 子实例，只是存量无键子实例本轮不作废。
func (s *RuntimeServiceImpl) resolveSubProcessVoidTarget(ctx context.Context, parent *model.WfInstance, parentNodeID string) (*subProcessVoidTarget, error) {
	target := &subProcessVoidTarget{legacyIDs: map[string]bool{}}
	targetID := ""
	if def, err := s.processDAO.Get(ctx, parent.ProcessID); err == nil && def != nil {
		for _, n := range subProcessNodeDefs(def.DefinitionJSON) {
			if n.ID == parentNodeID {
				targetID = n.Target
				break
			}
		}
	}
	if targetID != "" {
		if childDefID, ok := s.ResolveSubProcessTarget(ctx, parent.TenantID, targetID); ok {
			target.childDefID = childDefID
			target.childKey = s.processKeyOfDef(ctx, childDefID)
		}
	}
	if target.childDefID == "" {
		logrus.WithFields(logrus.Fields{"parent": parent.ID, "node": parentNodeID, "targetId": targetID}).
			Warn("subProcess target of node unresolved; voiding keyed children only")
	}
	live, err := s.instanceDAO.ListActiveByParentID(ctx, parent.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to list active subProcess children of %s: %w", parent.ID, err)
	}
	archived, err := s.hiInstanceDAO.ListByParentID(ctx, parent.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to list archived subProcess children of %s: %w", parent.ID, err)
	}
	for _, c := range append(live, archived...) {
		if _, keyed := subProcessParentNodeOf(c); keyed {
			continue
		}
		if s.subProcessChildMatches(ctx, c, parentNodeID, target.childDefID, target.childKey) {
			target.legacyIDs[c.ID] = true
		}
	}
	return target, nil
}

// VoidSubProcessChildren 作废 subProcess 节点名下的子实例，父流程退回/驳回后重走前调用。
// 重走会再次经过该节点，上一轮的子实例不能沿用：仍在运行的终止并归档，已归档的
// （已完成或已被终止）改写结束原因加上作废标记。此后节点重入时不把旧子实例当作
// 已完成而跳过，也不当作被终止而走失败边，而是重新启动子流程。
func (s *RuntimeServiceImpl) VoidSubProcessChildren(ctx context.Context, parentInstanceID, parentNodeID, reason string) error {
	if parentInstanceID == "" || parentNodeID == "" {
		return nil
	}
	parent, err := s.instanceDAO.Get(ctx, parentInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get parent instance: %w", err)
	}
	if parent == nil {
		return nil
	}
	target, err := s.resolveSubProcessVoidTarget(ctx, parent, parentNodeID)
	if err != nil {
		return err
	}
	return s.withInstanceTx(ctx, parentInstanceID, func(scope *InstanceScope) error {
		events, voided, err := s.voidSubProcessChildrenInTx(ctx, scope.Tx(), parentInstanceID, parentNodeID, target, reason)
		if err != nil {
			return err
		}
		return s.afterSubProcessChildrenVoided(scope, events, voided, ctx)
	})
}

// afterSubProcessChildrenVoided 派发子实例作废的终止事件（作废在途待办通知），并注册
// 提交后动作清掉进程内子实例到父节点的映射。事件派发走事务内通道，失败随调用方的
// 事务回调上抛。
func (s *RuntimeServiceImpl) afterSubProcessChildrenVoided(scope *InstanceScope, events []*TaskEvent, voided []string, ctx context.Context) error {
	for _, evt := range events {
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, *evt); err != nil {
			return err
		}
	}
	if len(voided) > 0 {
		ids := append([]string(nil), voided...)
		scope.AfterCommit(func() error {
			for _, id := range ids {
				s.subProcessParentNodes.Delete(id)
			}
			return nil
		})
	}
	return nil
}

// voidSubProcessChildrenInTx 作废子实例的落库部分，调用方须已持有父实例行锁。运行中
// 的子实例终止并归档（孙实例级联终止，任务与实例的结束原因同带作废标记）；已归档
// 的子实例只改写结束原因，原结束原因跟在冒号后保留。返回待派发的终止事件与被终止
// 的子实例ID，由调用方在事务提交后处理。
func (s *RuntimeServiceImpl) voidSubProcessChildrenInTx(ctx context.Context, tx *query.Query, parentID, parentNodeID string, target *subProcessVoidTarget, reason string) ([]*TaskEvent, []string, error) {
	belongs := func(c *model.WfInstance) bool {
		if target != nil && target.legacyIDs[c.ID] {
			return true
		}
		defID := ""
		if target != nil {
			defID = target.childDefID
		}
		return subProcessChildBelongsToNode(c, parentNodeID, defID)
	}
	voidReason := constants.EndReasonPrefixReturnedVoid
	if reason != "" {
		voidReason += "：" + reason
	}
	var events []*TaskEvent
	var voided []string

	liveQuery := tx.WfInstance.WithContext(ctx).
		Where(tx.WfInstance.ParentID.Eq(parentID)).
		Where(tx.WfInstance.Status.In(string(enums.InstanceStatusActive), string(enums.InstanceStatusSuspended)))
	liveDB := liveQuery.UnderlyingDB()
	var live []*model.WfInstance
	if err := liveDB.Clauses(rowLockClause(ctx, liveDB)).Find(&live).Error; err != nil {
		return nil, nil, fmt.Errorf("failed to get subProcess children of %s: %w", parentID, err)
	}
	for _, child := range live {
		if !belongs(child) {
			continue
		}
		liveAssignees, terr := s.terminateAndArchiveInstanceInTx(ctx, tx, child, voidReason, voidReason)
		if terr != nil {
			return nil, nil, terr
		}
		events = append(events, s.collectTerminatedEvents(ctx, child, liveAssignees, voidReason)...)
		s.evictStaleChain(ctx, tx, child.TenantID, child.ProcessID)
		events, terr = s.terminateChildTreeInTx(ctx, tx, child.ID, voidReason, voidReason, events)
		if terr != nil {
			return nil, nil, terr
		}
		voided = append(voided, child.ID)
	}

	archivedQuery := tx.WfHiInstance.WithContext(ctx).
		Where(tx.WfHiInstance.ParentID.Eq(parentID))
	archivedDB := archivedQuery.UnderlyingDB()
	var archived []*model.WfHiInstance
	if err := archivedDB.Clauses(rowLockClause(ctx, archivedDB)).Find(&archived).Error; err != nil {
		return nil, nil, fmt.Errorf("failed to get archived subProcess children of %s: %w", parentID, err)
	}
	for _, row := range archived {
		asInstance := &model.WfInstance{ID: row.ID, ProcessID: row.ProcessID, Variables: row.Variables, EndReason: row.EndReason}
		if !belongs(asInstance) || subprocessChildVoided(asInstance) {
			continue
		}
		marked := voidReason
		if row.EndReason != nil && *row.EndReason != "" {
			marked = constants.EndReasonPrefixReturnedVoid + "：" + *row.EndReason
		}
		if _, uerr := tx.WfHiInstance.WithContext(ctx).Where(tx.WfHiInstance.ID.Eq(row.ID)).
			Updates(map[string]interface{}{tx.WfHiInstance.EndReason.ColumnName().String(): marked}); uerr != nil {
			return nil, nil, fmt.Errorf("failed to mark subProcess child %s voided: %w", row.ID, uerr)
		}
	}
	return events, voided, nil
}

// collectChildOutputVariables 汇总子实例最终业务变量供回传父实例：instance.Variables
// 为底（含自动化节点产出回写），已完成任务变量按 EndedAt 升序叠加（后结束覆盖
// 先结束），最后剥保留键。作废的在途任务不参与——审批人未提交的草稿值不是最终
// 业务变量。保留键口径=_ 前缀（引擎命名空间，业务变量不得用 _ 开头）加审批提交
// 剥离同款（代审/兜底/加签/转办/reassign_）。纯内存不触 DAO。
// 继承自父且未被子侧修改的键原值返回，合并回父等价无操作（零感知）。
func collectChildOutputVariables(instance *model.WfInstance, tasks []*model.WfTask) map[string]interface{} {
	merged, err := ParseVariablesJSON(instance.Variables)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instance.ID).
			Warn("parse child instance variables for parent writeback failed; start from empty")
		merged = make(map[string]interface{})
	}
	completed := make([]*model.WfTask, 0, len(tasks))
	for _, t := range tasks {
		if t != nil && t.Status == string(enums.TaskStatusCompleted) {
			completed = append(completed, t)
		}
	}
	sort.SliceStable(completed, func(i, j int) bool {
		ei, ej := completed[i].EndedAt, completed[j].EndedAt
		if ei != nil && ej != nil {
			return ei.Before(*ej)
		}
		return ei != nil && ej == nil // 无结束时间的排最后
	})
	for _, task := range completed {
		tv, err := ParseVariablesJSON(task.Variables)
		if err != nil {
			logrus.WithError(err).WithField("taskId", task.ID).
				Warn("parse child task variables for parent writeback failed; skipped")
			continue
		}
		for k, v := range tv {
			merged[k] = v
		}
	}
	stripEngineReservedVars(merged)
	for k := range merged {
		if strings.HasPrefix(k, "_") {
			delete(merged, k)
		}
	}
	return merged
}

// filterParentApproverOnlyForWriteback 子流程回传前按父链各级定义剔除「仅审批人填写」
// 字段：子实例变量经继承与回传会覆盖父实例，按父 schema 逐级复检。父链读取失败时
// 原样返回，不阻断回传。
func (s *RuntimeServiceImpl) filterParentApproverOnlyForWriteback(ctx context.Context, parentInstanceID string, merged map[string]interface{}) map[string]interface{} {
	seen := map[string]bool{parentInstanceID: true}
	for id := parentInstanceID; id != "" && len(merged) > 0; {
		parent, err := s.instanceDAO.Get(ctx, id)
		if err != nil || parent == nil || parent.ProcessID == "" {
			return merged
		}
		processDef, err := s.processDAO.Get(ctx, parent.ProcessID)
		if err != nil || processDef == nil {
			return merged
		}
		if rc := processDefRuleChain(processDef); rc != nil {
			if spiFormPolicyMode(s.workflowEngine) {
				policy, perr := activeFormPolicy(s.workflowEngine)
				if perr != nil {
					logrus.WithError(perr).WithField("parentId", id).
						Warn("resolve form policy failed during subProcess writeback; skip writeback")
					return nil
				}
				in := buildFormPolicyInput(ctx, s.workflowEngine, nil, parent, processDef, rc,
					"", "", "", "start", merged)
				filtered, _, ferr := policyFilterVariables(ctx, s.workflowEngine, policy, in, deepCopyPolicyMap(merged))
				if ferr != nil {
					logrus.WithError(ferr).WithField("parentId", id).
						Warn("form policy filter failed during subProcess writeback; skip writeback")
					return nil
				}
				if filtered == nil {
					filtered = map[string]interface{}{}
				}
				if !mapsEqualPolicy(filtered, merged) {
					logrus.WithField("parentId", id).Info("strip approver-only fields from subProcess writeback")
					merged = filtered
				}
			} else {
				fields := s.effectiveFormSchemaFields(ctx, parent.TenantID, rc)
				filtered, changed := filterInitiatorApproverOnlyVarsWithRules(merged, collectFormFieldRulesFromFields(fields))
				if formPolicyShadowMode(s.workflowEngine) {
					in := buildFormPolicyInput(ctx, s.workflowEngine, nil, parent, processDef, rc,
						"", "", "", "start", merged)
					shadowFilterVariables(ctx, s.workflowEngine, in, filtered)
				}
				if changed {
					logrus.WithField("parentId", id).Info("strip approver-only fields from subProcess writeback")
					merged = filtered
				}
			}
		}
		if parent.ParentID == nil || *parent.ParentID == "" || seen[*parent.ParentID] {
			return merged
		}
		seen[*parent.ParentID] = true
		id = *parent.ParentID
	}
	return merged
}

// mergeVariablesIntoInstance 把 vars 逐键覆盖进实例 variables，并删除 removeKeys
// 列出的键（同一短事务内完成；成功回传清残留 _childEndReason 用）。
// 子→主回传与失败元数据写入共用：调用方已提交子实例事务，本函数在父行开新锁
// 事务，避免父子实例行锁嵌套死锁；父实例已终态（并发窗口）或读写失败时返回
// 错误，调用方降级告警，不回滚子实例已完成的事实。
func (s *RuntimeServiceImpl) mergeVariablesIntoInstance(ctx context.Context, instanceID string, vars map[string]interface{}, removeKeys ...string) error {
	if len(vars) == 0 && len(removeKeys) == 0 {
		return nil
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		instance, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(instanceID)).First()
		if err != nil {
			return fmt.Errorf("failed to get parent instance for variable merge: %w", err)
		}
		existing, err := ParseVariablesJSON(instance.Variables)
		if err != nil {
			return fmt.Errorf("failed to parse parent instance variables: %w", err)
		}
		for k, v := range vars {
			existing[k] = v
		}
		for _, k := range removeKeys {
			delete(existing, k)
		}
		return s.setProcessInstanceVariablesInTx(ctx, tx, instanceID, existing)
	})
}

// resolveSubProcessParentNode 解析子实例对应的父流程 subProcess 节点ID，依次取：
// 进程内映射（本副本启动的子实例）→ 子实例变量里的保留键（跨副本、重启后仍在）
// → 按子流程定义从父定义重推导（没有保留键的存量子实例）。
// 子实例完成与终止两条恢复路径共用。
func (s *RuntimeServiceImpl) resolveSubProcessParentNode(ctx context.Context, childID string, child *model.WfInstance) (string, bool) {
	if v, mok := s.subProcessParentNodes.LoadAndDelete(childID); mok {
		if node, ok := v.(string); ok && node != "" {
			return node, true
		}
	}
	if node, ok := subProcessParentNodeOf(child); ok {
		return node, true
	}
	if child == nil || child.ParentID == nil || *child.ParentID == "" {
		return "", false
	}
	return s.deriveSubProcessParentNode(ctx, *child.ParentID, child.ProcessID)
}

// resumeParentAfterChildTerminated 子实例终止后恢复父流程(子→父失败传播)。
// 子已归档到 hi_instance(ParentID/ProcessID 保留),据此推导父 subProcess 节点并 ExecuteNext 重入。
func (s *RuntimeServiceImpl) resumeParentAfterChildTerminated(ctx context.Context, childInstanceID string) {
	hi, err := s.hiInstanceDAO.GetIncludingDeleted(ctx, childInstanceID)
	if err != nil || hi == nil || hi.ParentID == nil || *hi.ParentID == "" {
		return
	}
	parentNodeID, ok := s.resolveSubProcessParentNode(ctx, childInstanceID, hi)
	if !ok {
		return
	}
	// 失败路径只回传元数据：end_reason 写入父保留键 _childEndReason，父 Failure
	// 分支据此区分审批拒绝/节点错误/撤回/终止；业务结果键不回传（失败的结果
	// 不是父流程要消费的数据）。ExecuteNext 仍传 nil。
	if hi.EndReason != nil && *hi.EndReason != "" {
		if err := s.mergeVariablesIntoInstance(ctx, *hi.ParentID, map[string]interface{}{
			constants.VarsChildEndReason: *hi.EndReason,
		}); err != nil {
			logrus.WithError(err).WithField("parentId", *hi.ParentID).
				Warn("write child end reason into parent variables failed")
		}
	}
	if s.isInstanceSuspended(ctx, *hi.ParentID) {
		logrus.WithFields(logrus.Fields{
			"instanceId": *hi.ParentID, "childId": childInstanceID,
		}).Info("subProcess child terminated while parent suspended; parent resumes on activation")
		return
	}
	if err := s.ExecuteNext(ctx, *hi.ParentID, parentNodeID, nil); err != nil {
		logrus.WithError(err).Warn("resume parent after subProcess child terminated failed")
	}
}

// isInstanceSuspended 实例是否挂起。子流程回传在父实例挂起期间不推进父实例，
// 子结果已落库，唤醒后由 ActivateProcessInstance 的 resumeCompletedSubprocesses
// 从子流程节点重入（卡死巡检被该节点自身的 Pending 任务行挡住，接不住这个态）。
func (s *RuntimeServiceImpl) isInstanceSuspended(ctx context.Context, instanceID string) bool {
	inst, err := s.instanceDAO.Get(ctx, instanceID)
	return err == nil && inst != nil && inst.Status == string(enums.InstanceStatusSuspended)
}
