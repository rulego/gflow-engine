// This file implements Recall (审批人收回): an approver revokes their own
// latest completed approval and gets a fresh pending task at the same node.
// Unlike Withdraw (发起人撤回, terminates the whole instance), recall only
// voids the recaller's own vote; peer countersign votes stay intact.

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

// recallTransparentNodeTypes 收回路径检查中可穿越的节点类型：路由网关与
// fork/join 走向取决于运行期条件但本身无业务副作用（fork/join 见
// user_task_reject.go 的类型判定，链定义中真实存在）；ccTask 是信息类
// （抄送已发不构成业务动作）。穿越按全量出边。
var recallTransparentNodeTypes = map[string]bool{
	constants.NodeTypeSwitch:        true,
	constants.NodeTypeJsSwitch:      true,
	constants.NodeTypeMsgTypeSwitch: true,
	constants.NodeTypeInclusive:     true,
	"condition":                     true,
	"fork":                          true,
	"join":                          true,
	constants.TaskTypeCCTask:        true,
	constants.NodeTypeStart:         true,
	"startTask":                     true,
}

// terminalRecallEnabled 终态收回（已完成实例整单重开）总闸：置 false 时 Recall
// 入口对已完成实例直接拒绝，详情也不再下发收回按钮位。
const terminalRecallEnabled = true

// Recall 收回（审批人撤销自己最近一条已通过的审批，重建自己的待审任务）。
// 已完成(通过)实例走 recallCompleted（窗口期内末节点审批人整单重开），
// 受 terminalRecallEnabled 总闸控制。
func (s *TaskServiceImpl) Recall(ctx context.Context, actor Actor, instanceID, reason string) error {
	ctx = bindActor(ctx, actor)
	if instanceID == "" || actor.UserID == "" {
		return fmt.Errorf("instance ID and user ID cannot be empty")
	}

	// 流程定义与开关解析放在锁外——WithInstanceTx 回调内只允许经 scope 访问 DB，
	// 而定义解析要读流程表。先无锁读实例拿 processID，锁内再以行锁快照复核状态与归属。
	inst, err := s.workflowEngine.GetRuntimeService().GetProcessInstance(ctx, ActorFromCtx(ctx), instanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if inst == nil {
		return fmt.Errorf("%w: process instance", ErrNotFound)
	}
	if u := GetUserFromCtx(ctx); u != nil && inst.TenantID != u.TenantID {
		return fmt.Errorf("%w: process instance", ErrNotFound)
	}
	// 累计收回次数上限：收回→重投→再收回可无限循环，每轮都终止/重建下游待办，
	// 会被拿来骚扰后续审批人。计数记在实例变量上，终态收回随归档变量延续。
	if maxRecall := limitsOf(s.workflowEngine).MaxRecallCountPerInstance; recallCountExhaustedAt(inst.Variables, maxRecall) {
		return fmt.Errorf("%w: 本流程累计收回次数已达上限（%d 次），无法收回", ErrValidation, maxRecall)
	}

	switch inst.Status {
	case string(enums.InstanceStatusActive):
		// 在途收回：走行锁事务
	case string(enums.InstanceStatusSuspended):
		return fmt.Errorf("%w: 流程已挂起，无法收回", ErrValidation)
	case string(enums.InstanceStatusCompleted):
		// 总闸关闭时已完成实例不可收回，直接拒绝，不进归档表查询
		if !terminalRecallEnabled {
			return fmt.Errorf("%w: 已完成的申请不支持收回", ErrValidation)
		}
		// 终态收回：实例已归档，窗口期内末节点审批人整单重开
		return s.recallCompleted(ctx, actor, inst, instanceID, reason)
	default:
		return fmt.Errorf("%w: 流程已结束，无法收回", ErrValidation)
	}

	ap, chain, err := resolveProcessActionPermissions(ctx, s.workflowEngine, inst.ProcessID)
	if err != nil {
		return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
	}
	recallAP := ap
	if spiFormPolicyMode(s.workflowEngine) {
		recallAP, err = s.policyProcessActionPermissionsSPI(ctx, inst.ProcessID, "recall")
		if err != nil {
			return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
		}
	}
	if designerDisabled(recallAP, "recall") {
		return fmt.Errorf("%w: 该流程已关闭审批人收回", ErrPermissionDenied)
	}

	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.recallInternal(ctx, scope, chain, actor.UserID, instanceID, reason)
	})
}

// defaultRecallWindowDays 终态收回窗口默认天数：窗口封顶"审批完成后下游已消费"的业务风险
const defaultRecallWindowDays = 7

// withinRecallWindow 判断已完成实例是否仍在可收回窗口内（天数按流程级
// recallWindowDays 覆盖，缺省 7 天）。
func withinRecallWindow(ap map[string]interface{}, endedAt *time.Time) bool {
	if endedAt == nil {
		return false
	}
	return time.Since(*endedAt) <= time.Duration(recallWindowDays(ap))*24*time.Hour
}

// recallWindowDays 从流程级配置解析终态收回窗口天数，非法或缺省回落 7 天。
func recallWindowDays(ap map[string]interface{}) int {
	if v, ok := ap["recallWindowDays"].(float64); ok && v > 0 && v <= 365 {
		return int(v)
	}
	return defaultRecallWindowDays
}

// recallCompleted 终态收回：已完成(通过)实例在窗口期内由末节点审批人整单
// 重开——实例复活为运行中，末节点重入按审批形态重建任务、整轮重审，新待办
// 落回末节点审批人（会签末节点为其全体投票人）；发起人与管理员无资格。
// 实例已归档，只做整单重开，不做逐票回迁。
func (s *TaskServiceImpl) recallCompleted(ctx context.Context, actor Actor, hi *model.WfInstance, instanceID, reason string) error {
	ap, _, err := resolveProcessActionPermissions(ctx, s.workflowEngine, hi.ProcessID)
	if err != nil {
		return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
	}
	recallAP := ap
	if spiFormPolicyMode(s.workflowEngine) {
		recallAP, err = s.policyProcessActionPermissionsSPI(ctx, hi.ProcessID, "recall")
		if err != nil {
			return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
		}
	}
	if designerDisabled(recallAP, "recall") {
		return fmt.Errorf("%w: 该流程已关闭审批人收回", ErrPermissionDenied)
	}
	if !withinRecallWindow(ap, hi.EndedAt) {
		return fmt.Errorf("%w: 超过可收回窗口（%d 天），无法收回", ErrValidation, recallWindowDays(ap))
	}

	lastNode, lastNodeName, voters, lastVars, err := latestCompletedNodeInHistory(ctx, s.taskDAO.Underlying(), instanceID)
	if err != nil {
		return fmt.Errorf("failed to resolve last node: %w", err)
	}
	if lastNode == "" {
		return fmt.Errorf("%w: 实例无可重开的审批节点", ErrValidation)
	}

	// 资格：仅末节点审批人（会签末节点为其全体投票人）；发起人与管理员无资格。
	// 末节点解析在前，资格认定依赖其投票人结果。
	userID := actor.UserID
	if !slices.Contains(voters, userID) {
		return fmt.Errorf("%w: 已完成的审批仅末节点审批人可收回", ErrPermissionDenied)
	}

	// 重入通道必须先确认可用:复活成功而重入失败会留下 active 但零任务的僵尸实例
	internal := s.workflowEngine.GetRuntimeServiceInternal()
	if internal == nil {
		return fmt.Errorf("%w: 引擎内部服务未注入，无法重开已完成实例", ErrValidation)
	}
	// 复活与首次 ExecuteNext 同处驱动门闩内，避免并发救援/重驱在复活期间抢先驱动
	if impl, ok := internal.(*RuntimeServiceImpl); ok {
		deferredRelease, gerr := impl.acquireDriveGates(ctx, instanceID)
		if gerr != nil {
			return fmt.Errorf("acquire recall drive gate: %w", gerr)
		}
		defer deferredRelease()
	}

	// 复活实例：同 PK 回插运行表并移除归档行。事务内先对归档行加行锁并复核
	// 状态，避免与归档删除/并发收回在「读归档态→复活」窗口里交错。
	err = s.taskDAO.Underlying().Transaction(func(tx *query.Query) error {
		hiDB := tx.WfHiInstance.WithContext(ctx).Where(tx.WfHiInstance.ID.Eq(instanceID)).UnderlyingDB()
		var locked model.WfHiInstance
		if lerr := hiDB.Clauses(rowLockClause(ctx, hiDB)).First(&locked).Error; lerr != nil {
			if errors.Is(lerr, gorm.ErrRecordNotFound) {
				return fmt.Errorf("%w: 已完成实例已变更，无法收回", ErrValidation)
			}
			return fmt.Errorf("failed to lock archived instance: %w", lerr)
		}
		if locked.Status != string(enums.InstanceStatusCompleted) {
			return fmt.Errorf("%w: 实例状态已变更，无法收回", ErrValidation)
		}
		revived := &model.WfInstance{
			ID:              hi.ID,
			ProcessID:       hi.ProcessID,
			BusinessKey:     hi.BusinessKey,
			Name:            hi.Name,
			Status:          string(enums.InstanceStatusActive),
			Variables:       stripReservedMarks(bumpRecallCount(hi.Variables)),
			CurrentActivity: hi.CurrentActivity,
			Priority:        hi.Priority,
			ParentID:        hi.ParentID,
			TenantID:        hi.TenantID,
			CreatedBy:       hi.CreatedBy,
			CreatedAt:       hi.CreatedAt,
			StartUserID:     hi.StartUserID,
		}
		if err := tx.WfInstance.WithContext(ctx).Create(revived); err != nil {
			return fmt.Errorf("failed to revive instance: %w", err)
		}
		if _, err := tx.WfHiInstance.WithContext(ctx).Where(tx.WfHiInstance.ID.Eq(instanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to remove archived instance: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to reopen completed instance: %w", err)
	}

	// 重入末节点带上最近一次完成投票的变量快照：传 nil 会让 ExecuteNext 落回
	// 实例行上的发起初值，重审人看到旧表单，重审提交后的新值也会被初值覆盖
	// 流向下游。口径与在途收回 buildRecalledTask 一致：先剥审批结果键与引擎
	// 保留标记，防重建任务带着上一轮投票结果被静默自动通过。
	recallVars, rverr := ParseVariablesJSON(stripApprovalResultKeys(lastVars))
	if rverr != nil {
		recallVars = nil
	} else {
		recallVars = StripReentrySnapshot(recallVars)
	}
	// 重入末节点重建任务。失败则整体退回归档态补偿——不补偿会留下
	// active 但零任务的僵尸实例，且在途收回通道救不了它（无 completed 任务可寻）
	if err := internal.ExecuteNext(ctx, instanceID, lastNode, recallVars); err != nil {
		if cerr := s.rearchiveCompletedInstance(ctx, s.taskDAO.Underlying(), hi, instanceID); cerr != nil {
			return fmt.Errorf("末节点重入失败且补偿失败，实例 %s 可能停留为无任务运行态需人工处理: 重入错误=%v 补偿错误=%w", instanceID, err, cerr)
		}
		return fmt.Errorf("%w: 末节点重入失败，已回滚为已完成态: %v", ErrValidation, err)
	}

	// 末节点投票人收到作废通知；重入后的新任务由组件派发 assigned 事件。
	// 放在重入成功之后：重入失败走补偿回归档态时，票没有作废，不该先发失真通知
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil {
		DispatchTaskEvent(listener, TaskEvent{
			Type:                TaskEventRecalled,
			TaskName:            lastNodeName,
			InstanceID:          instanceID,
			ProcessID:           hi.ProcessID,
			TenantID:            hi.TenantID,
			ProcessName:         hi.Name,
			StartUserID:         hi.StartUserID,
			InstanceStatusAfter: string(enums.InstanceStatusActive),
			ToUsers:             voters,
			FromUser:            userID,
			Reason:              reason,
			Timestamp:           time.Now(),
		}, ctx)
	}

	// 轨迹记录行：时间轴与打印据此在两轮审批之间渲染收回节点，否则上一轮的
	// 「已通过」原样保留、重审通过再次出现，读轨迹的人无法分辨中间发生过收回。
	// 无办理人（不进按办理人查询的已办列表），操作人进节点名，原因进意见。
	operator := actor.UserName
	if operator == "" {
		operator = userID
	}
	now := time.Now()
	recalled := string(enums.EndReasonRecalled)
	marker := &model.WfHiTask{
		ID:                s.idGenerator.GenerateTaskID(),
		ProcessInstanceID: &instanceID,
		ProcessID:         hi.ProcessID,
		Name:              "收回（" + operator + "）",
		TaskType:          constants.TaskTypeRecall,
		Status:            string(enums.TaskStatusCompleted),
		EndReason:         &recalled,
		CreatedBy:         userID,
		CreatedAt:         now,
		EndedAt:           &now,
		TenantID:          hi.TenantID,
	}
	if reason != "" {
		marker.Comment = &reason
	}
	if err := s.hiTaskDAO.Create(ctx, marker); err != nil {
		logrus.WithError(err).WithField("instanceId", instanceID).
			Warn("failed to persist recall trace row")
	}
	return nil
}

// rearchiveCompletedInstance 终态收回的补偿：把复活后的实例连同重入期间
// 可能建出的任务一并退回归档态，恢复到收回前的样子。
func (s *TaskServiceImpl) rearchiveCompletedInstance(ctx context.Context, q *query.Query, hi *model.WfInstance, instanceID string) error {
	return q.Transaction(func(tx *query.Query) error {
		tasks, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(instanceID)).Find()
		if err != nil {
			return fmt.Errorf("failed to list tasks: %w", err)
		}
		if len(tasks) > 0 {
			now := time.Now()
			rollbackReason := "收回重开失败回滚"
			his := make([]*model.WfHiTask, 0, len(tasks))
			taskIDs := make([]string, 0, len(tasks))
			for _, tk := range tasks {
				if tk.Status == string(enums.TaskStatusActive) ||
					tk.Status == string(enums.TaskStatusPending) ||
					tk.Status == string(enums.TaskStatusSuspended) {
					tk.Status = string(enums.TaskStatusTerminated)
					tk.EndedAt = &now
					tk.EndReason = &rollbackReason
				}
				his = append(his, taskToHiTask(tk))
				taskIDs = append(taskIDs, tk.ID)
			}
			if err := tx.WfHiTask.WithContext(ctx).CreateInBatches(his, archiveBatchSize); err != nil {
				return fmt.Errorf("failed to archive tasks: %w", err)
			}
			if _, err := tx.WfTaskAssignee.WithContext(ctx).Where(tx.WfTaskAssignee.TaskID.In(taskIDs...)).Delete(); err != nil {
				logrus.Warnf("recall rollback: failed to clean task assignees: %v", err)
			}
			if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(instanceID)).Delete(); err != nil {
				return fmt.Errorf("failed to delete tasks: %w", err)
			}
		}
		if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(instanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to delete revived instance: %w", err)
		}
		// hi 参数是运行表模型，归档表按完结归档的字段映射重建
		hiRow := instanceToHiInstance(hi)
		if err := tx.WfHiInstance.WithContext(ctx).Create(hiRow); err != nil {
			return fmt.Errorf("failed to restore archived instance: %w", err)
		}
		return nil
	})
}

// latestCompletedNodeInHistory 在历史任务里找最近完成的 userTask 节点（末节点）
// 及该节点全部投票人（去重，供作废通知）。节点名随任务行返回，作废通知的
// 「节点待办已随收回作废」文案需要它；最近完成行的变量快照一并带出，供
// 终态重开继承最新表单数据（会签末节点该行即父任务，持有聚合后的变量）。
// 末尾完成的是发起人的「待修改」任务时它不是审批节点，按无可重开节点处理，
// 与详情接口的收回按钮位同口径。
func latestCompletedNodeInHistory(ctx context.Context, q *query.Query, instanceID string) (string, string, []string, *string, error) {
	wt := q.WfHiTask
	var last model.WfHiTask
	err := wt.WithContext(ctx).
		Where(wt.ProcessInstanceID.Eq(instanceID)).
		Where(wt.TaskType.Eq(constants.TaskTypeUserTask)).
		Where(wt.Status.Eq(string(enums.TaskStatusCompleted))).
		Order(wt.EndedAt.Desc()).
		Limit(1).
		Scan(&last)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("failed to query last completed node: %w", err)
	}
	if last.ID == "" || last.TaskDefKey == nil || *last.TaskDefKey == "" ||
		isStarterResubmitRow(last.TaskType, last.Variables) {
		return "", "", nil, nil, nil
	}
	var rows []model.WfHiTask
	err = wt.WithContext(ctx).
		Where(wt.ProcessInstanceID.Eq(instanceID)).
		Where(wt.TaskDefKey.Eq(*last.TaskDefKey)).
		Where(wt.Status.Eq(string(enums.TaskStatusCompleted))).
		Where(wt.Assignee.IsNotNull()).
		Where(wt.Assignee.Neq("")).
		Scan(&rows)
	if err != nil {
		return "", "", nil, nil, fmt.Errorf("failed to query last node voters: %w", err)
	}
	seen := map[string]bool{}
	voters := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.Assignee == nil || seen[*r.Assignee] {
			continue
		}
		// 代审出的票与系统自动完成的票不是本人的决定，剔除后原办理人不因
		// 他人代行使而取得终态收回资格——与在途收回 evaluateRecallGuard 同口径
		if !isHumanCompletedVote(r.Variables, r.UpdatedBy) {
			continue
		}
		seen[*r.Assignee] = true
		voters = append(voters, *r.Assignee)
	}
	return *last.TaskDefKey, last.Name, voters, last.Variables, nil
}

// recallInternal 在已持有实例行锁的事务内执行 Recall 实际逻辑。
// 顺序：守卫全部通过后才动数据（终止前沿 → 归档 T → 回置父任务 → 重建任务）。
func (s *TaskServiceImpl) recallInternal(ctx context.Context, scope *InstanceScope, chain *types.RuleChain, userID, instanceID, reason string) error {
	instance, err := scope.Instances().Get(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: process instance", ErrNotFound)
	}
	if u := GetUserFromCtx(ctx); u != nil && instance.TenantID != u.TenantID {
		return fmt.Errorf("%w: process instance", ErrNotFound)
	}
	if instance.Status != string(enums.InstanceStatusActive) {
		return fmt.Errorf("%w: 流程已结束，无法收回", ErrValidation)
	}
	// 次数上限锁内复核：入口守卫读的是无锁快照，并发的 N 个收回各自越过入口
	// 后在锁内逐次 +1，缺这道复核计数可越过上限
	if recallCountExhaustedAt(instance.Variables, limitsOf(s.workflowEngine).MaxRecallCountPerInstance) {
		return fmt.Errorf("%w: 收回次数已达上限", ErrValidation)
	}

	taskDAO := scope.Tasks()
	hiTaskDAO := scope.HiTasks()
	tasks, err := listAllInstanceTasksTx(ctx, taskDAO, instanceID)
	if err != nil {
		return fmt.Errorf("failed to list instance tasks: %w", err)
	}

	t := findRecallableCompletedTask(tasks, userID)
	if t == nil {
		return fmt.Errorf("%w: 当前没有可收回的审批记录", ErrValidation)
	}
	// completed 但 ended_at 为空的异常行无法与任何记录比先后，终止方向也会失向
	// （前沿任务不被终止 → 双停泊），直接拒绝
	if t.EndedAt == nil {
		return fmt.Errorf("%w: 当前没有可收回的审批记录", ErrValidation)
	}
	if err := evaluateRecallGuard(tasks, t, chain); err != nil {
		return err
	}

	now := time.Now()
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}

	// 收回计数随本次事务落实例变量（见 Recall 入口的上限守卫）
	instance.Variables = bumpRecallCount(instance.Variables)
	if err := scope.Instances().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to update instance recall count: %w", err)
	}

	// 终止前沿任务：T 完成之后创建的全部在途任务（下一节点的待办、顺序会签
	// 的在途子任务）。created_at 用 >= 是防 datetime(3) 同毫秒截断——本节点
	// 旧任务都创建于 T 完成之前，>= 不会误伤。
	// 两段式执行：先定终止集，再豁免"同节点存活同伴的加签子任务"——同伴的
	// 任务创建于 T 之前不在终止集，其加签子任务虽 created_at 晚于 T，但归属
	// 同伴的在途审批，不随本次收回作废。
	endReason := constants.EndReasonPrefixRecall
	if reason != "" {
		endReason = fmt.Sprintf("%s：%s", constants.EndReasonPrefixRecall, reason)
	}
	termIDs := map[string]bool{}
	for _, x := range tasks {
		if x.ID == t.ID || !recallInFlight(x.Status) {
			continue
		}
		if t.EndedAt == nil || x.CreatedAt.Before(*t.EndedAt) {
			continue
		}
		termIDs[x.ID] = true
	}
	for _, x := range tasks {
		if !termIDs[x.ID] || x.ParentID == nil || *x.ParentID == "" {
			continue
		}
		for _, p := range tasks {
			if p.ID == *x.ParentID && !termIDs[p.ID] && p.TaskDefKey == t.TaskDefKey {
				delete(termIDs, x.ID)
				break
			}
		}
	}
	// 前沿候选池待认领任务无 assignee，通知对象直查 person 候选展开；
	// 角色/部门候选的成员展开依赖身份服务，跟随待办消失不强求逐人可达
	termIDList := make([]string, 0, len(termIDs))
	for id := range termIDs {
		termIDList = append(termIDList, id)
	}
	candidateUsers := make([]string, 0)
	if len(termIDList) > 0 {
		var cands []*model.WfTaskAssignee
		aq := scope.Tx().WfTaskAssignee
		if err := aq.WithContext(ctx).
			Where(aq.TaskID.In(termIDList...)).
			Where(aq.EntityType.Eq(string(enums.EntityTypePerson))).
			Scan(&cands); err == nil {
			for _, c := range cands {
				if c != nil && c.EntityID != "" {
					candidateUsers = append(candidateUsers, c.EntityID)
				}
			}
		}
	}
	notifyUsers := make([]string, 0, len(termIDs)+len(candidateUsers))
	notifyUsers = append(notifyUsers, candidateUsers...)
	for _, x := range tasks {
		if !termIDs[x.ID] {
			continue
		}
		if x.Assignee != nil && *x.Assignee != "" {
			notifyUsers = append(notifyUsers, *x.Assignee)
		}
		// 被委派任务的原审批人待办同样消失，一并通知
		if x.Owner != nil && *x.Owner != "" && (x.Assignee == nil || *x.Assignee != *x.Owner) {
			notifyUsers = append(notifyUsers, *x.Owner)
		}
		x.Status = string(enums.TaskStatusTerminated)
		x.EndedAt = &now
		x.EndReason = &endReason
		x.UpdatedBy = &username
		x.UpdatedAt = &now
		if err := taskDAO.Update(ctx, x); err != nil {
			return fmt.Errorf("failed to terminate frontier task: %w", err)
		}
		if herr := hiTaskDAO.Create(ctx, taskToHiTask(x)); herr != nil {
			return fmt.Errorf("failed to archive frontier task: %w", herr)
		}
		if err := taskDAO.Delete(ctx, x.ID); err != nil {
			return fmt.Errorf("failed to delete frontier task: %w", err)
		}
	}

	// T 归档：status 保持 completed、end_reason 置 recalled——审批历史据此显示
	// 「已收回」，与通过/拒绝同属 end_reason 口径
	recallMark := string(enums.EndReasonRecalled)
	t.EndReason = &recallMark
	t.UpdatedBy = &username
	t.UpdatedAt = &now
	if herr := hiTaskDAO.Create(ctx, taskToHiTask(t)); herr != nil {
		return fmt.Errorf("failed to archive recalled task: %w", herr)
	}
	if err := taskDAO.Delete(ctx, t.ID); err != nil {
		return fmt.Errorf("failed to delete recalled task: %w", err)
	}

	// 会签/票签父任务在节点完成时被置 completed；收回后节点重新未决，回置 active。
	// ended_at/end_reason 要清成 NULL，GORM 结构体更新不写零值字段，须用 map Updates
	if t.ParentID != nil && *t.ParentID != "" {
		// 父行读取失败必须让收回整体失败：吞掉错误会让父行留在 completed，
		// 之后重建的子票完成时撞上"父任务已完成"直接跳过推进，节点永远收不了口。
		// 父行不存在（Get 返回 nil）仍按孤儿子票处理，不做回置
		p, perr := taskDAO.Get(ctx, *t.ParentID)
		if perr != nil {
			return fmt.Errorf("failed to load countersign parent on recall: %w", perr)
		}
		if p != nil && p.Status == string(enums.TaskStatusCompleted) {
			updates := map[string]interface{}{
				"status":     string(enums.TaskStatusActive),
				"ended_at":   nil,
				"end_reason": nil,
				"updated_by": username,
				"updated_at": now,
			}
			// 第一轮会签已把子任务的 approved/comment 合并进父任务变量，不清掉
			// 会残留到第二轮（merge 是覆盖写，最终值取决于子任务遍历序）
			if stripped := stripCountersignMergedKeys(p.Variables); stripped != p.Variables {
				updates["variables"] = stripped
			}
			if _, uerr := scope.Tx().WfTask.WithContext(ctx).
				Where(scope.Tx().WfTask.ID.Eq(*t.ParentID)).
				Updates(updates); uerr != nil {
				return fmt.Errorf("failed to revert parent task: %w", uerr)
			}
			// 阈值达成时被终止的同侪子任务一并复活：他们既丢了补票机会，
			// 缺席还会缩小重判的分母（percent/count 规则下可翻转结论）
			for _, x := range tasks {
				if x.ID == t.ID || x.ParentID == nil || *x.ParentID != *t.ParentID {
					continue
				}
				if x.Status != string(enums.TaskStatusTerminated) || x.EndReason == nil ||
					*x.EndReason != countersignThresholdEndReason {
					continue
				}
				siblingUpdates := map[string]interface{}{
					"status":     string(enums.TaskStatusActive),
					"ended_at":   nil,
					"end_reason": nil,
					"updated_by": username,
					"updated_at": now,
				}
				if _, uerr := scope.Tx().WfTask.WithContext(ctx).
					Where(scope.Tx().WfTask.ID.Eq(x.ID)).
					Updates(siblingUpdates); uerr != nil {
					return fmt.Errorf("failed to revive countersign sibling task: %w", uerr)
				}
			}
		}
	}

	// 重建收回人的待审任务；重审完成走节点既有完成判定推进，无需链路跳转
	recreated := buildRecalledTask(s.idGenerator, t, userID, username, recalledDueDate(chain, t.TaskDefKey, t.DueDate, now), now)
	if err := taskDAO.Create(ctx, recreated); err != nil {
		return fmt.Errorf("failed to recreate recalled task: %w", err)
	}

	// 当前节点回拨到被收回节点：重建绕过任务创建切面，currentActivity 仍指向
	// 已作废的前沿节点，列表「当前节点」显示失真；重驱动/强制恢复从该节点
	// 重入会凭空重建下游待办、破坏合流语义
	if err := scope.Instances().SetCurrentActivity(ctx, instanceID, recreated.TaskDefKey); err != nil {
		return fmt.Errorf("failed to rewind current activity: %w", err)
	}

	listener := s.workflowEngine.GetTaskEventListener()
	if listener != nil {
		evtTaskID := recreated.ID
		evtDefKey := recreated.TaskDefKey
		evtParentID := ""
		if recreated.ParentID != nil {
			evtParentID = *recreated.ParentID
		}
		evtName := recreated.Name
		evtProcessID := recreated.ProcessID
		evtTenantID := instance.TenantID
		evtProcessName := instance.Name
		evtStartUser := instance.StartUserID
		evtInstStatus := instance.Status
		evtToUsers := uniqueStrings(notifyUsers)
		evtFrom := userID
		recalledEvt := TaskEvent{
			Type:                TaskEventRecalled,
			TaskID:              evtTaskID,
			TaskDefKey:          evtDefKey,
			ParentTaskID:        evtParentID,
			InstanceID:          instanceID,
			ProcessID:           evtProcessID,
			TenantID:            evtTenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            evtName,
			ToUsers:             evtToUsers,
			FromUser:            evtFrom,
			Reason:              reason,
			Timestamp:           time.Now(),
		}
		// 重建任务沿用 assigned 事件；Reason 标注收回缘由，通知与收回前的
		// 首张待办区分开
		reassignedEvt := TaskEvent{
			Type:                TaskEventAssigned,
			TaskID:              evtTaskID,
			TaskDefKey:          evtDefKey,
			ParentTaskID:        evtParentID,
			InstanceID:          instanceID,
			ProcessID:           evtProcessID,
			TenantID:            evtTenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            evtName,
			ToUsers:             []string{evtFrom},
			FromUser:            evtFrom,
			Reason:              constants.EndReasonPrefixRecall + "，重新待审",
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, recalledEvt); err != nil {
			return err
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, reassignedEvt); err != nil {
			return err
		}
	}
	return nil
}

// findRecallableCompletedTask 返回 userID 最近一条已完成的 userTask 办理记录
// （会签/票签为子任务，父任务行无办理人天然不会命中）。发起人的「待修改」任务
// 不是审批票，不构成可收回的记录。
func findRecallableCompletedTask(tasks []*model.WfTask, userID string) *model.WfTask {
	var latest *model.WfTask
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeUserTask ||
			t.Status != string(enums.TaskStatusCompleted) {
			continue
		}
		if IsStarterResubmitTask(t) {
			continue
		}
		if t.Assignee == nil || *t.Assignee != userID {
			continue
		}
		if latest == nil || endedAtAfter(t, latest) {
			latest = t
		}
	}
	return latest
}

// evaluateRecallGuard 收回守卫（写路径与详情权限位共用，只读不改数据）：
// 代审票 → 系统自动完成票 → 更晚办理记录 → 停泊 → 自动化路径，任一不过即拒绝。
func evaluateRecallGuard(tasks []*model.WfTask, t *model.WfTask, chain *types.RuleChain) error {
	// 代审出的票不可收回：票已由管理员行使且带 proxy 标记，异议走管理员
	// （终态收回/终止）；写路径与详情按钮共用此守卫，一处拦截两处生效
	if hasProxyMark(t) {
		return fmt.Errorf("%w: 该审批由管理员代审，无法收回", ErrValidation)
	}
	// 系统自动完成的票（emptyApproverPolicy/selfApproval 的自动通过）不是人的
	// 决定：收回会把无人参与的通过变成收回人的个人待办，可无限拖延流程。
	// UpdatedBy 落的是完成动作操作人，人工审批写真实姓名，内部自动完成固定 system
	if t.UpdatedBy != nil && *t.UpdatedBy == constants.UserSystem {
		return fmt.Errorf("%w: 该审批由系统自动完成，无法收回", ErrValidation)
	}
	for _, x := range tasks {
		if x == nil || x.ID == t.ID {
			continue
		}
		if x.TaskType != constants.TaskTypeUserTask || x.Status != string(enums.TaskStatusCompleted) {
			continue
		}
		if !endedAtAfter(x, t) {
			continue
		}
		if inSameCountersignRound(t, x) {
			continue
		}
		return fmt.Errorf("%w: 存在更晚的办理记录，无法收回", ErrValidation)
	}

	parked := false
	for _, x := range tasks {
		if x != nil && x.TaskType == constants.TaskTypeUserTask && recallInFlight(x.Status) {
			// 候选池待认领同样是合法停泊（下一节点"无人办理"含未认领）；
			// 自动化在途窗口无任何任务行，仍被此校验挡住
			parked = true
			break
		}
	}
	if !parked {
		return fmt.Errorf("%w: 流程未停留在审批节点，无法收回", ErrValidation)
	}

	return checkRecallPath(chain, t.TaskDefKey)
}

// recallInFlight 收回口径的在途任务态：active/pending 之外，任务级 suspended
// 同样算在途，前沿清扫与停泊校验都须包含它。
func recallInFlight(status string) bool {
	switch status {
	case string(enums.TaskStatusActive),
		string(enums.TaskStatusPending),
		string(enums.TaskStatusSuspended):
		return true
	}
	return false
}

// inSameCountersignRound 判断 x 是否与 T 同属一个会签轮次：同父的并行同侪子任务，
// 或 T 自己的父任务行（父任务归档时间晚于子任务，完成时间不代表有人办理）。
func inSameCountersignRound(t, x *model.WfTask) bool {
	if t.ParentID == nil || *t.ParentID == "" {
		return false
	}
	if x.ID == *t.ParentID {
		return true
	}
	return x.ParentID != nil && *x.ParentID == *t.ParentID
}

func endedAtAfter(a, b *model.WfTask) bool {
	if a.EndedAt == nil {
		return false
	}
	if b.EndedAt == nil {
		return true
	}
	return a.EndedAt.After(*b.EndedAt)
}

// checkRecallPath 从 T 的节点向前遍历链定义：T 完成后链路已推进，停泊点
// 之前若途经自动化节点，收回会重放机器动作。userTask/end 截断；路由与
// 抄送按全量出边穿越（switch 的分支出边类型不是 Success）；未知类型拒绝。
func checkRecallPath(chain *types.RuleChain, fromDefKey string) error {
	if chain == nil || len(chain.Metadata.Nodes) == 0 {
		return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
	}
	nodeByID := make(map[string]*types.RuleNode, len(chain.Metadata.Nodes))
	for _, n := range chain.Metadata.Nodes {
		nodeByID[n.Id] = n
	}
	if _, ok := nodeByID[fromDefKey]; !ok {
		return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
	}
	// 种子只沿 Success 边；透明节点穿越用全量出边，分支后的自动化节点
	// 才不会被漏看。
	successors := make(map[string][]string)
	allSuccessors := make(map[string][]string)
	for _, conn := range chain.Metadata.Connections {
		allSuccessors[conn.FromId] = append(allSuccessors[conn.FromId], conn.ToId)
		if conn.Type == types.Success || conn.Type == "" {
			successors[conn.FromId] = append(successors[conn.FromId], conn.ToId)
		}
	}

	visited := map[string]bool{fromDefKey: true}
	queue := make([]string, 0, len(successors[fromDefKey]))
	for _, id := range successors[fromDefKey] {
		if !visited[id] {
			visited[id] = true
			queue = append(queue, id)
		}
	}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		node, ok := nodeByID[id]
		if !ok {
			// 连接指向不存在的节点属畸形定义，fail-closed
			return fmt.Errorf("%w: 流程定义不可用，无法收回", ErrValidation)
		}
		switch {
		case node.Type == constants.NodeTypeUserTask || node.Type == constants.NodeTypeEnd:
			// 停泊点或终点：流程停在人工任务上，该路径安全
		case recallTransparentNodeTypes[node.Type]:
			for _, next := range allSuccessors[id] {
				if !visited[next] {
					visited[next] = true
					queue = append(queue, next)
				}
			}
		default:
			return fmt.Errorf("%w: 审批之后存在自动化节点，无法收回", ErrValidation)
		}
	}
	return nil
}

// buildRecalledTask 从 T 的快照重建收回人的待审任务。到期时间由 recalledDueDate 计算；
// variables 剔除 approved/comment 约定键——Complete 会消费它们，残留会让重建任务带着
// 旧投票结果被静默自动通过；_sequentialAssignees 缓存保留，顺序会签推进依赖。
func buildRecalledTask(gen IDGenerator, t *model.WfTask, userID, username string, due *time.Time, now time.Time) *model.WfTask {
	assignee := userID
	return &model.WfTask{
		ID:                gen.GenerateTaskID(),
		ProcessInstanceID: t.ProcessInstanceID,
		ProcessID:         t.ProcessID,
		ParentID:          t.ParentID,
		TaskDefKey:        t.TaskDefKey,
		Name:              t.Name,
		Description:       t.Description,
		FormKey:           t.FormKey,
		TaskType:          t.TaskType,
		Status:            string(enums.TaskStatusActive),
		Assignee:          &assignee,
		Owner:             t.Owner,
		Priority:          t.Priority,
		DueDate:           due,
		Variables:         stripReservedMarks(stripApprovalResultKeys(t.Variables)),
		SequenceOrder:     t.SequenceOrder,
		ApprovalType:      t.ApprovalType,
		ApprovalRule:      t.ApprovalRule,
		TenantID:          t.TenantID,
		CreatedBy:         username,
		CreatedAt:         now,
	}
}

// recalledDueDate 收回重建任务的到期时间：原任务未到期沿用原值（收回不延长节点限时）；
// 已过期的按节点配置重新计时，否则重建任务一创建即过期，会被下一轮超时巡检自动处理。
// 原任务没有到期时间或节点未配超时时保持原值。
func recalledDueDate(chain *types.RuleChain, nodeID string, original *time.Time, now time.Time) *time.Time {
	if original == nil || original.After(now) {
		return original
	}
	minutes := nodeTimeoutMinutes(chain, nodeID)
	if minutes <= 0 {
		return original
	}
	due := now.Add(time.Duration(minutes) * time.Minute)
	return &due
}

// nodeTimeoutMinutes 节点配置的超时时长（分钟），timeout 与存量 timeoutPolicy 两个键
// 都认；没配或读不到返回 0。
func nodeTimeoutMinutes(chain *types.RuleChain, nodeID string) int {
	if chain == nil {
		return 0
	}
	for _, node := range chain.Metadata.Nodes {
		if node == nil || node.Id != nodeID {
			continue
		}
		if v, ok := nodeTimeoutPolicy(node)["dueInMinutes"].(float64); ok {
			return int(v)
		}
		return 0
	}
	return 0
}

func stripApprovalResultKeys(vars *string) *string {
	m, err := ParseVariablesJSON(vars)
	// 解析失败宁可丢掉全部变量（顺序缓存可由候选人配置重解析兜底），
	// 也不能原样放行——残留 approved=true 会让重建任务被旧投票静默自动通过
	if err != nil || len(m) == 0 {
		return nil
	}
	changed := false
	for _, key := range []string{constants.VarsApproved, constants.VarsComment} {
		if _, ok := m[key]; ok {
			delete(m, key)
			changed = true
		}
	}
	if !changed {
		return vars
	}
	if len(m) == 0 {
		return nil
	}
	out, err := json.Marshal(m)
	if err != nil {
		return nil
	}
	s := string(out)
	return &s
}

// stripReservedMarks 剥离重建变量里的引擎保留标记键：上一轮的代审/兜底/改派
// 留痕带进新一轮，会被兜底钩子按陈旧缘由自动通过、误标时间线并误拦再次
// 收回。_starter 例外，它是要沿用的组织快照，剥掉重开后组织条件全部失效。
// 前缀感知口径（IsTaskMarkVarKey）：reassign_* 是前缀族规格，精确键清单不含它。
// 解析失败原样返回。
func stripReservedMarks(vars *string) *string {
	m, err := ParseVariablesJSON(vars)
	if err != nil || len(m) == 0 {
		return vars
	}
	changed := false
	for key := range m {
		if key == constants.VarsStarter || !constants.IsTaskMarkVarKey(key) {
			continue
		}
		delete(m, key)
		changed = true
	}
	if !changed {
		return vars
	}
	out, merr := json.Marshal(m)
	if merr != nil {
		return vars
	}
	s := string(out)
	return &s
}

// hasProxyMark 任务变量是否带管理员代审标记（ProxyAudit 写入 proxy_operator）。
// 解析失败按带标记处理：变量损坏时无法证明未被代审，放行收回会覆盖代审事实。
// 变量为空即未代审（ProxyAudit 必写标记），不受影响。
func hasProxyMark(t *model.WfTask) bool {
	if t == nil {
		return false
	}
	return varsHaveProxyMark(t.Variables)
}

func varsHaveProxyMark(vars *string) bool {
	if vars == nil || *vars == "" {
		return false
	}
	m, err := ParseVariablesJSON(vars)
	if err != nil {
		return true
	}
	if v, ok := m[constants.VarsProxyOperator].(string); ok {
		return v != ""
	}
	return false
}

// isHumanCompletedVote 已完成的办理记录是否本人的人工决定：代审出的票
// （proxy_operator 标记）与系统自动完成票（UpdatedBy=system）不算，原办理人
// 不得据此取得收回资格。与在途收回 evaluateRecallGuard 的两类拒绝同口径，
// 供终态收回资格（写路径 voters 与详情按钮位）共用。
func isHumanCompletedVote(vars, updatedBy *string) bool {
	if varsHaveProxyMark(vars) {
		return false
	}
	return updatedBy == nil || *updatedBy != constants.UserSystem
}

// listAllInstanceTasksTx 行锁事务内翻页取全单实例任务集。守卫（更晚办理记录、
// 停泊判定）、前沿终止集、加签豁免共用这一份快照——默认 pageSize=10 会在
// 会签/加签/驳回回跳重跑场景截断，截掉的恰是守卫要看的更晚记录与该终止的
// 前沿任务，收回因此双向失真（误拒或误放行+幽灵待办）。
func listAllInstanceTasksTx(ctx context.Context, taskDAO TaskStore, instanceID string) ([]*model.WfTask, error) {
	return listAllTasks(ctx, taskDAO, &dto.TaskQuery{InstanceID: &instanceID})
}

// recallCountExhausted 实例累计收回次数是否已达默认上限（兼容旧调用/测试）。
func recallCountExhausted(vars *string) bool {
	return recallCountExhaustedAt(vars, constants.MaxRecallCountPerInstance)
}

// recallCountExhaustedAt 实例累计收回次数是否已达给定上限。解析失败按已达上限处理，
// 防损坏变量绕过收回上限；变量为空即从未收回，放行。
func recallCountExhaustedAt(vars *string, limit int) bool {
	if vars == nil || *vars == "" {
		return false
	}
	m, err := ParseVariablesJSON(vars)
	if err != nil {
		return true
	}
	if v, ok := m[constants.VarsRecallCount].(float64); ok {
		return int(v) >= limit
	}
	return false
}

// bumpRecallCount 实例变量累计收回次数 +1（解析失败按 0 起算重建设）。
func bumpRecallCount(vars *string) *string {
	m, _ := ParseVariablesJSON(vars)
	if m == nil {
		m = map[string]interface{}{}
	}
	cur := 0
	if v, ok := m[constants.VarsRecallCount].(float64); ok {
		cur = int(v)
	}
	m[constants.VarsRecallCount] = cur + 1
	out, err := json.Marshal(m)
	if err != nil {
		return vars
	}
	s := string(out)
	return &s
}

// stripCountersignMergedKeys 清除会签合并写入父任务变量的审批结果键。与
// stripApprovalResultKeys 的差异：解析失败原样返回——父任务变量承载全单业务
// 数据，不能因 JSON 损坏被清空。
func stripCountersignMergedKeys(vars *string) *string {
	m, err := ParseVariablesJSON(vars)
	if err != nil || len(m) == 0 {
		return vars
	}
	changed := false
	for _, key := range []string{constants.VarsApproved, constants.VarsComment} {
		if _, ok := m[key]; ok {
			delete(m, key)
			changed = true
		}
	}
	if !changed {
		return vars
	}
	out, merr := json.Marshal(m)
	if merr != nil {
		return vars
	}
	s := string(out)
	return &s
}
