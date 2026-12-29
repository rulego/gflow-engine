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
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// memberResolverFunc 把候选 ID（角色/部门）展开为用户 ID 列表
type memberResolverFunc func(ctx context.Context, tenantID, candidateID string) ([]string, error)

// createUserTasks 创建用户任务
func (n *UserTaskNode) createUserTasks(ctx types.RuleContext, processInstanceID string, msg types.RuleMsg) error {
	// 同步实例"当前节点"监控字段（仅 active 实例生效）：管理端列表依赖它展示流程位置。
	// 失败只告警，不阻塞任务创建。
	if n.RuntimeService != nil && processInstanceID != "" {
		if err := n.RuntimeService.UpdateInstanceCurrentActivity(ctx.GetContext(), processInstanceID, n.GetSelfId()); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instance_id": processInstanceID,
				"node_id":     n.GetSelfId(),
			}).Warn("update instance currentActivity failed; task creation continues")
		}
	}
	// 解析任务变量
	variables := extractVariables(ctx, msg)

	// 到期时间：timeout.dueInMinutes 相对任务创建时刻（未配置或非法为 nil）
	dueDate := n.resolveDueDate()
	tenantID := metaValue(msg, constants.KeyTenantID)
	owner := metaValue(msg, constants.KeyOwner)
	// 解析审批人：原始名单用于判定候选池是否命中自审，assignees 为自审处理后的生效名单
	rawAssignees, assignees, err := n.resolveAssigneesForCreate(ctx.GetContext(), tenantID, owner, variables)
	if err != nil {
		return fmt.Errorf("failed to resolve assignees: %w", err)
	}

	processID := n.getProcessID(msg)
	// 组池类型（role/dept 等）在 single/any 模式下建认领任务而非每人一条，
	// 组池语义由解析策略声明
	poolGroups := approverPoolGroups(&n.Config.Approver)
	// 组池命中自审（发起人在原始成员中且 skip/委托类）：改用过滤/替换后的名单
	// 落 person 候选池，避免被过滤的发起人仍以组成员身份认领自批。
	// 过滤后为空走兜底（park 等）时同样要带这个标记，不能把原始组池写回去。
	poolOverridden := len(poolGroups) > 0 && n.poolSelfApprovalActive(owner, rawAssignees)
	// 审批人解析为空：按节点 emptyApproverPolicy 兜底（转租户管理员/自动通过/挂起）；
	// 仅成员集合为空走此分支，解析报错仍按失败处理。
	if len(assignees) == 0 {
		return n.handleEmptyApprovers(ctx, processInstanceID, processID, tenantID, owner, variables, dueDate, poolOverridden)
	}
	// 根据审批类型创建任务
	switch enums.ApprovalType(n.Config.ApproveMode) {
	case enums.ApprovalTypeSingle:
		// 单人审批：只创建一个任务，分配给第一个审批人
		if len(poolGroups) > 0 {
			// 自审=自动通过且发起人在候选池成员中：建发起人本人的直派任务，由
			// autoApproveOwnerTasks 锁外自动通过；否则保持候选池认领语义。
			if n.poolAutoApproveOwner(owner, rawAssignees) {
				return n.createPoolAutoApproveOwnerTask(ctx, processInstanceID, processID, tenantID, owner, variables, dueDate)
			}
			if poolOverridden {
				return n.createClaimTaskWithCandidates(ctx, processInstanceID, processID, tenantID, assignees, variables, dueDate, "")
			}
			return n.createClaimTask(ctx, processInstanceID, processID, tenantID, variables, dueDate, poolGroups)
		}
		// 指派期改投：自审处理之后、建任务之前对生效办理人询问一次
		redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, assignees)
		task, err := n.createSingleTask(ctx, processInstanceID, processID, tenantID, assignees[0], variables, dueDate, "")
		if err != nil {
			return err
		}
		n.applyRedirects(ctx, tenantID, task, redirects)
		return nil
	case enums.ApprovalTypeAny:
		// 或签：创建多个任务，每个审批人一个
		if len(poolGroups) > 0 {
			if n.poolAutoApproveOwner(owner, rawAssignees) {
				return n.createPoolAutoApproveOwnerTask(ctx, processInstanceID, processID, tenantID, owner, variables, dueDate)
			}
			if poolOverridden {
				return n.createClaimTaskWithCandidates(ctx, processInstanceID, processID, tenantID, assignees, variables, dueDate, "")
			}
			return n.createClaimTask(ctx, processInstanceID, processID, tenantID, variables, dueDate, poolGroups)
		}
		// 指派期改投：候选池认领型任务无人可替换，不过改投；person 任务逐张过
		redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, assignees)
		return n.createMultiTasks(ctx, processInstanceID, processID, tenantID, assignees, variables, dueDate, redirects)
	case enums.ApprovalTypeSequential:
		// 顺序审批：先创建第一个审批任务，审批人列表写入变量缓存，
		// 后续 OnMsg 按同一顺序创建下一个任务。推进缓存保留原始名单，
		// 每一环在建任务时刻各自询问改投
		redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, assignees[:1])
		variables[constants.KeySequentialAssignees] = assignees
		task, err := n.createSingleTask(ctx, processInstanceID, processID, tenantID, assignees[0], variables, dueDate, "")
		if err != nil {
			return err
		}
		n.applyRedirects(ctx, tenantID, task, redirects)
		return nil
	case enums.ApprovalTypeCountersign:
		// 会签：创建多个任务，需要所有人都审批
		redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, assignees)
		return n.createCountersignTasks(ctx, processInstanceID, processID, tenantID, assignees, variables, dueDate, n.approvalRule, redirects)
	case enums.ApprovalTypeVote:
		// 票签：复用会签父+子结构，按 approvalRule 阈值(majority/percent/count)判定，达到阈值即结束剩余子任务
		redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, assignees)
		return n.createCountersignTasks(ctx, processInstanceID, processID, tenantID, assignees, variables, dueDate, n.approvalRule, redirects)
	default:
		return fmt.Errorf("unsupported approval type: %s", n.Config.ApproveMode)
	}
}

// poolAutoApproveOwner 组池 single/any 是否命中发起人自审自动通过：策略为
// autoApprove 且发起人在原始成员中。候选池认领任务没有 assignee，不命中
// autoApproveOwnerTasks，因此命中时改走发起人直派任务（见
// createPoolAutoApproveOwnerTask）。
func (n *UserTaskNode) poolAutoApproveOwner(owner string, rawAssignees []string) bool {
	if owner == "" || enums.SelfApprovalType(n.Config.SelfApproval) != enums.SelfApprovalTypeAutoApprove {
		return false
	}
	for _, id := range rawAssignees {
		if id == owner {
			return true
		}
	}
	return false
}

// createPoolAutoApproveOwnerTask 为组池单签/或签的自审自动通过创建发起人直派任务。
// 任务创建后由 autoApproveOwnerTasks 自动完成并推进流程；改投规则与直派路径一致。
func (n *UserTaskNode) createPoolAutoApproveOwnerTask(ctx types.RuleContext, processInstanceID, processID, tenantID, owner string, variables map[string]interface{}, dueDate *time.Time) error {
	redirects := n.resolveRedirectPlan(ctx.GetContext(), tenantID, owner, variables, []string{owner})
	task, err := n.createSingleTask(ctx, processInstanceID, processID, tenantID, owner, variables, dueDate, "")
	if err != nil {
		return err
	}
	n.applyRedirects(ctx, tenantID, task, redirects)
	return nil
}

// createSingleTask 创建单个任务，返回建出的任务（指派期改投按任务换手）。
// reason 非空时随 TaskEventAssigned 透传（兜底路径注明转交缘由；常规创建传空）。
func (n *UserTaskNode) createSingleTask(ctx types.RuleContext, processInstanceID, processID, tenantID, assignee string, variables map[string]interface{}, dueDate *time.Time, reason string) (*model.WfTask, error) {
	desc := n.TaskDescription
	vars := serializeVariables(variables)
	task := &model.WfTask{
		ProcessInstanceID: &processInstanceID,
		ProcessID:         processID,
		TaskDefKey:        n.GetSelfId(),
		TaskType:          UserTaskNodeType,
		Name:              n.TaskName,
		Description:       &desc,
		Status:            string(enums.TaskStatusActive),
		Assignee:          &assignee,
		Variables:         &vars,
		ApprovalType:      n.Config.ApproveMode,
		ApprovalRule:      &n.approvalRule,
		TenantID:          tenantID,
		FormKey:           formKeyPtr(n.Config.FormKey),
		CreatedBy:         constants.UserSystem,
		CreatedAt:         time.Now(),
		DueDate:           dueDate,
	}

	_, err := n.TaskService.CreateTask(ctx.GetContext(), service.SystemActor(), task)
	if err != nil {
		return nil, err
	}
	// 触发任务分配事件
	n.fireTaskEvent(ctx.GetContext(), service.TaskEvent{
		Type:       service.TaskEventAssigned,
		TaskID:     task.ID,
		TaskDefKey: task.TaskDefKey,
		InstanceID: processInstanceID,
		ProcessID:  processID,
		TenantID:   tenantID,
		TaskName:   n.GetSelfName(),
		ToUsers:    []string{assignee},
		FromUser:   operatorFromCtx(ctx.GetContext()),
		Reason:     reason,
		Timestamp:  time.Now(),
	})
	return task, nil
}

// createMultiTasks 创建多个任务（多人审批）。redirects 为指派期改投名单
// （nil=无改投），换手在 Assigned 事件派发后执行。
// 部分创建失败时删除本次已创建的任务，避免部分参与者已收到待办而节点整体失败。
func (n *UserTaskNode) createMultiTasks(ctx types.RuleContext, processInstanceID, processID, tenantID string, assignees []string, variables map[string]interface{}, dueDate *time.Time, redirects redirectPlan) error {
	// 建票前统一去重（保序）：去重只在内置审批人解析器里做，宿主自定义
	// ApproverResolver 返回重复用户时会出现同人双票，虚增票签分母且改变阈值结论；
	// 与部署期 voteRule 校验的去重口径同源。
	assignees = dedupeIDs(assignees)
	desc := n.TaskDescription
	vars := serializeVariables(variables)
	createdIDs := make([]string, 0, len(assignees))
	// 实例上下文对各被指派人相同，循环外取一次预填，免逐任务回查实例
	evtProcessName, evtStartUser, evtInstStatus := "", "", ""
	if n.TaskEventListener != nil {
		if p, ok := n.TaskService.(service.TaskEventContextProvider); ok {
			if name, starter, status, err := p.GetInstanceEventContext(ctx.GetContext(), processInstanceID); err == nil {
				evtProcessName, evtStartUser, evtInstStatus = name, starter, status
			} else {
				logrus.WithError(err).Debugf("node %s: instance context backfill failed for multi-task events", n.GetSelfId())
			}
		}
	}
	createdTasks := make([]*model.WfTask, 0, len(assignees))
	for _, assignee := range assignees {
		// 多任务与节点同名，办理人靠 assignee 区分；旧数据 _序号 后缀由详情展示时还原
		task := &model.WfTask{
			ProcessInstanceID: &processInstanceID,
			ProcessID:         processID,
			TaskDefKey:        n.GetSelfId(),
			TaskType:          UserTaskNodeType,
			Name:              n.TaskName,
			Description:       &desc,
			Status:            string(enums.TaskStatusActive),
			Assignee:          &assignee,
			Variables:         &vars,
			ApprovalType:      n.Config.ApproveMode,
			ApprovalRule:      &n.approvalRule,
			TenantID:          tenantID,
			FormKey:           formKeyPtr(n.Config.FormKey),
			CreatedBy:         constants.UserSystem,
			CreatedAt:         time.Now(),
			DueDate:           dueDate,
		}

		taskID, err := n.TaskService.CreateTask(ctx.GetContext(), service.SystemActor(), task)
		if err != nil {
			n.rollbackTasks(ctx.GetContext(), createdIDs, "rollback partial multi-task creation")
			return fmt.Errorf("failed to create task for assignee %s: %w", assignee, err)
		}
		createdIDs = append(createdIDs, taskID)
		createdTasks = append(createdTasks, task)
	}
	// 全部任务落库成功后再派发 assigned 与改投，避免部分失败回滚时产生外部副作用。
	for i, task := range createdTasks {
		n.fireTaskEvent(ctx.GetContext(), service.TaskEvent{
			Type:                service.TaskEventAssigned,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          processInstanceID,
			ProcessID:           processID,
			TenantID:            tenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             []string{assignees[i]},
			FromUser:            operatorFromCtx(ctx.GetContext()),
			Timestamp:           time.Now(),
		})
	}
	// 指派期改投放在全部任务建成之后：改投走的是真实改派（轨迹行/评论/事件），
	// 建到一半失败回滚任务行时不会残留改派副作用。换手失败不回滚其余任务。
	for _, task := range createdTasks {
		n.applyRedirects(ctx, tenantID, task, redirects)
	}
	return nil
}

// rollbackTasks 删除已创建的任务（部分失败时的补偿），失败仅记录日志。
func (n *UserTaskNode) rollbackTasks(ctx context.Context, taskIDs []string, reason string) {
	for _, id := range taskIDs {
		if err := n.TaskService.DeleteTask(ctx, service.SystemActor(), id, reason); err != nil {
			logrus.WithError(err).WithField("taskId", id).Warn("rollback created task failed")
		}
	}
}

// createClaimTask 创建“待认领”任务，按 groups 逐组落候选池
func (n *UserTaskNode) createClaimTask(ctx types.RuleContext, processInstanceID, processID, tenantID string, variables map[string]interface{}, dueDate *time.Time, groups []PoolCandidateGroup) error {
	desc := n.TaskDescription
	vars := serializeVariables(variables)
	task := &model.WfTask{
		ProcessInstanceID: &processInstanceID,
		ProcessID:         processID,
		TaskDefKey:        n.GetSelfId(),
		TaskType:          UserTaskNodeType,
		Name:              n.TaskName,
		Description:       &desc,
		Status:            string(enums.TaskStatusPending),
		Variables:         &vars,
		ApprovalType:      n.Config.ApproveMode,
		ApprovalRule:      &n.approvalRule,
		TenantID:          tenantID,
		FormKey:           formKeyPtr(n.Config.FormKey),
		CreatedBy:         constants.UserSystem,
		CreatedAt:         time.Now(),
		DueDate:           dueDate,
	}

	taskID, err := n.TaskService.CreateTask(ctx.GetContext(), service.SystemActor(), task)
	if err != nil {
		return err
	}

	// 落库候选组。AddCandidates 失败时回滚已创建的 task（空池任务可被任意
	// 同租户用户认领越权）。claim 时由 GetTaskCandidates 展开组成员。
	for _, g := range groups {
		if cErr := n.TaskService.AddCandidates(ctx.GetContext(), systemActorForTenant(tenantID), taskID, g.EntityType, g.IDs); cErr != nil {
			_ = n.TaskService.DeleteTask(ctx.GetContext(), service.SystemActor(), taskID, "candidate write failed")
			return fmt.Errorf("failed to add %s candidates for task %s: %w", g.EntityType, taskID, cErr)
		}
		n.notifyCandidateCreated(ctx, taskID, processInstanceID, processID, tenantID, g.IDs, poolMemberExpander(n.IdentityService, g.EntityType), "")
	}
	return nil
}

// approverPoolGroups 取审批人类型的组池候选；非组池类型返回 nil。
func approverPoolGroups(cfg *ApproverConfig) []PoolCandidateGroup {
	if r := LookupApproverResolver(enums.CandidateType(cfg.Type)); r != nil {
		return r.PoolCandidates(cfg)
	}
	return nil
}

// poolMemberExpander 候选组成员快照展开：内置 role/department 走身份服务；
// person 及自定义实体类型返回 nil，notifyCandidateCreated 对 nil 展开器跳过通知。
func poolMemberExpander(identity service.IdentityService, entityType string) memberResolverFunc {
	if identity == nil {
		return nil
	}
	switch entityType {
	case string(enums.EntityTypeRole):
		return identity.GetUserIDsByRoleID
	case string(enums.EntityTypeDepartment):
		return identity.GetUserIDsByDepartmentID
	}
	return nil
}

// notifyCandidateCreated 展开候选成员快照，fire CandidateCreated 通知候选成员有新待认领任务。
// resolveMembers 决定按候选 ID（角色或部门）展开成员的方式；IdentityService 未注入时为 nil，跳过通知。
// 创建时刻成员快照；创建后新加入的成员靠待办列表自然发现。
// reason 非空时随事件透传（兜底路径注明转交缘由）。
func (n *UserTaskNode) notifyCandidateCreated(ctx types.RuleContext, taskID, processInstanceID, processID, tenantID string, candidateIDs []string, resolveMembers memberResolverFunc, reason string) {
	if resolveMembers == nil || len(candidateIDs) == 0 {
		return
	}
	members := make(map[string]struct{})
	for _, id := range candidateIDs {
		if id == "" {
			continue
		}
		ms, err := resolveMembers(ctx.GetContext(), tenantID, id)
		if err != nil {
			// 解析失败跳过该候选但留痕：静默 continue 会让坏角色/部门映射无通知可发
			logrus.WithError(err).WithField("candidateId", id).Warn("resolve candidate members failed; notifications skipped for it")
			continue
		}
		for _, m := range ms {
			if m != "" {
				members[m] = struct{}{}
			}
		}
	}
	if len(members) == 0 {
		return
	}
	toUsers := make([]string, 0, len(members))
	for m := range members {
		toUsers = append(toUsers, m)
	}
	n.fireTaskEvent(ctx.GetContext(), service.TaskEvent{
		Type:       service.TaskEventCandidateCreated,
		TaskID:     taskID,
		TaskDefKey: n.GetSelfId(),
		InstanceID: processInstanceID,
		ProcessID:  processID,
		TenantID:   tenantID,
		TaskName:   n.GetSelfName(),
		ToUsers:    toUsers,
		FromUser:   operatorFromCtx(ctx.GetContext()),
		Reason:     reason,
		Timestamp:  time.Now(),
	})
}

// createCountersignTasks 创建会签任务（会签规则解析在 service 层完成）。
// approvalRuleOverride 非空时覆盖节点配置的阈值规则落库（兜底自动通过的合成
// 单票结构用它固定 1 票即过，见 createAutoApproveTask）。
// redirects 为指派期改投名单（nil=无改投）：子任务批量落库后命中者逐张换手。
func (n *UserTaskNode) createCountersignTasks(ctx types.RuleContext, processInstanceID, processID, tenantID string, assignees []string, variables map[string]interface{}, dueDate *time.Time, approvalRuleOverride string, redirects redirectPlan) error {
	desc := n.TaskDescription
	vars := serializeVariables(variables)
	rule := n.approvalRule
	if approvalRuleOverride != "" {
		rule = approvalRuleOverride
	}

	// 创建主任务
	mainTask := &model.WfTask{
		ProcessInstanceID: &processInstanceID,
		ProcessID:         processID,
		TaskDefKey:        n.GetSelfId(),
		TaskType:          UserTaskNodeType,
		Name:              n.TaskName,
		Description:       &desc,
		Status:            string(enums.TaskStatusActive),
		Variables:         &vars,
		ApprovalType:      n.Config.ApproveMode,
		ApprovalRule:      &rule,
		TenantID:          tenantID,
		FormKey:           formKeyPtr(n.Config.FormKey),
		CreatedBy:         constants.UserSystem,
		CreatedAt:         time.Now(),
		DueDate:           dueDate,
	}

	taskID, err := n.TaskService.CreateTask(ctx.GetContext(), service.SystemActor(), mainTask)
	if err != nil {
		return fmt.Errorf("failed to create main countersign task: %w", err)
	}

	// 子任务创建失败时删除主任务，避免残留无子任务的主任务使流程卡死
	if err := n.TaskService.CreateCountersignSubTasks(ctx.GetContext(), taskID, assignees, rule); err != nil {
		_ = n.TaskService.DeleteTask(ctx.GetContext(), service.SystemActor(), taskID, "rollback countersign main task")
		return fmt.Errorf("failed to create countersign sub tasks: %w", err)
	}

	n.redirectCountersignSubs(ctx, processInstanceID, tenantID, taskID, redirects)
	return nil
}

// redirectCountersignSubs 会签子任务按改投名单换手；名单为空时不查询子任务。
func (n *UserTaskNode) redirectCountersignSubs(ctx types.RuleContext, processInstanceID, tenantID, parentTaskID string, redirects redirectPlan) {
	if redirects == nil {
		return
	}
	subs, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()),
		&dto.TaskQuery{InstanceID: &processInstanceID, TaskDefKey: n.GetSelfId()})
	if err != nil {
		logrus.WithError(err).Warnf("assignee redirect: query countersign sub tasks of node %s failed; skip", n.GetSelfId())
		return
	}
	for _, sub := range subs {
		if sub.ParentID == nil || *sub.ParentID != parentTaskID || sub.Assignee == nil {
			continue
		}
		n.applyRedirects(ctx, tenantID, sub, redirects)
	}
}

// fireTaskEvent 安全地派发任务事件。
// 监听器为空时不操作；panic 时 recover 不影响主流程。
// 实例上下文（流程名/发起人/实例状态）缺省且 TaskService 具备补齐能力时
// 查一次补上，listener 免回查实例。
func (n *UserTaskNode) fireTaskEvent(ctx context.Context, evt service.TaskEvent) {
	if n.TaskEventListener == nil {
		return
	}
	if (evt.ProcessName == "" || evt.StartUserID == "") && evt.InstanceID != "" {
		if p, ok := n.TaskService.(service.TaskEventContextProvider); ok {
			if name, starter, status, err := p.GetInstanceEventContext(ctx, evt.InstanceID); err == nil {
				evt.ProcessName = cmp.Or(evt.ProcessName, name)
				evt.StartUserID = cmp.Or(evt.StartUserID, starter)
				evt.InstanceStatusAfter = cmp.Or(evt.InstanceStatusAfter, status)
			} else {
				logrus.WithError(err).Debugf("task %s: instance context backfill failed, event carries partial fields", evt.TaskID)
			}
		} else {
			// 生产装配的 TaskServiceImpl 已编译期锁定该能力；走到这里说明是
			// 测试替身或宿主自实现，事件会缺流程名/发起人，留痕便于发现。
			logrus.Debugf("task %s: TaskService lacks TaskEventContextProvider, event carries partial fields", evt.TaskID)
		}
	}
	// 异步派发：监听器慢 IO 不阻塞链执行；任务行在派发前已落库
	service.DispatchTaskEvent(n.TaskEventListener, evt, ctx)
}
