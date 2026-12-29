// This file contains the classic add-sign / reduce-sign operations on
// TaskServiceImpl (sibling sign-tasks on the same node, not sub-tasks of a
// parent countersign task). Each routes through WithInstanceTx.

package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	utils2 "github.com/rulego/gflow-engine/utils"
)

// authorizeSignOperator 校验加签/减签操作者身份（用默认 DAO，供锁外廉价校验）。
// 普通任务：须为 task.Assignee；countersign 父任务（无直接 assignee，审批人在子任务上）：
// 须为该父任务任一子任务的 assignee。防越权加签/减签他人任务。
// 注意：不做超管 bypass——加签/减签是任务参与人动作，即便是超管也须是该节点参与人。
func (s *TaskServiceImpl) authorizeSignOperator(ctx context.Context, task *model.WfTask) error {
	return s.authorizeSignOperatorWithDAO(ctx, s.taskDAO, task)
}

// authorizeSignOperatorWithDAO 用指定 TaskDAO 校验操作者身份。
// 传 s.taskDAO 用于锁外廉价校验；传 scope.Tasks() 在实例锁内按最新快照复跑（收窄
// TOCTOU 窗口：任务可能在锁外校验后被并发改派）。
func (s *TaskServiceImpl) authorizeSignOperatorWithDAO(ctx context.Context, taskDAO TaskStore, task *model.WfTask) error {
	u := GetUserFromCtx(ctx)
	if u == nil || u.UserID == "" {
		return fmt.Errorf("authentication required: %w", ErrPermissionDenied)
	}
	if task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	// 直接 assignee（普通任务）
	if task.Assignee != nil && *task.Assignee == u.UserID {
		return nil
	}
	// countersign 父任务：操作者是任一子任务 assignee 即放行
	if taskDAO != nil && task.ID != "" {
		if subTasks, err := taskDAO.GetByParentID(ctx, task.ID); err == nil {
			for _, st := range subTasks {
				if st.Assignee != nil && *st.Assignee == u.UserID {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("only task assignee/countersign participant can add/reduce sign: %w", ErrPermissionDenied)
}

// operatorDelegatedAtNode 判断操作人在该任务节点上是否处于协办中：目标任务或其
// 聚合行下任一子任务的办理人是该操作人且 Owner 在位。协办人只提交意见归还，不能加减签。
func operatorDelegatedAtNode(ctx context.Context, taskDAO TaskStore, task *model.WfTask, operatorID string) bool {
	if task == nil || operatorID == "" {
		return false
	}
	if task.Assignee != nil && *task.Assignee == operatorID && task.Owner != nil && *task.Owner != "" {
		return true
	}
	if taskDAO == nil || task.ID == "" {
		return false
	}
	subs, err := taskDAO.GetByParentID(ctx, task.ID)
	if err != nil {
		return false
	}
	for _, st := range subs {
		if st.Assignee != nil && *st.Assignee == operatorID && st.Owner != nil && *st.Owner != "" {
			return true
		}
	}
	return false
}

// ensureAggregateTask 加签/减签只作用于节点聚合行：会签/投票父任务无直接 assignee，
// 审批人挂在其子任务上。传入子任务 ID 会在子任务下挂孙任务（加签）或删不到任何人
// （减签）还报成功，必须显式拒绝并指回父任务。
func ensureAggregateTask(task *model.WfTask) error {
	if task.ParentID != nil && *task.ParentID != "" {
		return fmt.Errorf("task %s is a sign sub-task; add/reduce sign must target its parent task %s: %w", task.ID, *task.ParentID, ErrValidation)
	}
	return nil
}

// AddSign 加签（添加额外的审批人）
func (s *TaskServiceImpl) AddSign(ctx context.Context, actor Actor, taskID string, userIDs []string, reason string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}
	if len(userIDs) == 0 {
		return fmt.Errorf("user IDs cannot be empty")
	}
	for _, uid := range userIDs {
		if strings.TrimSpace(uid) == "" {
			return fmt.Errorf("user ID cannot be empty: %w", ErrValidation)
		}
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{
		Action: TaskActionAddSign, Task: task, Actor: actor, Reason: reason, TargetUserIDs: userIDs,
	}); err != nil {
		return err
	}
	// 操作者鉴权：本人 assignee 或 countersign 父任务的子任务 assignee
	if err := s.authorizeSignOperator(ctx, task); err != nil {
		return err
	}

	// 被加签人租户归属校验（IdentityService 实现 TenantMembershipChecker 时生效），
	// 防止把加签任务派给其他租户用户。
	for _, uid := range userIDs {
		if err := s.ensureTargetUserInTenant(ctx, task, uid, "addSign"); err != nil {
			return err
		}
	}

	// 设计器显式禁用 addSign → 拒绝（actionPermissions 解析失败同样 fail-closed 拒绝）
	if err := s.requireActionEnabled(ctx, task, "addSign"); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.addSignInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userIDs, reason)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.addSignInternal(ctx, scope, taskID, userIDs, reason)
	})
}

func (s *TaskServiceImpl) addSignInternal(ctx context.Context, scope *InstanceScope, taskID string, userIDs []string, reason string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := ensureAggregateTask(task); err != nil {
		return err
	}

	// 锁内复校：任务可能在锁外廉价校验后被并发改派，按最新快照复跑操作者鉴权。
	if err := s.authorizeSignOperatorWithDAO(ctx, taskDAO, task); err != nil {
		return err
	}

	// 或签互斥/兄弟完成会置 Terminated 而 assignee 还在：不加拦会产出挂在已终结节点上的幽灵子任务
	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("task is %s, can only add sign to an active task: %w", task.Status, ErrConflict)
	}

	now := time.Now()
	desc := fmt.Sprintf("加签任务: %s", reason)
	// 操作人同时用于加签留痕（减签资格校验）与事件派发
	operator := ""
	if u := GetUserFromCtx(ctx); u != nil {
		operator = u.UserID
	}
	if operatorDelegatedAtNode(ctx, taskDAO, task, operator) {
		return fmt.Errorf("%w: 任务协办中，协办人不能加签", ErrValidation)
	}
	// 加签子任务继承父任务当前表单快照：加签人与原审批人须看到同一份表单数据。
	// 只写 sign_added_by 会让详情变量缺表单字段（加签人审批页全空），完成后空
	// 快照进修改标记比对链把全表单误标「被修改」，会签父任务聚合时还会以空值
	// 覆盖真实表单数据。剥离口径复用 taskVariablesSnapshot（审批约定键/引擎
	// 保留键/_前缀内部键），父任务无快照时退化为仅 sign_added_by。
	seed := taskVariablesSnapshot(task)
	if seed == nil {
		seed = map[string]interface{}{}
	}
	seed[constants.VarsSignAddedBy] = operator
	signVars, verr := utils2.ToJSON(seed)
	if verr != nil {
		return fmt.Errorf("failed to serialize sign task variables: %w", verr)
	}
	// 去重：父任务、现有子任务与同节点在办任务的 assignee 都算已存在。或签节点的
	// 其他审批人是独立主任务，不在本任务子树里。
	existing := map[string]bool{}
	if task.Assignee != nil && *task.Assignee != "" {
		existing[*task.Assignee] = true
	}
	subs, serr := taskDAO.GetByParentID(ctx, taskID)
	if serr != nil {
		return fmt.Errorf("failed to check existing sign sub-tasks: %w", serr)
	}
	for _, st := range subs {
		if st.Assignee != nil && *st.Assignee != "" {
			existing[*st.Assignee] = true
		}
	}
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" && task.TaskDefKey != "" {
		siblings, lerr := listAllTasks(ctx, taskDAO, &dto.TaskQuery{
			InstanceID: task.ProcessInstanceID,
			TaskDefKey: task.TaskDefKey,
			PageRequest: dto.PageRequest{
				Status: []string{string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended)},
			},
		})
		if lerr != nil {
			return fmt.Errorf("failed to check sibling sign tasks: %w", lerr)
		}
		for _, st := range siblings {
			if st.Assignee != nil && *st.Assignee != "" {
				existing[*st.Assignee] = true
			}
		}
	}
	// 事件携带的实例上下文对全部子任务相同，循环外一次读取
	listener := s.workflowEngine.GetTaskEventListener()
	var evtProcessName, evtStartUser, evtInstStatus string
	signInstanceID := ""
	if task.ProcessInstanceID != nil {
		signInstanceID = *task.ProcessInstanceID
	}
	if listener != nil && signInstanceID != "" {
		if inst, iErr := scope.Instances().Get(ctx, signInstanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
	}
	for _, userID := range userIDs {
		if existing[userID] {
			continue
		}
		signTask := &model.WfTask{
			ID:                s.idGenerator.GenerateTaskID(),
			Name:              fmt.Sprintf("[加签] %s", task.Name),
			Description:       &desc,
			ProcessInstanceID: task.ProcessInstanceID,
			ProcessID:         task.ProcessID,
			TaskDefKey:        task.TaskDefKey,
			TaskType:          task.TaskType,
			ParentID:          &taskID,
			Assignee:          &userID,
			Owner:             task.Owner,
			Priority:          task.Priority,
			DueDate:           task.DueDate,
			Status:            string(enums.TaskStatusActive),
			ApprovalType:      task.ApprovalType,
			ApprovalRule:      task.ApprovalRule,
			CreatedBy:         constants.UserSystem,
			CreatedAt:         time.Now(),
			UpdatedAt:         &now,
			TenantID:          task.TenantID,
			Variables:         &signVars,
		}
		if err := taskDAO.Create(ctx, signTask); err != nil {
			return fmt.Errorf("failed to create sign task for user %s: %w", userID, err)
		}
		// 回写去重集合：请求内同人重复提交时不再造子任务（双待办+双通知+会签分母虚增）
		existing[userID] = true

		// 加签子任务派发 assigned 事件：站内「等你审批」与飞书/钉钉/企微卡片扇出
		// 都挂在 assigned 上，缺派发时被加签人收不到任何到达通知（只能靠待办列表
		// 发现）。与 createParallelSubTasks 的会签子任务同口径。
		if listener != nil {
			evt := TaskEvent{
				Type:                TaskEventAssigned,
				TaskID:              signTask.ID,
				TaskDefKey:          signTask.TaskDefKey,
				ParentTaskID:        task.ID,
				InstanceID:          signInstanceID,
				ProcessID:           task.ProcessID,
				TenantID:            task.TenantID,
				ProcessName:         evtProcessName,
				StartUserID:         evtStartUser,
				InstanceStatusAfter: evtInstStatus,
				TaskName:            signTask.Name,
				ToUsers:             []string{userID},
				FromUser:            operator,
				Timestamp:           time.Now(),
			}
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
				return err
			}
		}
	}

	// 加签事件：通知被加签人（assigned 语义已由子任务创建覆盖，这里给审计/看板一条明确的加签记录）
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil {
		instID := ""
		if task.ProcessInstanceID != nil {
			instID = *task.ProcessInstanceID
		}
		evt := TaskEvent{
			Type:       TaskEventAddSign,
			TaskID:     task.ID,
			TaskDefKey: task.TaskDefKey,
			InstanceID: instID,
			ProcessID:  task.ProcessID,
			TenantID:   task.TenantID,
			TaskName:   task.Name,
			ToUsers:    append([]string(nil), userIDs...),
			FromUser:   operator,
			Reason:     reason,
			Timestamp:  time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}
	return nil
}

// ReduceSign 减签（移除部分审批人）
func (s *TaskServiceImpl) ReduceSign(ctx context.Context, actor Actor, taskID string, userIDs []string, reason string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}
	if len(userIDs) == 0 {
		return fmt.Errorf("user IDs cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{
		Action: TaskActionReduceSign, Task: task, Actor: actor, Reason: reason, TargetUserIDs: userIDs,
	}); err != nil {
		return err
	}
	// 操作者鉴权：本人 assignee 或 countersign 父任务的子任务 assignee
	if err := s.authorizeSignOperator(ctx, task); err != nil {
		return err
	}

	// 设计器显式禁用 reduceSign → 拒绝（actionPermissions 解析失败同样 fail-closed 拒绝）
	if err := s.requireActionEnabled(ctx, task, "reduceSign"); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.reduceSignInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userIDs, reason)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.reduceSignInternal(ctx, scope, taskID, userIDs, reason)
	})
}

func (s *TaskServiceImpl) reduceSignInternal(ctx context.Context, scope *InstanceScope, taskID string, userIDs []string, reason string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := ensureAggregateTask(task); err != nil {
		return err
	}

	// 锁内复校：任务可能在锁外廉价校验后被并发改派，按最新快照复跑操作者鉴权。
	if err := s.authorizeSignOperatorWithDAO(ctx, taskDAO, task); err != nil {
		return err
	}

	// 或签互斥/兄弟完成会置 Terminated 而 assignee 还在：不加拦会在已终结节点上
	// 继续删票并重驱流转，与 addSignInternal 的活跃态守卫同口径
	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("task is %s, can only reduce sign to an active task: %w", task.Status, ErrConflict)
	}

	// 减签仅作用于本人加签的子任务（sign_added_by 为引擎保留键，无法伪造）；
	// 流程配置的会签/票签子任务不可减签。
	operator := ""
	if u := GetUserFromCtx(ctx); u != nil {
		operator = u.UserID
	}
	if operatorDelegatedAtNode(ctx, taskDAO, task, operator) {
		return fmt.Errorf("%w: 任务协办中，协办人不能减签", ErrValidation)
	}
	removed := map[string]string{}
	for _, userID := range userIDs {
		q := &dto.TaskQuery{
			InstanceID: task.ProcessInstanceID,
			Assignee:   userID,
			PageRequest: dto.PageRequest{
				Status: []string{string(enums.TaskStatusActive), string(enums.TaskStatusSuspended)},
			},
		}
		tasks, qerr := listAllTasks(ctx, taskDAO, q)
		if qerr != nil {
			return fmt.Errorf("failed to list sign tasks of %s: %w", userID, qerr)
		}
		for _, signTask := range tasks {
			if signTask.ParentID != nil && *signTask.ParentID == taskID {
				addedBy := signAddedBy(signTask)
				if addedBy == "" {
					return fmt.Errorf("sign task %s (assignee %s) is a configured approver, cannot reduce sign: only signers added via add-sign can be reduced: %w",
						signTask.ID, userID, ErrValidation)
				}
				if addedBy != operator {
					return fmt.Errorf("sign task %s (assignee %s) was added by %q, only the signer who added it can reduce it: %w",
						signTask.ID, userID, addedBy, ErrPermissionDenied)
				}
				// 在持锁事务内直接删除（绕过 DeleteTask 的权限校验，因为这里是
				// 系统行为而非用户操作）；删除失败让整次减签回滚，不留下减了一半的票
				if derr := taskDAO.Delete(ctx, signTask.ID); derr != nil {
					return fmt.Errorf("failed to delete sign task %s: %w", signTask.ID, derr)
				}
				removed[userID] = signTask.ID
			}
		}
	}
	// 一张票都没减掉按参数错误返回：报成功会让调用方以为减签已生效
	if len(removed) == 0 {
		return fmt.Errorf("none of the specified users has an active sign task under task %s: %w", taskID, ErrValidation)
	}
	removedUsers := make([]string, 0, len(removed))
	removedTaskIDs := make([]string, 0, len(removed))
	for _, userID := range userIDs {
		if removedID, ok := removed[userID]; ok {
			removedUsers = append(removedUsers, userID)
			removedTaskIDs = append(removedTaskIDs, removedID)
			delete(removed, userID)
		}
	}
	// 减签事件：记录被移除的审批人（审计/通知用）
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil {
		instID := ""
		if task.ProcessInstanceID != nil {
			instID = *task.ProcessInstanceID
		}
		evtProcessName, evtStartUser, evtInstStatus := "", "", ""
		if instID != "" {
			if inst, iErr := scope.Instances().Get(ctx, instID); iErr == nil && inst != nil {
				evtProcessName = inst.Name
				evtStartUser = inst.StartUserID
				evtInstStatus = inst.Status
			}
		}
		evt := TaskEvent{
			Type:                TaskEventReduceSign,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          instID,
			ProcessID:           task.ProcessID,
			TenantID:            task.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             removedUsers,
			RemovedTaskIDs:      removedTaskIDs,
			FromUser:            operator,
			Reason:              reason,
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}

	// 减签后重新评估会签/票签节点：剩余子任务满足完成条件则完成。
	// 仅对 countersign/vote 父任务生效；单签/或签/顺序减签为 no-op（无 parent 子任务结构）。
	if (task.ParentID == nil || *task.ParentID == "") &&
		(task.ApprovalType == string(enums.ApprovalTypeCountersign) || task.ApprovalType == string(enums.ApprovalTypeVote)) {
		return s.reevaluateCountersignAfterReduce(ctx, scope, task)
	}
	return nil
}

// signAddedBy 从任务变量解析加签操作人。无标记或解析失败返回空串：空串表示
// 该子任务来自流程配置（会签/票签审批人或旧数据），不允许通过减签移除；非空
// 时只有标记本人可以减签。
func signAddedBy(task *model.WfTask) string {
	if task == nil || task.Variables == nil {
		return ""
	}
	m, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return ""
	}
	v, _ := m[constants.VarsSignAddedBy].(string)
	return v
}

// reevaluateCountersignAfterReduce 减签后重新评估会签/票签节点完成状态：剩余子任务
// 满足阈值时标记 parent 完成、聚合变量并流转；没有有效子任务时返回 ErrValidation
// 回滚事务，不回退为整单终止。
func (s *TaskServiceImpl) reevaluateCountersignAfterReduce(ctx context.Context, scope *InstanceScope, parentTask *model.WfTask) error {
	// 幂等：父任务已随此前一次减签定局（并发减签/重试），不再重复判票与流转
	if parentTask.Status == string(enums.TaskStatusCompleted) {
		return nil
	}
	taskDAO := scope.Tasks()
	rule := s.getApprovalRuleString(parentTask.ApprovalRule)
	isCompleted, approved, err := s.checkCountersignSubTaskCompletionInternal(ctx, scope, parentTask.ID, rule)
	if err != nil {
		// 减签不允许把节点减到无人可审：ErrNoSubTasks 返回校验错误回滚整笔事务，
		// 其余 DAO/规则解析故障同样向上返回，不能误判成节点完成。
		if errors.Is(err, ErrNoSubTasks) {
			return fmt.Errorf("%w: 减签后节点没有有效审批人，不能把节点减到 0 人: %w", ErrValidation, err)
		}
		return err
	}
	if !isCompleted {
		return nil
	}
	now := time.Now()
	parentTask.Status = string(enums.TaskStatusCompleted)
	parentTask.EndedAt = &now
	parentTask.Duration = completedTaskDuration(parentTask.CreatedAt, now)
	endReason := string(enums.ApprovalResultApproved)
	if !approved {
		endReason = string(enums.ApprovalResultRejected)
	}
	parentTask.EndReason = &endReason
	if err := s.mergeCountersignSubTaskVariables(ctx, scope, parentTask); err != nil {
		return err
	}
	if err := taskDAO.Update(ctx, parentTask); err != nil {
		return fmt.Errorf("failed to complete parent after reduce-sign: %w", err)
	}
	// 阈值达成即终止：剩余未决子任务不清理会留在审批人列表里形成幽灵待办
	if cerr := s.cancelRemainingCountersignSubTasks(ctx, scope, parentTask.ID); cerr != nil {
		return fmt.Errorf("failed to cancel remaining countersign sub-tasks after reduce-sign: %w", cerr)
	}
	inst := parentTask.ProcessInstanceID
	key := parentTask.TaskDefKey
	vars, perr := ParseVariablesJSON(parentTask.Variables)
	if perr != nil || vars == nil {
		vars = map[string]interface{}{}
	}
	// 流转出口剥离引擎保留键：merge 已把子任务变量并进父任务（含子票上的
	// 转办/兜底/加签标记），不剥离会误标下游——transfer_from 让下游任务凭空
	// 显示转办、fallback_policy 骗自动通过钩子。与 complete 通道出口同口径
	vars = stripReservedTaskVars(vars)
	// 孤儿任务无实例可驱动，无可注册的流转副作用
	if inst != nil {
		scope.AfterCommit(func() error {
			s.driveAfterCommit(ctx, *inst, key, vars)
			return nil
		})
	}
	return nil
}
