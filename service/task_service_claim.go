// This file contains task claim / unclaim methods on TaskServiceImpl.
// Claim routes through WithInstanceTx to serialize against concurrent Complete
// operations on the same instance.

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// claimRoundTolerance 同一次签收内的时间比对容差（见 sameClaimRound）。
const claimRoundTolerance = 2 * time.Second

// Claim 声明任务（将任务分配给指定用户）
func (s *TaskServiceImpl) Claim(ctx context.Context, actor Actor, taskID string) error {
	ctx = bindActor(ctx, actor)
	userID := actor.UserID
	if taskID == "" || userID == "" {
		return fmt.Errorf("task ID and user ID cannot be empty")
	}

	// 读一次 task 用于解析 instanceID（廉价读，不需要锁）
	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{Action: TaskActionClaim, Task: task, Actor: actor}); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}

	if instanceID == "" {
		// orphan/draft 任务：没有实例行可以锁定，直接在 service 默认 query 上执行。
		// 这种场景下不存在跨实例协调问题，但仍保留 Internal 函数的幂等性校验。
		return s.claimInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.claimInternal(ctx, scope, taskID, userID)
	})
}

// claimInternal 在已持有实例行锁的事务内执行 Claim 实际逻辑。
// 幂等：如果任务已经是 active 且 assignee 等于 userID，直接返回 nil。
func (s *TaskServiceImpl) claimInternal(ctx context.Context, scope *InstanceScope, taskID, userID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 租户校验：认领是跨租户越权的入口——其他租户用户拿到 taskID 即可认领
	// 空候选池任务并推进他人流程。对齐 authorizeSignOperator/GetTask 的标准：
	// 跨租户一律按"不存在"处理（不泄露任务存在性）。
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 幂等：已经是当前用户的 active 任务，直接成功
	if task.Status == string(enums.TaskStatusActive) && task.Assignee != nil && *task.Assignee == userID {
		return nil
	}

	// 实例状态守卫：挂起/失败实例的候选任务不可签收；实例不存在或查询失败同样
	// 拒绝——scope 在实例行锁内，读到的即权威状态，查不到说明实例已被清扫，
	// 放行会把孤儿任务认领成活跃待办。
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		inst, iErr := scope.Instances().Get(ctx, *task.ProcessInstanceID)
		if iErr != nil || inst == nil {
			return fmt.Errorf("instance %s unavailable, cannot claim: %w", *task.ProcessInstanceID, ErrTaskNotClaimable)
		}
		switch inst.Status {
		case string(enums.InstanceStatusSuspended), string(enums.InstanceStatusFailed):
			return fmt.Errorf("instance is %s, cannot claim until resumed: %w", inst.Status, ErrTaskNotClaimable)
		}
	}

	// 检查任务是否可以认领
	if task.Assignee != nil && *task.Assignee != "" {
		return fmt.Errorf("%w: task already assigned", ErrTaskNotClaimable)
	}

	if task.Status != string(enums.TaskStatusPending) {
		return fmt.Errorf("status=%s: %w", task.Status, ErrTaskNotClaimable)
	}
	// 系统节点的行不配候选人，不能按空池签收：签收后办理人会拿到一张无法推进的系统行
	if !isUserTaskRow(task.TaskType) {
		return fmt.Errorf("task type %s: %w", task.TaskType, ErrTaskNotClaimable)
	}

	// 候选人校验：task 级精确校验，读 wf_task_assignee + role/dept 展开命中。
	// 鉴权路径 fail-closed：DAO/identity 故障时拒绝认领（防越权）；候选池为空
	// 表示任务未限定候选人，放行。
	// 展开结果留给认领事件复用：role/dept 展开是锁内的跨连接查询，
	// 重复展开会拉长实例行锁持有时间。
	rows, cErr := scope.TaskAssignees().GetByTaskID(ctx, task.TenantID, task.ID)
	if cErr != nil {
		return fmt.Errorf("candidate check unavailable for task %s: %w", taskID, ErrPermissionDenied)
	}
	var candidateMembers map[string]struct{}
	if len(rows) > 0 {
		identity := s.workflowEngine.GetIdentityService()
		members := make(map[string]struct{})
		hasGroupEntity := false
		matched := false
		for _, c := range rows {
			if c == nil {
				continue
			}
			switch c.EntityType {
			case string(enums.EntityTypeRole), string(enums.EntityTypeDepartment):
				hasGroupEntity = true
			}
			for _, m := range expandCandidateMembers(ctx, identity, task.TenantID, c.EntityType, c.EntityID) {
				if m == "" {
					continue
				}
				members[m] = struct{}{}
				if m == userID {
					matched = true
				}
			}
		}
		if !matched {
			// identity==nil 且池含 role/dept：生产 identity 必须注入，nil 时无法展开 → fail-closed 拒绝（防越权）
			if identity == nil && hasGroupEntity {
				return fmt.Errorf("identity service unavailable, cannot verify group candidate for task %s: %w", taskID, ErrPermissionDenied)
			}
			return fmt.Errorf("user %s is not a candidate of task %s: %w", userID, taskID, ErrPermissionDenied)
		}
		candidateMembers = members
	}

	// 更新任务
	task.Assignee = &userID
	task.Status = string(enums.TaskStatusActive)
	// claimed_at 是"已签收"的判定字段：详情面板的取消签收显隐、已办时间线都读它
	now := time.Now()
	task.ClaimedAt = &now
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to claim task: %w", err)
	}

	// 处理同组其他待认领任务：将它们设为已终止
	if task.ProcessInstanceID != nil && task.TaskDefKey != "" {
		query := &dto.TaskQuery{
			InstanceID: task.ProcessInstanceID,
			TaskDefKey: task.TaskDefKey,
			PageRequest: dto.PageRequest{
				Status: []string{string(enums.TaskStatusPending)},
			},
		}
		// 认领互斥是本动作的核心语义：兄弟行清理失败必须整体回滚（与
		// cancelRemainingCountersignSubTasks 同口径），否则留下双人可办的双票。
		otherTasks, err := listAllTasks(ctx, taskDAO, query)
		if err != nil {
			return fmt.Errorf("failed to list sibling candidate tasks after claim: %w", err)
		}
		userSystem := constants.UserSystem
		endReason := string(enums.EndReasonClaimedByOther)
		for _, t := range otherTasks {
			if t.ID != task.ID {
				t.Status = string(enums.TaskStatusTerminated)
				t.EndReason = &endReason
				t.UpdatedBy = &userSystem
				t.UpdatedAt = &now
				// 与其他终止路径一致补 EndedAt，否则历史/统计会看到无结束时间的 Terminated 行
				t.EndedAt = &now
				if err := taskDAO.Update(ctx, t); err != nil {
					return fmt.Errorf("failed to terminate sibling task %s after claim: %w", t.ID, err)
				}
			}
		}
	}

	// 认领通知：通知其他候选成员任务已被认领。
	// AfterCommit 派发：回滚不产生幽灵通知；候选成员收集也在提交前完成。
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil {
		if others := candidateMembersExcluding(candidateMembers, userID); len(others) > 0 {
			instID := ""
			if task.ProcessInstanceID != nil {
				instID = *task.ProcessInstanceID
			}
			// 实例上下文随事件携带：宿主通知标题取流程名，缺省会退化为节点名
			evtProcessName, evtStartUser, evtInstStatus := "", "", ""
			if inst, iErr := scope.Instances().Get(ctx, instID); iErr == nil && inst != nil {
				evtProcessName = inst.Name
				evtStartUser = inst.StartUserID
				evtInstStatus = inst.Status
			}
			evt := TaskEvent{
				Type:                TaskEventClaimed,
				TaskID:              task.ID,
				TaskDefKey:          task.TaskDefKey,
				InstanceID:          instID,
				ProcessID:           task.ProcessID,
				TenantID:            task.TenantID,
				ProcessName:         evtProcessName,
				StartUserID:         evtStartUser,
				InstanceStatusAfter: evtInstStatus,
				TaskName:            task.Name,
				ToUsers:             others,
				FromUser:            userID,
				Timestamp:           time.Now(),
			}
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
				return err
			}
		}
	}

	return nil
}

// Unclaim 取消认领任务
func (s *TaskServiceImpl) Unclaim(ctx context.Context, actor Actor, taskID string) error {
	ctx = bindActor(ctx, actor)
	userID := actor.UserID
	if taskID == "" || userID == "" {
		return fmt.Errorf("task ID and user ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, taskID)
	}
	if _, err := s.interceptTaskAction(ctx, &ActionInput{Action: TaskActionUnclaim, Task: task, Actor: actor}); err != nil {
		return err
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.unclaimInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, userID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.unclaimInternal(ctx, scope, taskID, userID)
	})
}

// unclaimInternal 在持有实例行锁的事务内执行 Unclaim 实际逻辑。
func (s *TaskServiceImpl) unclaimInternal(ctx context.Context, scope *InstanceScope, taskID, userID string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 租户隔离：与认领（claimInternal）同口径，跨租户按 not found 隐藏，不泄露任务存在性。
	if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 幂等：已经是 Pending 且无人认领
	if task.Status == string(enums.TaskStatusPending) && (task.Assignee == nil || *task.Assignee == "") {
		return nil
	}

	if task.Status != string(enums.TaskStatusActive) {
		return fmt.Errorf("task is not in active status: %w", ErrValidation)
	}

	// 权限校验：操作人以显式参数 userID 为准，只有当前 assignee 可取消认领
	if task.Assignee == nil || *task.Assignee == "" {
		return fmt.Errorf("task is not assigned to anyone, cannot unclaim: %w", ErrValidation)
	}
	if *task.Assignee != userID {
		return fmt.Errorf("task assigned to %s, operator %s: %w", *task.Assignee, userID, ErrPermissionDenied)
	}

	// 协办中的任务不允许取消签收：协办人只能提交意见归还（通过/拒绝）或调用
	// Resolve 显式归还，unclaim 直接还原 Owner 会绕过意见、轨迹与归还通知。
	if task.Owner != nil && *task.Owner != "" {
		return fmt.Errorf("%w: 任务协办中，协办人不能取消签收，请提交意见或归还任务", ErrValidation)
	}

	// 取消签收只对"签收来的票"成立：claimed_at 为空说明任务是直派口径
	// （创建指派/转办/改派目标），从未进过候选池——退池等于一次无留痕的
	// "转给任意同租户人"（池空时任何人可 claim）。与详情页按钮的
	// claimed_at!=nil 门槛同口径。
	if task.ClaimedAt == nil {
		return fmt.Errorf("task was not obtained by claim, cannot return it to the candidate pool: %w", ErrValidation)
	}

	// 更新 assignee，状态回退为 Pending。
	// gorm Updates(struct) 忽略 nil 字段，清空 assignee 须用空串指针，残留办理人会挡住后续签收；
	// claimed_at 是"已签收"的判定字段，回池必须一并置空，用 Select 强制写入 NULL。
	emptyAssignee := ""
	task.Assignee = &emptyAssignee
	task.Status = string(enums.TaskStatusPending)
	// 本次签收的时间戳是"同一次签收轮次"的判定基准：claim 终止兄弟任务与写入
	// claimed_at 用的是同一个时间值。恢复兄弟任务时只 revive 时间吻合的行，
	// 更早轮次遗留的同原因终止行不在本次轮次内，复活即幽灵待办。
	claimRoundAt := task.ClaimedAt
	task.ClaimedAt = nil
	now := time.Now()
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	task.UpdatedBy = &username
	task.UpdatedAt = &now

	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).
		Select(qa.Assignee, qa.Status, qa.ClaimedAt, qa.UpdatedBy, qa.UpdatedAt).
		Updates(task); err != nil {
		return fmt.Errorf("failed to unclaim task: %w", err)
	}

	// 恢复同组被终止的任务：将它们恢复为待认领（仅限本次签收轮次内被终止的兄弟行）
	if task.ProcessInstanceID != nil && task.TaskDefKey != "" {
		query := &dto.TaskQuery{
			InstanceID: task.ProcessInstanceID,
			TaskDefKey: task.TaskDefKey,
			PageRequest: dto.PageRequest{
				Status: []string{string(enums.TaskStatusTerminated)},
			},
		}
		// 兄弟行恢复是取消签收语义的一半：失败整体回滚，别让任务主行已回池而
		// 兄弟行仍处于 claimed_by_other 终态的中间态。
		otherTasks, err := listAllTasks(ctx, taskDAO, query)
		if err != nil {
			return fmt.Errorf("failed to list terminated sibling tasks after unclaim: %w", err)
		}
		userSystem := constants.UserSystem
		for _, t := range otherTasks {
			if t.EndReason == nil || *t.EndReason != string(enums.EndReasonClaimedByOther) {
				continue
			}
			// claim 与本任务写 claimed_at 是同一事务同一时间值；数据库落库可能有
			// 精度截断，用小窗口容差。跨轮次的行与本轮 claimed_at 至少隔着一次
			// 完整的签收-取消签收人工操作，窗口足以区分。
			if !sameClaimRound(t.UpdatedAt, claimRoundAt) {
				continue
			}
			// claim 终止兄弟行时写了 end_reason/ended_at，恢复必须一并清空：
			// 结构体 Update 跳过 nil 字段，残留会让恢复后的待认领行带终态
			// 事实（统计按 end_reason 归类时被记成 claimed_by_other），
			// 与主任务回池一样用 Select 强制写 NULL。
			t.Status = string(enums.TaskStatusPending)
			t.EndReason = nil
			t.EndedAt = nil
			t.UpdatedBy = &userSystem
			t.UpdatedAt = &now
			if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(t.ID)).
				Select(qa.Status, qa.EndReason, qa.EndedAt, qa.UpdatedBy, qa.UpdatedAt).
				Updates(t); err != nil {
				return fmt.Errorf("failed to restore sibling task %s after unclaim: %w", t.ID, err)
			}
		}
	}

	// 取消认领事件：任务回到候选池，通知其他候选成员可重新认领
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil {
		instID := ""
		if task.ProcessInstanceID != nil {
			instID = *task.ProcessInstanceID
		}
		if others := s.collectCandidateMembersExcluding(ctx, scope.TaskAssignees(), task.TenantID, task.ID, userID); len(others) > 0 {
			// 实例上下文随事件携带：宿主通知标题取流程名，缺省会退化为节点名
			evtProcessName, evtStartUser, evtInstStatus := "", "", ""
			if inst, iErr := scope.Instances().Get(ctx, instID); iErr == nil && inst != nil {
				evtProcessName = inst.Name
				evtStartUser = inst.StartUserID
				evtInstStatus = inst.Status
			}
			evt := TaskEvent{
				Type:                TaskEventUnclaimed,
				TaskID:              task.ID,
				TaskDefKey:          task.TaskDefKey,
				InstanceID:          instID,
				ProcessID:           task.ProcessID,
				TenantID:            task.TenantID,
				ProcessName:         evtProcessName,
				StartUserID:         evtStartUser,
				InstanceStatusAfter: evtInstStatus,
				TaskName:            task.Name,
				ToUsers:             others,
				FromUser:            userID,
				Timestamp:           time.Now(),
			}
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
				return err
			}
		}
	}

	return nil
}

// sameClaimRound 判断兄弟任务的终止时间与本次签收时间是否同轮次。
// 两侧时间来自同一事务内的同一个 time.Now 值，容差只吸收数据库时间类型的精度截断。
func sameClaimRound(terminatedAt, claimedAt *time.Time) bool {
	if terminatedAt == nil || claimedAt == nil {
		return false
	}
	diff := terminatedAt.Sub(*claimedAt)
	if diff < 0 {
		diff = -diff
	}
	return diff <= claimRoundTolerance
}
