// This file contains the basic task CRUD methods on TaskServiceImpl:
// create, read, query, list active tasks, and delete (with instance-lock routing).

package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// CreateTask 创建新任务
func (s *TaskServiceImpl) CreateTask(ctx context.Context, actor Actor, task *model.WfTask) (string, error) {
	ctx = bindActor(ctx, actor)
	if task == nil {
		return "", fmt.Errorf("task cannot be nil")
	}

	// 生成任务ID
	if task.ID == "" {
		task.ID = s.idGenerator.GenerateTaskID()
	}

	// 设置默认状态：如果assignee不为空则状态为TaskStatusActive，否则为TaskStatusPending
	if task.Status == "" {
		if task.Assignee != nil && *task.Assignee != "" {
			task.Status = string(enums.TaskStatusActive)
		} else {
			task.Status = string(enums.TaskStatusPending)
		}
	}

	if task.CreatedAt.IsZero() {
		task.CreatedAt = time.Now()
	}
	now := time.Now()
	task.UpdatedAt = &now

	// 终态实例不可再落任务：撤回/终止与异步链驱动存在竞态——驱动入口的状态守卫
	// 只能挡住尚未起飞的推进，挡不住已在链上飞行的消息。这里在实例行锁事务内
	// 落库前终审，锁内读到的即权威状态。实例不存在（含终态归档后运行表行已删）
	// 一律拒绝，放行会落下无法溯源的孤儿任务；查询失败同样拒绝，错误以
	// ErrInstanceStateUnavailable 标记，供节点层识别瞬时故障后重试。
	// Suspended 落库即冻结：晚于挂起动作创建的任务直接以 suspended 入库，与级联
	// 挂起后的任务同态——恢复时随级联激活翻回，流程不会因缺任务卡死。
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		instanceID := *task.ProcessInstanceID
		err := s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
			inst, err := scope.Instances().Get(ctx, instanceID)
			if err != nil {
				return fmt.Errorf("instance %s state unavailable, refuse to create task (%v): %w",
					instanceID, err, ErrInstanceStateUnavailable)
			}
			if inst == nil {
				return fmt.Errorf("%w: %s", ErrInstanceNotFound, instanceID)
			}
			switch inst.Status {
			case string(enums.InstanceStatusTerminated),
				string(enums.InstanceStatusCancelled),
				string(enums.InstanceStatusFailed):
				return fmt.Errorf("instance %s is %s, cannot create task: %w",
					instanceID, inst.Status, ErrTaskTerminated)
			case string(enums.InstanceStatusSuspended):
				task.Status = string(enums.TaskStatusSuspended)
			}
			// 「待修改」任务按实例唯一：退回发起人由驳回路径建任务，同一实例的两个驳回
			// 几乎同时到达（或签两人同时驳回、智能体与并行分支同时拒绝）都会走到这里。
			// 先查后建没有唯一索引兜底，故在实例行锁内复判：已有未办结的待修改任务
			// 即不再落库，返回 ErrStarterResubmitExists 交调用方按已退回处理。
			if IsStarterResubmitTask(task) {
				exists, err := hasOpenStarterResubmitTask(ctx, scope.Tasks(), instanceID)
				if err != nil {
					return fmt.Errorf("failed to check existing starter resubmit task: %w", err)
				}
				if exists {
					return ErrStarterResubmitExists
				}
			}
			return scope.Tasks().Create(ctx, task)
		})
		if err != nil {
			if errors.Is(err, ErrStarterResubmitExists) {
				return "", fmt.Errorf("instance %s already returned to starter: %w", instanceID, err)
			}
			if errors.Is(err, ErrInstanceTerminal) || errors.Is(err, ErrInstanceNotFound) {
				return "", fmt.Errorf("instance %s cannot accept tasks: %w", instanceID, err)
			}
			return "", fmt.Errorf("failed to create task: %w", err)
		}
		return task.ID, nil
	}

	if err := s.taskDAO.Create(ctx, task); err != nil {
		return "", fmt.Errorf("failed to create task: %w", err)
	}

	return task.ID, nil
}

// GetInstanceEventContext 取实例的事件上下文：流程名/发起人/当前状态。
// 组件派发事件时补齐 TaskEvent 的实例字段用；实例不存在返回空串不报错
// （事件派发不因上下文缺失而失败）。实例已归档时回退历史表，
// GetProcessInstance 内部处理。
// 编译期锁定 TaskEventContextProvider 能力
var _ TaskEventContextProvider = (*TaskServiceImpl)(nil)

func (s *TaskServiceImpl) GetInstanceEventContext(ctx context.Context, instanceID string) (string, string, string, error) {
	if instanceID == "" || s.workflowEngine == nil {
		return "", "", "", nil
	}
	inst, err := s.workflowEngine.GetRuntimeService().GetProcessInstance(ctx, SystemActor(), instanceID)
	if err != nil {
		return "", "", "", fmt.Errorf("failed to get instance event context: %w", err)
	}
	if inst == nil {
		return "", "", "", nil
	}
	return inst.Name, inst.StartUserID, inst.Status, nil
}

// GetTask 根据任务ID获取任务详情
// 加载后强制租户校验，防止跨租户按 ID 枚举越权读取他人任务。
func (s *TaskServiceImpl) GetTask(ctx context.Context, actor Actor, taskID string) (*model.WfTask, error) {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return nil, fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to get task: %w", err)
	}

	if task == nil {
		return nil, fmt.Errorf("%w: task", ErrNotFound)
	}

	// 租户校验：actor 租户非空时任务必须同租户；空租户视为系统视角，跳过校验
	if err := ensureTenantAccess(ctx, "task", task.TenantID); err != nil {
		return nil, err
	}

	return task, nil
}

// QueryTasks 根据条件查询任务列表
func (s *TaskServiceImpl) QueryTasks(ctx context.Context, query *dto.TaskQuery) ([]*model.WfTask, int64, error) {
	if query == nil {
		return nil, 0, fmt.Errorf("query cannot be nil: %w", ErrValidation)
	}
	// QueryHistory=true 必须路由到历史表，否则归档到 wf_hi_task 的任务从统计中消失，
	// 且"运行时+历史"双查会变成对 wf_task 查两遍(活跃任务重复计数)。与 GetTaskList 同口径。
	if query.QueryHistory {
		return s.hiTaskDAO.List(ctx, query)
	}
	return s.taskDAO.List(ctx, query)
}

// GetActiveTasksByProcessInstanceID 根据流程实例ID获取所有活动任务
// 活动任务是指状态为 'ACTIVE' 或 'PENDING' 的任务.
func (s *TaskServiceImpl) GetActiveTasksByProcessInstanceID(ctx context.Context, processInstanceId string) ([]*model.WfTask, error) {
	if processInstanceId == "" {
		return nil, fmt.Errorf("processInstanceId cannot be empty")
	}

	query := &dto.TaskQuery{
		InstanceID: &processInstanceId,
	}
	query.Status = []string{string(enums.TaskStatusActive), string(enums.TaskStatusPending)}

	// 注释契约是"所有"活动任务：默认分页 10 条会截断，翻页取全量。
	tasks, err := listAllTasks(ctx, s.taskDAO, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query active tasks: %w", err)
	}

	return tasks, nil
}

// DeleteTask 删除任务
//
// 删除走 WithInstanceTx：避免 Delete 与 Complete 在同一 task 上并发，
// 否则一个分支已将该 task 推进到历史表，另一个分支又把它从活动表删除，
// 最终留下重复的终止态记录或丢失审批历史。
func (s *TaskServiceImpl) DeleteTask(ctx context.Context, actor Actor, taskID, reason string) error {
	ctx = bindActor(ctx, actor)
	userID := actor.UserID
	if taskID == "" || userID == "" {
		return fmt.Errorf("taskID and userID cannot be empty")
	}

	// 廉价读：解析 instanceID 并做权限校验，无锁
	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 权限校验：操作人取 actor.UserID。
	// 系统身份（引擎内部回滚/清理路径，如候选写入失败删任务）免用户级校验，
	// 但与普通删除走同一条持锁删除路径（WithInstanceTx）串行化——绕过锁直删会与
	// 并发 Complete 竞争，留下重复终止态记录或丢失审批历史（见本方法顶部注释）。
	isSystem := IsSystemActor(&actor)
	if !isSystem {
		// 租户校验：ctx 带身份时任务必须同租户（防跨租户删除）
		if u := GetUserFromCtx(ctx); u != nil && task.TenantID != u.TenantID {
			return fmt.Errorf("%w: task", ErrNotFound)
		}
		isAdmin := isWorkflowAdmin(GetUserFromCtx(ctx))
		if task.Assignee != nil && *task.Assignee != "" {
			// 已分配的任务：只有 assignee 可以删除
			if *task.Assignee != userID {
				return fmt.Errorf("task assigned to %s, operator %s: %w", *task.Assignee, userID, ErrPermissionDenied)
			}
		} else if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
			// 未分配的任务：只有流程发起人或管理员可以删除。
			// 查不到实例（含查询失败）一律拒绝——放行会删掉无法溯源的任务。
			instance, err := s.workflowEngine.GetRuntimeService().GetProcessInstance(ctx, ActorFromCtx(ctx), *task.ProcessInstanceID)
			if err != nil || instance == nil {
				return fmt.Errorf("cannot verify instance initiator, refuse to delete: %w", ErrPermissionDenied)
			}
			if !isInstanceStarterOrAdmin(instance, userID, isAdmin) {
				return fmt.Errorf("only the process initiator or admin can delete unassigned tasks: %w", ErrPermissionDenied)
			}
		}
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		// orphan/draft 任务：没有实例行可以锁定，直接走 Internal
		return s.deleteTaskInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.deleteTaskInternal(ctx, scope, taskID)
	})
}

// recheckDeleteTaskAuthz 锁内复校验纯字段鉴权（租户 + assignee）。
// initiator 校验（未分配任务的发起人）不在此复跑——instance.StartUserID 不可变，锁外已校验过；
// 这里只防"廉价读后任务被并发改派（assignee 变化）"的 TOCTOU 窗口。
func recheckDeleteTaskAuthz(ctx context.Context, task *model.WfTask) error {
	u := GetUserFromCtx(ctx)
	if u == nil || u.UserID == "" {
		return ErrAuthenticationRequired
	}
	// 系统身份（引擎内部级联清理）跳过用户级校验：系统租户为空，无法与任务租户比照。
	// 与 DeleteTask 顶部"系统身份免用户级校验"口径一致，也便于后续系统删除路径复用本方法。
	if IsSystemActor(u) {
		return nil
	}
	if task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if task.Assignee != nil && *task.Assignee != "" && *task.Assignee != u.UserID {
		return fmt.Errorf("task assigned to %s, operator %s: %w", *task.Assignee, u.UserID, ErrPermissionDenied)
	}
	return nil
}

// deleteTaskInternal 在已持有实例行锁的事务内执行 DeleteTask 实际逻辑。
// reason 当前未持久化（保留参数以匹配 public 签名），未来可写入审计日志。
func (s *TaskServiceImpl) deleteTaskInternal(ctx context.Context, scope *InstanceScope, taskID string) error {
	taskDAO := scope.Tasks()

	// 锁内复校：廉价读发生在加锁之前，任务可能在锁外校验后被并发改派。
	// 按持锁后的最新快照复跑纯字段鉴权，收窄 TOCTOU 窗口。
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := recheckDeleteTaskAuthz(ctx, task); err != nil {
		return err
	}

	// 活跃任务承载未决审批流，删除后节点既无人可完成、汇合点也凑不齐票数，
	// 实例就地卡死。用户删除仅允许终态任务；系统身份的回滚清理（候选写入失败、
	// 会签主任务回退）删的是刚创建、从未对用户可见的暂态行，不受此限。
	if !IsSystemActor(GetUserFromCtx(ctx)) {
		switch task.Status {
		case string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended):
			return fmt.Errorf("task %s is %s and still part of a running flow; only terminal tasks can be deleted: %w",
				task.ID, task.Status, ErrValidation)
		}
	}

	// 删除前归档到历史表，保留审计痕迹（与驳回回跳 supersede 同口径）。
	// 系统身份删的是刚创建、从未对用户可见的暂态行（候选写入失败回滚等），
	// 不归档。归档失败的行不删除，避免运行表与历史表都无记录的孤儿。
	if !IsSystemActor(GetUserFromCtx(ctx)) && task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		if err := scope.HiTasks().Create(ctx, taskToHiTask(task)); err != nil {
			return fmt.Errorf("failed to archive task before delete: %w", err)
		}
	}

	if err := taskDAO.Delete(ctx, taskID); err != nil {
		return fmt.Errorf("failed to delete task: %w", err)
	}
	return nil
}
