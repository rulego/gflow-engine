// This file contains small private helpers shared across TaskServiceImpl methods:
// rule-string accessor, task-to-history conversion, and the numeric
// type-coercion helper used by countersign progress aggregation.

package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/sirupsen/logrus"
)

// TaskFetchAllPageSize 翻页取全量任务的单页大小：正常一轮取完，循环翻页
// 只为防御极端形态下的慢分页。组件层全量语义查询共用同一口径。
const TaskFetchAllPageSize = 1000

// taskPageLister 由运行表与历史表的任务 DAO 同时满足，listAllTasks 据此翻页取全量。
type taskPageLister interface {
	List(ctx context.Context, query *dto.TaskQuery) ([]*model.WfTask, int64, error)
}

// rejectAggregateTaskTarget 改派/解除分配只作用于具体办理人的任务行：会签/票签
// 节点的聚合行没有直接 assignee，审批人挂在其子任务上。把聚合行当普通任务改写会让
// complete 侧以“父任务有无 assignee”区分加签/聚合语义的判定漂移（早期一票否决不再
// 立即定局、阈值达成后节点挂起等改派管理员表态），解除分配还会把聚合行置 Pending
// 暴露进候选池。管理端任务列表不过滤聚合行，这里在锁内显式拒绝并指回子任务。
func rejectAggregateTaskTarget(ctx context.Context, taskDAO TaskStore, task *model.WfTask) error {
	if task.ParentID != nil && *task.ParentID != "" {
		return nil // 子任务本身有明确办理人，可以改派/解除分配
	}
	// 聚合行的定义是没有直接 assignee（审批人挂在子任务上）。旧版会签主任务带
	// assignee 且下挂子行，不属于聚合格，保持历史行为允许改派。
	if task.Assignee != nil && *task.Assignee != "" {
		return nil
	}
	at := enums.ApprovalType(task.ApprovalType)
	if at != enums.ApprovalTypeCountersign && at != enums.ApprovalTypeVote {
		return nil
	}
	subs, err := taskDAO.GetByParentID(ctx, task.ID)
	if err != nil {
		return fmt.Errorf("failed to check aggregate sub-tasks: %w", err)
	}
	if len(subs) == 0 {
		return nil
	}
	return fmt.Errorf("task %s is the aggregate row of a %s node with %d sub-task(s); target one of its sub-tasks instead: %w", task.ID, at, len(subs), ErrValidation)
}

// listAllTasks 按 query 条件翻页取全量任务。task_dao.List 无条件分页，
// pageSize 未设时回落默认 10，同节点清理/恢复、减签、节点置换这类全量语义
// 的调用会被截断：留下幽灵待办，或漏恢复/漏减签该命中的行。
func listAllTasks(ctx context.Context, taskDAO taskPageLister, query *dto.TaskQuery) ([]*model.WfTask, error) {
	var all []*model.WfTask
	for page := 1; ; page++ {
		pageQuery := *query
		pageQuery.Page = page
		pageQuery.PageSize = TaskFetchAllPageSize
		// 同毫秒创建的行在仅按 created_at 排序时跨页顺序不定，id 作稳定第二排序键
		pageQuery.SecondaryOrderByID = true
		pageTasks, total, err := taskDAO.List(ctx, &pageQuery)
		if err != nil {
			return nil, err
		}
		all = append(all, pageTasks...)
		if int64(len(all)) >= total || len(pageTasks) == 0 {
			return all, nil
		}
	}
}

// getApprovalRuleString 读取审批规则字符串（nil 安全，空串兜底）。
func (s *TaskServiceImpl) getApprovalRuleString(rule *string) string {
	if rule == nil {
		return ""
	}
	return *rule
}

// taskToHiTask converts a WfTask to WfHiTask for archiving to history.
func taskToHiTask(task *model.WfTask) *model.WfHiTask {
	return &model.WfHiTask{
		ID:                task.ID,
		ProcessInstanceID: task.ProcessInstanceID,
		ProcessID:         task.ProcessID,
		TaskDefKey:        &task.TaskDefKey,
		TaskType:          task.TaskType,
		Name:              task.Name,
		Description:       task.Description,
		ParentID:          task.ParentID,
		Status:            task.Status,
		Assignee:          task.Assignee,
		Owner:             task.Owner,
		DueDate:           task.DueDate,
		Priority:          task.Priority,
		FormKey:           task.FormKey,
		Variables:         task.Variables,
		ClaimedAt:         task.ClaimedAt,
		ApprovalType:      task.ApprovalType,
		ApprovalRule:      task.ApprovalRule,
		DelegateFrom:      task.DelegateFrom,
		DelegateReason:    task.DelegateReason,
		DelegateTime:      task.DelegateTime,
		EndedAt:           task.EndedAt,
		Comment:           task.Comment,
		EndReason:         task.EndReason,
		Duration:          task.Duration,
		TenantID:          task.TenantID,
		CreatedBy:         task.CreatedBy,
		CreatedAt:         task.CreatedAt,
		UpdatedBy:         task.UpdatedBy,
		UpdatedAt:         task.UpdatedAt,
		SequenceOrder:     task.SequenceOrder,
	}
}

// instanceToHiInstance converts a WfInstance to WfHiInstance for archiving to
// history. 携带字段逐一对应拷贝；status/endReason/endedAt 等终结口径由调用方
// 按各自路径覆写。
func instanceToHiInstance(instance *model.WfInstance) *model.WfHiInstance {
	return &model.WfHiInstance{
		ID:              instance.ID,
		ProcessID:       instance.ProcessID,
		BusinessKey:     instance.BusinessKey,
		Name:            instance.Name,
		Status:          instance.Status,
		Variables:       instance.Variables,
		CurrentActivity: instance.CurrentActivity,
		Priority:        instance.Priority,
		ParentID:        instance.ParentID,
		TenantID:        instance.TenantID,
		CreatedBy:       instance.CreatedBy,
		CreatedAt:       instance.CreatedAt,
		UpdatedBy:       instance.UpdatedBy,
		UpdatedAt:       instance.UpdatedAt,
		EndReason:       instance.EndReason,
		Duration:        instance.Duration,
		EndedAt:         instance.EndedAt,
		StartUserID:     instance.StartUserID,
	}
}

// ensureTargetUserInTenant 转办/委派/改派/加签的目标用户租户归属与启用校验。
// 统一走租户归属鉴权守卫（未实现 TenantMembershipChecker 时跳过，缺口由装配期
// TenantMembershipGuard.Validate 统一告警/严格模式拒绝）；身份服务实现
// ActiveUserChecker 时校验目标启用，停用用户接手任务即无人可办，action 仅用于
// 错误信息标注动作来源。
func (s *TaskServiceImpl) ensureTargetUserInTenant(ctx context.Context, task *model.WfTask, userID, action string) error {
	if s.workflowEngine == nil || task == nil {
		return nil
	}
	identity := s.workflowEngine.GetIdentityService()
	guard := NewTenantMembershipGuard(identity)
	if err := guard.EnsureUserInTenant(ctx, task.TenantID, userID); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	if checker, ok := identity.(ActiveUserChecker); ok && identity != nil {
		active, err := checker.AreActiveUsers(ctx, task.TenantID, []string{userID})
		if err != nil {
			return fmt.Errorf("%s: failed to check target user status: %w", action, err)
		}
		if !active[userID] {
			return fmt.Errorf("%s: target user %s is not active: %w", action, userID, ErrValidation)
		}
	}
	return nil
}

// displayUserName 系统评论里的用户展示：优先经宿主 IdentityService 的可选扩展
// UserDisplayNameResolver 取姓名，未实现/查询失败/查不到退回用户 ID；未签收任务
// 无办理人，占位「（未签收）」。
func (s *TaskServiceImpl) displayUserName(ctx context.Context, tenantID, userID string) string {
	if userID == "" {
		return "（未签收）"
	}
	if s != nil && s.workflowEngine != nil {
		if resolver, ok := s.workflowEngine.GetIdentityService().(UserDisplayNameResolver); ok {
			if name, err := resolver.GetUserDisplayName(ctx, tenantID, userID); err == nil {
				if name = strings.TrimSpace(name); name != "" {
					return name
				}
			}
		}
	}
	return userID
}

// driveAfterCommit 事务提交后的链驱动，失败只告警：状态已落库，向上报错
// 是对用户报假失败（重试会撞幂等拒绝），还会中断 postCommit 链上后续钩子。
// 推进失败的实例由卡死巡检/重驱补救。
// 驱动前剥离请求 ctx 的取消信号：任务已提交完成，客户端断连中断 ExecuteNext
// 会留下 active 但零待办的实例（与 DispatchTaskEvent 的 WithoutCancel 同理，
// 把该约束从调用纪律降为实现保证）。
func (s *TaskServiceImpl) driveAfterCommit(ctx context.Context, instanceID, nodeID string, vars map[string]interface{}) {
	ctx = context.WithoutCancel(ctx)
	if err := s.workflowEngine.GetRuntimeServiceInternal().ExecuteNext(ctx, instanceID, nodeID, vars); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"instanceId": instanceID,
			"node":       nodeID,
		}).Error("post-commit drive failed; committed state stands, instance awaits stuck-instance rescue")
	}
}

// StripReentrySnapshot 重入（退回/驳回回跳/终态收回重开）传给 ExecuteNext 的
// 变量快照净化：剥引擎保留标记键与审批结果约定键。带上上一轮的 approved 残留，
// 重建任务被普通 Complete 消费时会带着旧投票结果静默自动通过。
func StripReentrySnapshot(vars map[string]interface{}) map[string]interface{} {
	vars = stripReservedTaskVars(vars)
	if vars == nil {
		return nil
	}
	if _, hasApproved := vars[constants.VarsApproved]; !hasApproved {
		if _, hasComment := vars[constants.VarsComment]; !hasComment {
			return vars
		}
	}
	out := make(map[string]interface{}, len(vars))
	for k, v := range vars {
		if k == constants.VarsApproved || k == constants.VarsComment {
			continue
		}
		out[k] = v
	}
	return out
}
