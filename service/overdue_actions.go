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

package service

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"
)

// 超时动作名，取节点 configuration.timeout.action。
const (
	// TimeoutActionRemind 到期提醒办理人（缺省动作），派发 TaskEventOverdue
	TimeoutActionRemind = "remind"
	// TimeoutActionAutoApprove 到期以系统身份自动通过
	TimeoutActionAutoApprove = "autoApprove"
	// TimeoutActionAutoReject 到期以系统身份自动拒绝
	TimeoutActionAutoReject = "autoReject"
)

// 超时自动办理写入审批意见的文案。
const (
	OverdueAutoApproveComment = "超时自动通过（节点超时策略）"
	OverdueAutoRejectComment  = "超时自动拒绝（节点超时策略）"
	// OverdueDelegatedPrefix 协办中的票超时定局时加在系统意见前的说明
	OverdueDelegatedPrefix = "协办人超时未办理，"
)

// OverdueRunStats 一轮超时动作执行的计数。
type OverdueRunStats struct {
	Reminded    int // 已派发 overdue 事件的任务数
	AutoHandled int // 超时自动通过/拒绝的任务数
	Custom      int // 交给自定义动作处理的任务数
	Failed      int // 处理失败、留待下一轮的任务数
}

// RunOverdueActions 扫描已过期的 userTask 与 waitTask 并执行节点配置的超时动作。
// remind（缺省）派发 TaskEventOverdue：审批任务提醒办理人，待签收的提醒全部候选人，
// waitTask 提醒发起人；autoApprove / autoReject 以系统身份办理，waitTask 分别为到期放行
// 续跑与到期终止实例；其余交给注册的同名 TimeoutActionHandler，没注册的按提醒处理。
// 宿主负责定时调用，多副本部署由宿主做主副本门控。单个任务失败只计数不中断整轮。
func (s *TaskServiceImpl) RunOverdueActions(ctx context.Context, limit int) (OverdueRunStats, error) {
	tasks, err := s.ScanOverdueTasks(ctx, limit)
	if err != nil {
		return OverdueRunStats{}, err
	}
	var stats OverdueRunStats
	cache := map[string]map[string]string{}
	// 父子任务同轮到期时先处理子任务（加签子任务/会签子任务），再处理聚合父行：
	// 单签+加签、会签/票签的子票办结后才能判定父行；反过来父行会先撞未决子任务
	// 守卫失败并拖到下一轮巡检。
	sort.SliceStable(tasks, func(i, j int) bool {
		iChild := tasks[i] != nil && tasks[i].ParentID != nil && *tasks[i].ParentID != ""
		jChild := tasks[j] != nil && tasks[j].ParentID != nil && *tasks[j].ParentID != ""
		return iChild && !jChild
	})
	for _, task := range tasks {
		if task == nil || !isOverdueActionTaskType(task.TaskType) {
			continue
		}
		action := s.overdueActionForTask(ctx, task, cache)
		if LookupTimeoutActionHandler(action) == nil && action != TimeoutActionAutoApprove && action != TimeoutActionAutoReject {
			if action != "" && action != TimeoutActionRemind {
				logrus.WithFields(logrus.Fields{"taskId": task.ID, "action": action}).
					Warn("overdue action has no registered handler; remind instead")
			}
			action = TimeoutActionRemind
		}
		if action == TimeoutActionRemind {
			if s.remindOverdueTask(ctx, task) {
				stats.Reminded++
			}
			continue
		}
		var herr error
		if action == TimeoutActionAutoApprove || action == TimeoutActionAutoReject {
			herr = s.autoHandleOverdueTask(ctx, task, action)
		} else {
			herr = s.dispatchTimeoutAction(ctx, task, action)
		}
		if herr != nil {
			// 同一轮内子任务达阈值/否决后，快照里剩余的兄弟子任务或已定局的父行
			// 已被引擎置为终态：内置超时动作跳过即可，不记 Failed。
			if (action == TimeoutActionAutoApprove || action == TimeoutActionAutoReject) &&
				(errors.Is(herr, ErrTaskTerminated) || errors.Is(herr, ErrTaskAlreadyCompleted)) {
				continue
			}
			stats.Failed++
			logrus.WithError(herr).WithFields(logrus.Fields{"taskId": task.ID, "action": action}).
				Warn("overdue action failed; retried next sweep")
			continue
		}
		if action == TimeoutActionAutoApprove || action == TimeoutActionAutoReject {
			stats.AutoHandled++
		} else {
			stats.Custom++
		}
	}
	return stats, nil
}

// isOverdueActionTaskType 超时巡检处置的任务类型：审批任务与等待节点行。其余
// 类型（延时、抄送、轨迹行等）的 due_date 不由本巡检消费。
func isOverdueActionTaskType(taskType string) bool {
	return taskType == constants.TaskTypeUserTask || taskType == constants.TaskTypeWaitTask
}

// nodeTimeoutPolicy 取节点的超时策略配置：timeout 与兼容键 timeoutPolicy 两个键都认
// （写过 due_date 的存量定义升级后须继续生效），都没有返回 nil。动作解析、详情展示、
// 收回重计时的读取都走这里，口径一致。
func nodeTimeoutPolicy(node *types.RuleNode) map[string]interface{} {
	if node == nil {
		return nil
	}
	for _, key := range []string{"timeout", "timeoutPolicy"} {
		if p, ok := node.Configuration[key].(map[string]interface{}); ok {
			return p
		}
	}
	return nil
}

// timeoutActionFromNode 取 userTask / waitTask 节点配置的超时动作，未配置返回空串。
func timeoutActionFromNode(node *types.RuleNode) string {
	if node.Type != constants.NodeTypeUserTask && node.Type != constants.NodeTypeWaitTask {
		return ""
	}
	action, _ := nodeTimeoutPolicy(node)["action"].(string)
	return action
}

// overdueActionForTask 解析任务所属节点配置的超时动作。定义行按任务的 ProcessID 取，
// 策略随部署版本固定；定义读取或解析失败按空串处理并留痕。cache 以 processID 为键
// 缓存整条链各节点的动作，一轮巡检内复用。
func (s *TaskServiceImpl) overdueActionForTask(ctx context.Context, task *model.WfTask, cache map[string]map[string]string) string {
	if task.ProcessID == "" || task.TaskDefKey == "" {
		return ""
	}
	actions, ok := cache[task.ProcessID]
	if !ok {
		actions = map[string]string{}
		proc, err := s.workflowEngine.GetProcessService().Get(ctx, task.ProcessID)
		switch {
		case err != nil || proc == nil:
			logrus.WithError(err).WithField("processId", task.ProcessID).
				Warn("overdue sweep: load process definition failed")
		default:
			if rc, perr := proc.ToRuleChain(); perr == nil && rc != nil {
				for _, node := range rc.Metadata.Nodes {
					actions[node.Id] = timeoutActionFromNode(node)
				}
			} else {
				logrus.WithError(perr).WithField("processId", task.ProcessID).
					Warn("overdue sweep: parse process definition failed")
			}
		}
		cache[task.ProcessID] = actions
	}
	return actions[task.TaskDefKey]
}

// remindOverdueTask 派发逾期提醒事件，返回是否派发。接收人见 overdueRemindTargets，
// 没有接收人就不派发。
func (s *TaskServiceImpl) remindOverdueTask(ctx context.Context, task *model.WfTask) bool {
	listener := s.workflowEngine.GetTaskEventListener()
	if listener == nil {
		return false
	}
	toUsers := s.overdueRemindTargets(ctx, task)
	if len(toUsers) == 0 {
		return false
	}
	unassigned := task.Assignee == nil || *task.Assignee == ""
	evt := TaskEvent{
		Type:          TaskEventOverdue,
		TaskID:        task.ID,
		TaskDefKey:    task.TaskDefKey,
		ProcessID:     task.ProcessID,
		TenantID:      task.TenantID,
		TaskName:      task.Name,
		ToUsers:       toUsers,
		Source:        EventSourceInternal,
		DueTime:       task.DueDate,
		AwaitingClaim: unassigned && task.TaskType == constants.TaskTypeUserTask,
	}
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		evt.InstanceID = *task.ProcessInstanceID
		if name, starter, status, cerr := s.GetInstanceEventContext(ctx, evt.InstanceID); cerr == nil {
			evt.ProcessName, evt.StartUserID, evt.InstanceStatusAfter = name, starter, status
		}
	}
	DispatchTaskEvent(listener, evt, ctx)
	return true
}

// overdueRemindTargets 逾期提醒的接收人：审批任务取办理人，待签收的取展开后的候选人；
// 等待节点行无办理人，在等外部系统回调，提醒发给实例发起人。解析不到接收人时不提醒。
// 协办中的票同时提醒原审批人：协办人逾期未办时，原审批人可以收回协办自己办理。
func (s *TaskServiceImpl) overdueRemindTargets(ctx context.Context, task *model.WfTask) []string {
	if task.Assignee != nil && *task.Assignee != "" {
		if task.Owner != nil && *task.Owner != "" && *task.Owner != *task.Assignee {
			return []string{*task.Assignee, *task.Owner}
		}
		return []string{*task.Assignee}
	}
	if task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return nil
	}
	instanceID := *task.ProcessInstanceID
	if task.TaskType == constants.TaskTypeWaitTask {
		if _, starter, _, cerr := s.GetInstanceEventContext(ctx, instanceID); cerr == nil && starter != "" {
			return []string{starter}
		}
		return nil
	}
	candidates, err := s.GetTaskCandidates(ctx, SystemActor(), instanceID, task.TaskDefKey)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{"taskId": task.ID}).
			Warn("overdue sweep: expand candidates failed; remind retried next sweep")
		return nil
	}
	users := make([]string, 0, len(candidates))
	for _, c := range candidates {
		// 封池占位候选不是真实用户，进收件人会向不存在的账号发提醒，
		// 且发送失败会拖住整任务的提醒标记（不记标记、每轮重试）。
		if c == nil || c.EntityID == "" || c.EntityID == constants.ParkedCandidatePlaceholder {
			continue
		}
		users = append(users, c.EntityID)
	}
	return users
}

// autoHandleOverdueTask 以系统身份执行超时自动通过/拒绝。审批任务行走内部调用
// 模式跳过办理人校验（待认领任务无办理人也能处理），行锁与幂等语义沿用
// Approve/Reject；等待节点行转 autoHandleOverdueWaitTask。
// 超时时长自任务创建起计时，协办不暂停计时：协办人到期未办理时按节点策略直接定局，
// 原审批人不再终审，意见里写明缘由。
func (s *TaskServiceImpl) autoHandleOverdueTask(ctx context.Context, task *model.WfTask, action string) error {
	if task.TaskType == constants.TaskTypeWaitTask {
		return s.autoHandleOverdueWaitTask(ctx, task, action)
	}
	ctx = WithInternalCallingMode(ctx)
	if action == TimeoutActionAutoApprove {
		return s.Approve(ctx, SystemActor(), task.ID, delegatedOverdueComment(task, OverdueAutoApproveComment), nil)
	}
	return s.Reject(ctx, SystemActor(), task.ID, delegatedOverdueComment(task, OverdueAutoRejectComment), nil)
}

// delegatedOverdueComment 协办中的票超时定局时在系统意见前注明协办人未办理。
func delegatedOverdueComment(task *model.WfTask, comment string) string {
	if task.Owner != nil && *task.Owner != "" {
		return OverdueDelegatedPrefix + comment
	}
	return comment
}

// dispatchTimeoutAction 把自定义超时动作交给同名注册的处理器。
func (s *TaskServiceImpl) dispatchTimeoutAction(ctx context.Context, task *model.WfTask, action string) error {
	h := LookupTimeoutActionHandler(action)
	if h == nil {
		return fmt.Errorf("timeout action %q has no registered handler", action)
	}
	return h.HandleTimeout(ctx, task)
}

// autoHandleOverdueWaitTask 等待节点行的超时自动办理：
//   - autoApprove：到期放行。实例行锁事务内完成等待行并登记提交后续跑，与 Signal
//     唤醒共用同一条完成路径；等待行不是审批票，不走 Approve 的审批语义
//   - autoReject：到期终止实例，级联终止任务、归档并派发 terminated 事件
func (s *TaskServiceImpl) autoHandleOverdueWaitTask(ctx context.Context, task *model.WfTask, action string) error {
	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return fmt.Errorf("wait task %s has no process instance, cannot handle overdue %s", task.ID, action)
	}
	switch action {
	case TimeoutActionAutoApprove:
		ctx = WithInternalCallingMode(bindActor(ctx, SystemActor()))
		signal := waitTaskRowSignal(task)
		if signal == "" {
			return fmt.Errorf("wait task %s carries no signal, cannot resume on timeout", task.ID)
		}
		// 信号置完成与提交后续跑都在 RuntimeServiceInternal 上（ExecuteNext 需要引擎
		// 句柄）；自定义运行时实现不支持等待节点超时放行，按处理失败留待下一轮。
		rs := s.workflowEngine.GetRuntimeServiceInternal()
		if rs == nil {
			return fmt.Errorf("wait task timeout approve requires the engine runtime service")
		}
		return rs.SignalWaitTaskTimeout(ctx, instanceID, task.TaskDefKey, signal)
	case TimeoutActionAutoReject:
		return s.workflowEngine.GetRuntimeService().TerminateProcessInstance(
			WithInternalCallingMode(ctx), SystemActor(), instanceID, OverdueAutoRejectComment)
	default:
		return fmt.Errorf("timeout action %q is not applicable to wait tasks", action)
	}
}
