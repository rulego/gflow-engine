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
	"fmt"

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
)

// OverdueRunStats 一轮超时动作执行的计数。
type OverdueRunStats struct {
	Reminded    int // 已派发 overdue 事件的任务数
	AutoHandled int // 超时自动通过/拒绝的任务数
	Custom      int // 交给自定义动作处理的任务数
	Failed      int // 处理失败、留待下一轮的任务数
}

// RunOverdueActions 扫描已过期的 userTask 并执行节点配置的超时动作：remind（缺省）
// 派发 TaskEventOverdue，autoApprove / autoReject 以系统身份办理，其余交给注册的同名
// TimeoutActionHandler。宿主负责定时调用，多副本部署由宿主做主副本门控。单个任务
// 失败只计数不中断整轮。
func (s *TaskServiceImpl) RunOverdueActions(ctx context.Context, limit int) (OverdueRunStats, error) {
	tasks, err := s.ScanOverdueTasks(ctx, limit)
	if err != nil {
		return OverdueRunStats{}, err
	}
	var stats OverdueRunStats
	cache := map[string]map[string]string{}
	for _, task := range tasks {
		if task == nil || task.TaskType != constants.TaskTypeUserTask {
			continue
		}
		action := s.overdueActionForTask(ctx, task, cache)
		if action == "" || action == TimeoutActionRemind {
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

// timeoutActionFromNode 取 userTask 节点配置的超时动作，未配置返回空串。
func timeoutActionFromNode(node *types.RuleNode) string {
	if node.Type != constants.NodeTypeUserTask {
		return ""
	}
	policy, ok := node.Configuration["timeout"].(map[string]interface{})
	if !ok {
		return ""
	}
	action, _ := policy["action"].(string)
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

// remindOverdueTask 派发逾期提醒事件，返回是否派发。无办理人的待认领任务不派发。
func (s *TaskServiceImpl) remindOverdueTask(ctx context.Context, task *model.WfTask) bool {
	if task.Assignee == nil || *task.Assignee == "" {
		return false
	}
	evt := TaskEvent{
		Type:       TaskEventOverdue,
		TaskID:     task.ID,
		TaskDefKey: task.TaskDefKey,
		ProcessID:  task.ProcessID,
		TenantID:   task.TenantID,
		TaskName:   task.Name,
		ToUsers:    []string{*task.Assignee},
		Source:     EventSourceInternal,
		DueTime:    task.DueDate,
	}
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		evt.InstanceID = *task.ProcessInstanceID
		if name, starter, status, cerr := s.GetInstanceEventContext(ctx, evt.InstanceID); cerr == nil {
			evt.ProcessName, evt.StartUserID, evt.InstanceStatusAfter = name, starter, status
		}
	}
	DispatchTaskEvent(s.workflowEngine.GetTaskEventListener(), evt, ctx)
	return true
}

// autoHandleOverdueTask 以系统身份执行超时自动通过/拒绝。内部调用模式跳过办理人校验
// （待认领任务无办理人也能处理），行锁与幂等语义沿用 Approve/Reject。
func (s *TaskServiceImpl) autoHandleOverdueTask(ctx context.Context, task *model.WfTask, action string) error {
	ctx = WithInternalCallingMode(ctx)
	if action == TimeoutActionAutoApprove {
		return s.Approve(ctx, SystemActor(), task.ID, OverdueAutoApproveComment, nil)
	}
	return s.Reject(ctx, SystemActor(), task.ID, OverdueAutoRejectComment, nil)
}

// dispatchTimeoutAction 把自定义超时动作交给同名注册的处理器。
func (s *TaskServiceImpl) dispatchTimeoutAction(ctx context.Context, task *model.WfTask, action string) error {
	h := LookupTimeoutActionHandler(action)
	if h == nil {
		return fmt.Errorf("timeout action %q has no registered handler", action)
	}
	return h.HandleTimeout(ctx, task)
}
