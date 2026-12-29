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
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/components/base"
	"github.com/rulego/rulego/utils/maps"
)

// WaitTaskNodeType 等待节点类型：流程停在该节点等外部系统按信号名回调唤醒，
// 续流由 RuntimeService.Signal 完成。
const WaitTaskNodeType = constants.NodeTypeWaitTask

// 等待节点登记为挂起节点类型：停在 waitTask 上的实例按挂起语义参与重启恢复
// 与合流恢复，卡死巡检不判为卡死。Redrivable=false：续跑越过节点本体按
// Success 续流，重入语义由 OnMsg 自查处理。
func init() {
	service.RegisterSuspendNodeType(WaitTaskNodeType, service.SuspendNodeOptions{Redrivable: false})
}

// WaitTaskNodeConfiguration 等待节点配置结构（节点 configuration 字段）。
type WaitTaskNodeConfiguration struct {
	// Signal 唤醒信号名：RuntimeService.Signal 以它匹配实例上等待中的任务行。
	// 部署期校验非空。
	Signal string `json:"signal"`

	// Timeout 超时处理策略：dueInMinutes 相对任务创建时刻，到期后由
	// TaskService.RunOverdueActions 按 Action 处理，取值与 userTask 一致。
	// waitTask 的解释：remind 提醒发起人（缺省）/ autoApprove 放行续跑 /
	// autoReject 终止实例。
	Timeout *TimeoutPolicy `json:"timeout,omitempty"`
}

// WaitTaskNode 等待节点。
// 任务行由节点自建，不经 TaskCreator 切面：切面的 Before 在 Signal 续跑重入
// 本节点时会重复建行，After 会在续流时把等待行误完成。恢复路径按任务行识别
// 重入：等待行仍在途则继续等待，已完成则续流。
type WaitTaskNode struct {
	Config         WaitTaskNodeConfiguration
	TaskService    service.TaskService
	RuntimeService service.RuntimeService
	// Clock 引擎时钟（可选）：due_date 写入与逾期巡检必须同一时钟，nil=进程本地时区。
	Clock          service.Clock
	CurrentNodeDef types.RuleNode
}

func (x *WaitTaskNode) Type() string {
	return WaitTaskNodeType
}

// New 创建新实例
func (x *WaitTaskNode) New() types.Node {
	return &WaitTaskNode{
		Config:         WaitTaskNodeConfiguration{},
		TaskService:    x.TaskService,
		RuntimeService: x.RuntimeService,
		Clock:          x.Clock,
	}
}

// Init 初始化组件
func (x *WaitTaskNode) Init(ruleConfig types.Config, configuration types.Configuration) error {
	if err := maps.Map2Struct(configuration, &x.Config); err != nil {
		return err
	}
	x.Config.Signal = strings.TrimSpace(x.Config.Signal)
	// 保存当前节点信息
	x.CurrentNodeDef = base.NodeUtils.GetSelfDefinition(configuration)
	// 配置合法性在部署期由 ValidateNodeConfiguration 拦截，这里只把未知的
	// 超时动作落回缺省。
	if x.Config.Timeout != nil && !waitTaskTimeoutActionKnown(x.Config.Timeout.Action) {
		logrus.Warnf("waitTask node %s has unknown timeout.action %q; fallback to remind", x.GetSelfId(), x.Config.Timeout.Action)
		x.Config.Timeout.Action = TimeoutActionRemind
	}
	return nil
}

// OnMsg 处理消息：
//   - 节点名下无等待任务行：创建一行后结束本轮驱动，等外部回调；
//   - 名下已有已完成行（Signal 唤醒后的续跑重入）：TellSuccess 续流；
//   - 名下仍有等待行（重启恢复/合流恢复的重入）：继续等待，不建重复行。
func (x *WaitTaskNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	defer recoverNodePanic(ctx, msg, WaitTaskNodeType, x.GetSelfId())
	processInstanceID := metaValue(msg, constants.KeyInstanceID)
	if processInstanceID == "" {
		ctx.TellFailure(msg, fmt.Errorf("process instance ID not found"))
		return
	}
	signal := strings.TrimSpace(x.Config.Signal)
	if signal == "" {
		ctx.TellFailure(msg, fmt.Errorf("waitTask node %s has no signal configured", x.GetSelfId()))
		return
	}

	// 查询与创建在同一把实例+节点锁内完成，防止并发重入在"查无任务"判定上
	// 竞争后重复建等待行。
	rows, created, err := func() ([]*model.WfTask, bool, error) {
		unlock := taskOpMutex.Lock(processInstanceID + "/" + x.GetSelfId())
		defer unlock()
		rows, err := x.waitTaskRows(ctx.GetContext(), processInstanceID)
		if err != nil {
			return nil, false, fmt.Errorf("failed to check existing wait tasks: %w", err)
		}
		if len(rows) == 0 {
			if err := x.createWaitTask(ctx, processInstanceID, msg, signal); err != nil {
				return nil, false, fmt.Errorf("failed to create wait task: %w", err)
			}
			return nil, true, nil
		}
		return rows, false, nil
	}()
	if err != nil {
		ctx.TellFailure(msg, err)
		return
	}
	if created {
		logrus.WithFields(logrus.Fields{"instanceId": processInstanceID, "nodeId": x.GetSelfId()}).
			Debugf("wait task created, waiting for signal %q", signal)
		ctx.DoOnEnd(msg, nil, "")
		return
	}

	if _, completed := classifyWaitTaskRows(rows); completed {
		// 信号已到、等待行已完成：续流。多行（异常并存）时同样只按成功推进，
		// 行的清理交给实例归档。
		logrus.WithFields(logrus.Fields{"instanceId": processInstanceID, "nodeId": x.GetSelfId()}).
			Debug("wait task completed, resuming flow")
		ctx.TellSuccess(msg)
		return
	}
	// 名下仍有等待行：继续等待，不建重复行也不重复续流
	ctx.DoOnEnd(msg, nil, "")
}

// waitTaskRows 取本实例本节点名下的等待任务行（含终态行，续跑判定要读它）。
func (x *WaitTaskNode) waitTaskRows(ctx context.Context, processInstanceID string) ([]*model.WfTask, error) {
	query := &dto.TaskQuery{
		InstanceID: &processInstanceID,
		TaskDefKey: x.GetSelfId(),
		TaskTypes:  []string{WaitTaskNodeType},
	}
	return fetchTasksPageAll(ctx, x.TaskService, service.ActorFromCtx(ctx), query)
}

// classifyWaitTaskRows 把节点名下的任务行分为仍在等待（active/pending/suspended）
// 与已完成两类。terminated/returned 等终态行不算已完成：那是实例级联终止的产物，
// 续跑由实例恢复机制负责。
func classifyWaitTaskRows(rows []*model.WfTask) (waiting, completed bool) {
	for _, r := range rows {
		if r == nil {
			continue
		}
		switch r.Status {
		case string(enums.TaskStatusCompleted):
			completed = true
		case string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended):
			waiting = true
		}
	}
	return waiting, completed
}

// createWaitTask 创建等待任务行：无办理人、创建即 active，信号名写入行变量
// （同键的业务变量被引擎值覆盖，Signal 匹配只认引擎写入的这份）。
func (x *WaitTaskNode) createWaitTask(ctx types.RuleContext, processInstanceID string, msg types.RuleMsg, signal string) error {
	// 同步实例"当前节点"监控字段：等待节点停住后实例详情/列表靠它展示流程位置。
	if x.RuntimeService != nil {
		if err := x.RuntimeService.UpdateInstanceCurrentActivity(ctx.GetContext(), processInstanceID, x.GetSelfId()); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instance_id": processInstanceID,
				"node_id":     x.GetSelfId(),
			}).Warn("update instance currentActivity failed; wait task creation continues")
		}
	}
	vars := extractVariables(ctx, msg)
	if vars == nil {
		vars = map[string]interface{}{}
	}
	vars[constants.VarsWaitTaskSignal] = signal
	varsJSON := serializeVariables(vars)

	now := time.Now()
	// due_date 基准与逾期巡检同源取引擎时钟；CreatedAt 仍按本地墙钟存储约定。
	dueBase := now
	if x.Clock != nil {
		dueBase = x.Clock.Now()
	}
	task := &model.WfTask{
		ProcessInstanceID: &processInstanceID,
		ProcessID:         metaValue(msg, constants.KeyProcessID),
		TaskDefKey:        x.GetSelfId(),
		TaskType:          WaitTaskNodeType,
		Name:              x.GetSelfName(),
		Description:       nil,
		Status:            string(enums.TaskStatusActive),
		Variables:         &varsJSON,
		TenantID:          metaValue(msg, constants.KeyTenantID),
		CreatedBy:         constants.UserSystem,
		CreatedAt:         now,
		DueDate:           waitTaskDueDate(x.Config.Timeout, dueBase),
	}
	_, err := x.TaskService.CreateTask(ctx.GetContext(), service.SystemActor(), task)
	return err
}

// waitTaskDueDate 计算等待任务行的到期时间：相对创建时刻的 timeout.dueInMinutes。
// 未配置或非法时返回 nil，行永不过期，只能靠 Signal 唤醒。
func waitTaskDueDate(p *TimeoutPolicy, base time.Time) *time.Time {
	if p != nil && p.DueInMinutes > 0 {
		due := base.Add(time.Duration(p.DueInMinutes) * time.Minute)
		return &due
	}
	return nil
}

// waitTaskTimeoutActionKnown 等待节点超时动作取值是否已知：与 userTask 同一词表，
// 已注册的自定义动作也算已知。
func waitTaskTimeoutActionKnown(action string) bool {
	switch action {
	case "", TimeoutActionRemind, TimeoutActionAutoApprove, TimeoutActionAutoReject:
		return true
	}
	return service.IsTimeoutActionRegistered(action)
}

func (x *WaitTaskNode) Destroy() {
}

// GetSelfId 获取当前节点ID
func (x *WaitTaskNode) GetSelfId() string {
	return selfID(x.CurrentNodeDef, WaitTaskNodeType)
}

// GetSelfName 获取当前节点Name
func (x *WaitTaskNode) GetSelfName() string {
	return selfName(x.CurrentNodeDef)
}
