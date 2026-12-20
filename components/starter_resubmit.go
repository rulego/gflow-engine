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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// StarterResubmitDescription 「待修改」任务的说明：发起人打开待办时据此知道该做什么。
const StarterResubmitDescription = "审批被退回，请修改表单后重新提交"

// starterResubmitDeps 退回发起人时建「待修改」任务所需的依赖。
type starterResubmitDeps struct {
	runtime  service.RuntimeServiceInternal
	tasks    service.TaskServiceInternal
	listener service.TaskEventListener
}

// createStarterResubmitTask 退回发起人：给发起人建一张「待修改」任务，流程停在这里，
// 等发起人修改表单重新提交后才从开始节点继续，或者放弃、实例就此结束。
// 任务挂在开始节点上（TaskDefKey 为开始节点 ID），办理人是实例发起人；变量快照取
// 退回时刻的最新值，发起人在这份快照上修改。任务行带退回标记键（值为退回原因），
// 重新提交与放弃两个写入口据此识别。
func createStarterResubmitTask(ctx types.RuleContext, msg types.RuleMsg, deps starterResubmitDeps, instanceID, startNodeID string, vars map[string]interface{}, reason string) error {
	if deps.runtime == nil || deps.tasks == nil {
		return fmt.Errorf("runtime or task service unavailable")
	}
	nodeCtx := ctx.GetContext()
	instance, err := deps.runtime.GetProcessInstance(nodeCtx, actorFromCtxOrMeta(ctx, msg), instanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil || instance.StartUserID == "" {
		return fmt.Errorf("process instance %s has no starter to return to", instanceID)
	}
	tenantID := metaValue(msg, constants.KeyTenantID)
	if tenantID == "" {
		tenantID = instance.TenantID
	}
	processID := metaValue(msg, constants.KeyProcessID)
	if processID == "" {
		processID = instance.ProcessID
	}

	// 消息不带变量对象（合流后的数组载荷等）时回退实例变量，表单数据不丢
	snapshot := make(map[string]interface{}, len(vars)+1)
	for k, v := range vars {
		snapshot[k] = v
	}
	if len(vars) == 0 && instance.Variables != nil {
		if instVars, perr := service.ParseVariablesJSON(instance.Variables); perr == nil {
			for k, v := range instVars {
				snapshot[k] = v
			}
		}
	}
	snapshot[constants.VarsStarterResubmit] = reason
	varsJSON := serializeVariables(snapshot)

	desc := StarterResubmitDescription
	assignee := instance.StartUserID
	task := &model.WfTask{
		ProcessInstanceID: &instanceID,
		ProcessID:         processID,
		TaskDefKey:        startNodeID,
		TaskType:          UserTaskNodeType,
		Name:              nodeNameOf(ctx, startNodeID),
		Description:       &desc,
		Status:            string(enums.TaskStatusActive),
		Assignee:          &assignee,
		Variables:         &varsJSON,
		ApprovalType:      string(enums.ApprovalTypeSingle),
		TenantID:          tenantID,
		CreatedBy:         constants.UserSystem,
		CreatedAt:         time.Now(),
	}
	taskID, err := deps.tasks.CreateTask(nodeCtx, service.SystemActor(), task)
	if err != nil {
		if errors.Is(err, service.ErrStarterResubmitExists) {
			// 同一实例的另一个驳回已经建过待修改任务：流程已停在发起人，
			// 不重复建任务，也不重复发待办通知
			logrus.WithField("instance_id", instanceID).Info("starter resubmit task already exists, skip duplicate")
			return nil
		}
		return fmt.Errorf("failed to create starter resubmit task: %w", err)
	}

	// 实例当前节点同步到开始节点：待办列表与流程图据此显示流程停在发起人
	if err := deps.runtime.UpdateInstanceCurrentActivity(nodeCtx, instanceID, startNodeID); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{"instance_id": instanceID, "node_id": startNodeID}).
			Warn("update instance currentActivity to start node failed; resubmit task is created anyway")
	}

	// 待办事件：发起人收到通知；办理人已离岗或停用时由宿主按既有规则改投
	if deps.listener != nil {
		service.DispatchTaskEvent(deps.listener, service.TaskEvent{
			Type:                service.TaskEventAssigned,
			TaskID:              taskID,
			TaskDefKey:          startNodeID,
			InstanceID:          instanceID,
			ProcessID:           processID,
			TenantID:            tenantID,
			ProcessName:         instance.Name,
			StartUserID:         instance.StartUserID,
			InstanceStatusAfter: instance.Status,
			TaskName:            task.Name,
			ToUsers:             []string{assignee},
			FromUser:            operatorFromCtx(nodeCtx),
			Reason:              reason,
			Timestamp:           time.Now(),
		}, nodeCtx)
	}
	return nil
}

// nodeTypeOf 取节点在流程定义里的类型；取不到时返回空串。
func nodeTypeOf(ctx types.RuleContext, nodeID string) string {
	def := getRuleChainDefinition(ctx)
	if def != nil {
		for _, nd := range def.Metadata.Nodes {
			if nd.Id == nodeID {
				return nd.Type
			}
		}
	}
	return ""
}

// nodeNameOf 取节点在流程定义里的显示名；取不到时回退节点 ID。
func nodeNameOf(ctx types.RuleContext, nodeID string) string {
	def := getRuleChainDefinition(ctx)
	if def != nil {
		for _, nd := range def.Metadata.Nodes {
			if nd.Id == nodeID {
				if name := strings.TrimSpace(nd.Name); name != "" {
					return name
				}
				break
			}
		}
	}
	return nodeID
}

// aiRejectReason 从消息变量里取智能体的拒绝理由：原始输出去掉裁决标记行，
// 只留给发起人看的说明；取不到时返回空串。
func aiRejectReason(vars map[string]interface{}) string {
	output := ""
	switch v := vars[AIAgentReservedKey].(type) {
	case string:
		output = v
	case map[string]interface{}:
		if s, ok := v["reason"].(string); ok && strings.TrimSpace(s) != "" {
			output = s
		} else if s, ok := v["comment"].(string); ok && strings.TrimSpace(s) != "" {
			output = s
		}
	}
	lines := make([]string, 0, 4)
	for _, line := range strings.Split(output, "\n") {
		if aiDecisionStrictRe.MatchString(line) {
			continue
		}
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return strings.Join(lines, "\n")
}
