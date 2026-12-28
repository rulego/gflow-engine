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
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// resolveAssignees 解析审批人：先按 approver.type 解析原始成员，再应用自审策略。
func (n *UserTaskNode) resolveAssignees(ctx context.Context, tenantID, owner string, variables map[string]interface{}) ([]string, error) {
	raw, err := n.resolveRawAssignees(ctx, tenantID, owner, variables)
	if err != nil {
		return nil, err
	}
	return n.applySelfApproval(ctx, tenantID, owner, raw, variables), nil
}

// resolveAssigneesForCreate 返回原始解析成员与自审处理后的生效名单。
func (n *UserTaskNode) resolveAssigneesForCreate(ctx context.Context, tenantID, owner string, variables map[string]interface{}) ([]string, []string, error) {
	raw, err := n.resolveRawAssignees(ctx, tenantID, owner, variables)
	if err != nil {
		return nil, nil, err
	}
	return raw, n.applySelfApproval(ctx, tenantID, owner, raw, variables), nil
}

// resolveRawAssignees 按 approver.type 分发解析策略，不应用自审策略。
func (n *UserTaskNode) resolveRawAssignees(ctx context.Context, tenantID, owner string, variables map[string]interface{}) ([]string, error) {
	var assignees []string
	if r := LookupApproverResolver(enums.CandidateType(n.Config.Approver.Type)); r != nil {
		input := ApproverResolveInput{
			Ctx:      ctx,
			Identity: n.IdentityService,
			TenantID: tenantID,
			Owner:    owner,
			NodeID:   n.GetSelfId(),
			Cfg:      &n.Config.Approver,
			Vars:     variables,
		}
		// 发起人自选模板按 msg.xxx 引用流程变量，执行时以 {msg: variables} 提供信封
		if n.initiatorSelectedTemplate != nil {
			tpl := n.initiatorSelectedTemplate
			input.Expression = func(vars map[string]interface{}) (interface{}, error) {
				return tpl.Execute(map[string]interface{}{types.MsgKey: vars})
			}
		}
		var err error
		start := time.Now()
		assignees, err = r.Resolve(input)
		emitComponentSPICall(ctx, "approver_resolver", "resolve", tenantID, "", "", n.GetSelfId(), time.Since(start), err)
		if err != nil {
			return nil, err
		}
	}
	return assignees, nil
}

// applySelfApproval 应用自审策略：未配置或 none 时原样返回，其余交给 handleSelfApproval。
func (n *UserTaskNode) applySelfApproval(ctx context.Context, tenantID, owner string, assignees []string, variables map[string]interface{}) []string {
	if sa := enums.SelfApprovalType(n.Config.SelfApproval); sa != "" && sa != enums.SelfApprovalTypeNone {
		return n.handleSelfApproval(ctx, tenantID, owner, assignees, variables)
	}
	return assignees
}

// poolSelfApprovalActive 组池候选是否需改按自审处理后的成员落 person 候选：
// 发起人在原始成员中且策略为 skip/委托类；none 保持实体候选池；autoApprove
// 在 single/any 下由 createUserTasks 单独建发起人任务并自动通过，不走这里。
func (n *UserTaskNode) poolSelfApprovalActive(owner string, rawAssignees []string) bool {
	if owner == "" {
		return false
	}
	switch enums.SelfApprovalType(n.Config.SelfApproval) {
	case enums.SelfApprovalTypeSkip, enums.SelfApprovalTypeDelegateToManager, enums.SelfApprovalTypeDelegateToDeptManager:
	default:
		return false
	}
	for _, id := range rawAssignees {
		if id == owner {
			return true
		}
	}
	return false
}

// handleSelfApproval 自审处理：审批人列表里包含发起人时按配置调整。
// 未命中自审或配置为 allow 时原样返回。
func (n *UserTaskNode) handleSelfApproval(ctx context.Context, tenantID, owner string, assignees []string, variables map[string]interface{}) []string {
	if owner == "" {
		return assignees
	}
	hasSelfApproval := false
	for _, assignee := range assignees {
		if assignee == owner {
			hasSelfApproval = true
			break
		}
	}
	if !hasSelfApproval {
		return assignees
	}

	switch enums.SelfApprovalType(n.Config.SelfApproval) {
	case enums.SelfApprovalTypeSkip:
		filteredAssignees := make([]string, 0, len(assignees))
		for _, assignee := range assignees {
			if assignee != owner {
				filteredAssignees = append(filteredAssignees, assignee)
			}
		}
		return filteredAssignees
	case enums.SelfApprovalTypeAutoApprove:
		// 名单保持原样：发起人照常建任务，自动通过由创建侧 autoApproveOwnerTasks 执行。
		return assignees
	case enums.SelfApprovalTypeDelegateToManager:
		if managerID := n.getDelegateManager(ctx, tenantID, owner, variables); managerID != "" && managerID != owner {
			return replaceAssignee(assignees, owner, managerID)
		}
		// 委托目标解析不到或就是发起人本人（如部门负责人发起本部门的申请）时不能退回
		// 自审：移除发起人，只剩发起人时交由 emptyApproverPolicy 兜底。
		logrus.WithFields(logrus.Fields{"node": n.GetSelfId(), "owner": owner}).Warn("self-approval delegate manager missing or is the initiator; remove initiator and fall back to empty-approver policy")
		return excludeID(assignees, owner)
	case enums.SelfApprovalTypeDelegateToDeptManager:
		// 委托给部门负责人（不回退到直接上级）。目标解析不到或是发起人本人时同样移除
		// 发起人，由 emptyApproverPolicy 兜底，避免静默退回自审。
		if n.IdentityService != nil {
			if deptID, err := n.IdentityService.GetUserDepartmentID(ctx, tenantID, owner); err == nil && deptID != "" {
				if deptManagerID, err := n.IdentityService.GetDepartmentManagerUserID(ctx, tenantID, deptID); err == nil && deptManagerID != "" && deptManagerID != owner {
					return replaceAssignee(assignees, owner, deptManagerID)
				}
			}
		}
		logrus.WithFields(logrus.Fields{"node": n.GetSelfId(), "owner": owner}).Warn("self-approval department manager missing or is the initiator; remove initiator and fall back to empty-approver policy")
		return excludeID(assignees, owner)
	default:
		return assignees
	}
}

// replaceAssignee 把审批人列表中的 from 替换为 to（自审委托场景）。
// to 已在名单中时不再追加——原地替换会产生重复审批人，导致或签/会签
// 给同一人建多个任务（会签要审多次）。
func replaceAssignee(assignees []string, from, to string) []string {
	toExists := false
	for _, assignee := range assignees {
		if assignee == to {
			toExists = true
			break
		}
	}
	filteredAssignees := make([]string, 0, len(assignees))
	for _, assignee := range assignees {
		if assignee == from {
			if !toExists {
				filteredAssignees = append(filteredAssignees, to)
				toExists = true
			}
			continue
		}
		filteredAssignees = append(filteredAssignees, assignee)
	}
	return filteredAssignees
}

// getDelegateManager 解析自审委托对象：人员直属上级 → 部门负责人链 → 主部门负责人 →
// 变量 manager_<userID> 预设值。人员直属上级要求宿主实现 UserDirectManagerProvider，
// 未实现或未设置时逐级回退，兼容存量租户。
func (n *UserTaskNode) getDelegateManager(ctx context.Context, tenantID, userID string, variables map[string]interface{}) string {
	if n.IdentityService != nil {
		if provider, ok := n.IdentityService.(service.UserDirectManagerProvider); ok {
			if managerID, err := provider.GetUserDirectManagerID(ctx, tenantID, userID); err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{"userID": userID, "tenantID": tenantID}).Error("获取用户直属上级失败")
			} else if managerID != "" {
				return managerID
			}
		}

		if managerID, err := n.IdentityService.GetUserManagerID(ctx, tenantID, userID); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{"userID": userID, "tenantID": tenantID}).Error("获取用户直接主管失败")
		} else if managerID != "" {
			return managerID
		}

		if departmentID, err := n.IdentityService.GetUserDepartmentID(ctx, tenantID, userID); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{"userID": userID, "tenantID": tenantID}).Error("获取用户部门ID失败")
		} else if departmentID != "" {
			if departmentManagerID, err := n.IdentityService.GetDepartmentManagerUserID(ctx, tenantID, departmentID); err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{"departmentID": departmentID, "tenantID": tenantID}).Error("获取部门主管失败")
			} else if departmentManagerID != "" {
				return departmentManagerID
			}
		}
	}

	if managerID, ok := variables[fmt.Sprintf("manager_%s", userID)].(string); ok {
		return managerID
	}

	return ""
}

// autoApproveOwnerTasks 发起人自动通过：selfApproval=autoApprove 时把受理人为
// 发起人的任务立即按通过完成，归档与会签阈值判定复用用户审批管道。候选池认领型
// 任务（assignee 为空）不命中，认领后正常审批；完成失败时任务保持 active，退化为手动审批。
// 必须在任务创建锁外调用：完成动作经 AfterCommit→ExecuteNext 重入本节点重新拿锁。
func (n *UserTaskNode) autoApproveOwnerTasks(ctx types.RuleContext, msg types.RuleMsg, processInstanceID string) {
	if enums.SelfApprovalType(n.Config.SelfApproval) != enums.SelfApprovalTypeAutoApprove {
		return
	}
	if n.TaskService == nil {
		return
	}
	owner := metaValue(msg, constants.KeyOwner)
	if owner == "" {
		return
	}
	// 会签/票签的受理人挂在带 ParentID 的子任务上，不能复用 getExistingTasks
	//（其 ParentIDIsNull 过滤只返回无办理人的主任务）；含子任务时行数超
	// 默认分页 10 条会把发起人的任务截在第二页，自动通过静默失效，须取全量。
	query := &dto.TaskQuery{
		InstanceID: &processInstanceID,
		TaskDefKey: n.GetSelfId(),
	}
	tasks, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()), query)
	if err != nil {
		logrus.WithError(err).Warnf("auto approve: query tasks of node %s failed, skip", n.GetSelfId())
		return
	}
	for _, t := range tasks {
		if t.Status != string(enums.TaskStatusActive) || t.Assignee == nil || *t.Assignee != owner {
			continue
		}
		req := &service.ApprovalRequest{
			TaskID:         t.ID,
			ApprovalResult: enums.ApprovalResultApproved,
			Comment:        "发起人自动通过（selfApproval=autoApprove）",
			Variables:      map[string]interface{}{},
		}
		if err := n.TaskService.CompleteWithApproval(service.WithInternalCallingMode(ctx.GetContext()), service.SystemActor(), req); err != nil {
			logrus.WithError(err).WithField("taskId", t.ID).
				Warn("auto approve initiator task failed; task left active for manual approval")
		} else {
			logrus.WithFields(logrus.Fields{"taskId": t.ID, "node": n.GetSelfId(), "owner": owner}).
				Info("initiator task auto approved (selfApproval=autoApprove)")
			n.fireAutoApprovedEvent(ctx, t, processInstanceID, "发起人自审自动通过")
		}
	}
}

// fireAutoApprovedEvent 系统自动通过审计事件：ToUsers 为空，仅用于宿主监听器
// 写审计（不产生站内未读卡与 WS 推送）。
func (n *UserTaskNode) fireAutoApprovedEvent(ctx types.RuleContext, task *model.WfTask, instanceID, reason string) {
	if task == nil {
		return
	}
	defKey := task.TaskDefKey
	if defKey == "" {
		defKey = n.GetSelfId()
	}
	n.fireTaskEvent(ctx.GetContext(), service.TaskEvent{
		Type:       service.TaskEventAutoApproved,
		TaskID:     task.ID,
		TaskDefKey: defKey,
		InstanceID: instanceID,
		ProcessID:  task.ProcessID,
		TenantID:   task.TenantID,
		TaskName:   task.Name,
		Reason:     reason,
		Timestamp:  time.Now(),
	})
}

// deduplicationOn 流程级「同一审批人重复出现自动通过」开关的开启值
// （ruleChain.additionalInfo.deduplicationType）。
const deduplicationOn = 2

// deduplicationEnabled 流程级「同一审批人重复出现自动通过」是否开启，缺省关闭。
func deduplicationEnabled(ctx types.RuleContext) bool {
	def := getRuleChainDefinition(ctx)
	if def == nil {
		return false
	}
	v, ok := def.RuleChain.GetAdditionalInfo("deduplicationType")
	if !ok {
		return false
	}
	switch n := v.(type) {
	case float64:
		return n == deduplicationOn
	case int:
		return n == deduplicationOn
	case int64:
		return n == deduplicationOn
	case json.Number:
		return n.String() == strconv.Itoa(deduplicationOn)
	case string:
		return n == strconv.Itoa(deduplicationOn)
	}
	return false
}

// autoApproveRepeatedApprovers 审批人去重：办理人在本实例的其它节点已审批通过，其在本
// 节点的在办任务立即按通过完成。归档与会签阈值判定复用用户审批管道；重走时被作废的
// 票不是已通过态，不计入。候选池认领型任务（assignee 为空）不命中。
// 必须在任务创建锁外调用：完成动作在事务提交后重入本节点，会重新拿创建锁。
// 完成失败时任务保持 active，退化为人工审批。
func (n *UserTaskNode) autoApproveRepeatedApprovers(ctx types.RuleContext, msg types.RuleMsg, processInstanceID string) {
	if !deduplicationEnabled(ctx) || n.TaskService == nil {
		return
	}
	tasks, err := fetchTasksPageAll(ctx.GetContext(), n.TaskService, service.ActorFromCtx(ctx.GetContext()),
		&dto.TaskQuery{InstanceID: &processInstanceID})
	if err != nil {
		logrus.WithError(err).Warnf("approver dedup: query tasks of instance %s failed, skip", processInstanceID)
		return
	}
	approved := map[string]bool{}
	for _, t := range tasks {
		if t.TaskType == constants.TaskTypeUserTask && t.TaskDefKey != n.GetSelfId() &&
			t.Status == string(enums.TaskStatusCompleted) && t.Assignee != nil &&
			t.EndReason != nil && *t.EndReason == string(enums.ApprovalResultApproved) {
			approved[*t.Assignee] = true
		}
	}
	if len(approved) == 0 {
		return
	}
	for _, t := range tasks {
		if t.TaskDefKey != n.GetSelfId() || t.Status != string(enums.TaskStatusActive) ||
			t.Assignee == nil || !approved[*t.Assignee] {
			continue
		}
		req := &service.ApprovalRequest{
			TaskID:         t.ID,
			ApprovalResult: enums.ApprovalResultApproved,
			Comment:        "与前序审批人重复，自动通过",
			Variables:      map[string]interface{}{},
		}
		if err := n.TaskService.CompleteWithApproval(service.WithInternalCallingMode(ctx.GetContext()), service.SystemActor(), req); err != nil {
			logrus.WithError(err).WithField("taskId", t.ID).
				Warn("approver dedup auto approve failed; task left active for manual approval")
		} else {
			logrus.WithFields(logrus.Fields{"taskId": t.ID, "node": n.GetSelfId(), "assignee": *t.Assignee}).
				Info("repeated approver task auto approved")
			n.fireAutoApprovedEvent(ctx, t, processInstanceID, "重复审批人自动通过")
		}
	}
}
