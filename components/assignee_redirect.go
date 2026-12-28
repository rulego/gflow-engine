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
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego/api/types"
)

// ErrAssigneeRedirectResolverAlreadyRegistered 改投解析策略重复注册。
// 判定请用 errors.Is，不要匹配错误文本。
var ErrAssigneeRedirectResolverAlreadyRegistered = errors.New("assignee redirect resolver already registered")

// AssigneeRedirectInput 指派期改投的询问入参。
// Owner 为流程发起人；Vars 为解析审批人时的同一份流程业务变量。
type AssigneeRedirectInput struct {
	Ctx      context.Context
	TenantID string
	Owner    string
	NodeID   string
	// Assignee 本次询问的办理人（自审处理后的生效名单成员）。
	Assignee string
	Vars     map[string]interface{}
}

// AssigneeRedirectResolver 指派期改投策略：建任务时对每个办理人询问一次，
// 由宿主决定是否改投他人（离岗代理、账号停用等场景）。
// 返回空串或与入参 Assignee 相同表示不改投；返回错误按不改投处理，不阻断建任务。
type AssigneeRedirectResolver interface {
	ResolveRedirect(input AssigneeRedirectInput) (string, error)
}

// AssigneeRedirectResolverFunc 函数适配器，形态同 service.ActionInterceptorFunc。
type AssigneeRedirectResolverFunc func(input AssigneeRedirectInput) (string, error)

func (f AssigneeRedirectResolverFunc) ResolveRedirect(input AssigneeRedirectInput) (string, error) {
	return f(input)
}

var (
	assigneeRedirectMu       sync.RWMutex
	assigneeRedirectResolver AssigneeRedirectResolver
)

// RegisterAssigneeRedirectResolver 注册指派期改投策略。已注册时不覆盖，返回
// ErrAssigneeRedirectResolverAlreadyRegistered。
//
// Deprecated: 进程级注册表，仅在「一进程一引擎」约束下可用；
// 同进程多引擎不隔离，后续版本计划迁移为 Builder 实例级注册。
func RegisterAssigneeRedirectResolver(r AssigneeRedirectResolver) error {
	if r == nil {
		return fmt.Errorf("assignee redirect resolver cannot be nil")
	}
	assigneeRedirectMu.Lock()
	defer assigneeRedirectMu.Unlock()
	if assigneeRedirectResolver != nil {
		return ErrAssigneeRedirectResolverAlreadyRegistered
	}
	assigneeRedirectResolver = r
	return nil
}

// LookupAssigneeRedirectResolver 取当前改投策略；未注册返回 nil，视为无改投。
func LookupAssigneeRedirectResolver() AssigneeRedirectResolver {
	assigneeRedirectMu.RLock()
	defer assigneeRedirectMu.RUnlock()
	return assigneeRedirectResolver
}

// redirectChainMaxHops 链式改投跳数上限，防止宿主配置出超长链拖慢建任务。
const redirectChainMaxHops = 8

// resolveRedirectChain 跟随改投链，返回最终办理人。
// 空串或改回当前值即停；解析器报错或 panic、目标回到已问过的人（成环）、
// 跳数耗尽，这三种情况都停在当前办理人。
// 链在内存内折叠，落库只做一次换手，中间环不产生任务轨迹。
func resolveRedirectChain(r AssigneeRedirectResolver, input AssigneeRedirectInput) string {
	current := input.Assignee
	visited := map[string]bool{current: true}
	for hop := 0; hop < redirectChainMaxHops; hop++ {
		input.Assignee = current
		start := time.Now()
		to, err := invokeRedirectResolver(r, input)
		cctx := input.Ctx
		emitComponentSPICall(cctx, "assignee_redirect_resolver", "resolve_redirect", input.TenantID, "", "", input.NodeID, time.Since(start), err)
		if err != nil {
			logrus.WithError(err).WithField("assignee", current).
				Warn("assignee redirect resolver failed; keep current assignee")
			return current
		}
		if to == "" || to == current {
			return current
		}
		if visited[to] {
			logrus.WithField("assignee", current).WithField("target", to).
				Warn("assignee redirect chain is cyclic; stop at last reachable assignee")
			return current
		}
		visited[to] = true
		current = to
	}
	logrus.WithField("assignee", input.Assignee).WithField("hops", redirectChainMaxHops).
		Warn("assignee redirect chain exceeded hop limit; stop at last reachable assignee")
	return current
}

// invokeRedirectResolver 调用一次解析器并清洗返回值：panic 转为 error，
// 返回值去首尾空白（空白目标按不改投处理）。
func invokeRedirectResolver(r AssigneeRedirectResolver, input AssigneeRedirectInput) (to string, err error) {
	defer func() {
		if p := recover(); p != nil {
			to = ""
			err = fmt.Errorf("assignee redirect resolver panicked: %v", p)
		}
	}()
	to, err = r.ResolveRedirect(input)
	return strings.TrimSpace(to), err
}

// redirectPlan 一次建任务的改投名单：键为自审处理后的原办理人，值为链式
// 解析后的最终办理人。nil 表示本次没有改投。
type redirectPlan map[string]string

// resolveRedirectPlan 对待建办理人逐个询问改投策略，构建本次建任务的改投名单。
// 未注册策略或无人命中返回 nil。
func (n *UserTaskNode) resolveRedirectPlan(ctx context.Context, tenantID, owner string, variables map[string]interface{}, assignees []string) redirectPlan {
	r := LookupAssigneeRedirectResolver()
	if r == nil {
		return nil
	}
	var plan redirectPlan
	seen := make(map[string]bool, len(assignees))
	for _, from := range assignees {
		if from == "" || seen[from] {
			continue
		}
		seen[from] = true
		to := resolveRedirectChain(r, AssigneeRedirectInput{
			Ctx:      ctx,
			TenantID: tenantID,
			Owner:    owner,
			NodeID:   n.GetSelfId(),
			Assignee: from,
			Vars:     variables,
		})
		if to == "" || to == from {
			continue
		}
		// 自审策略排除的发起人不能经改投回流，否则绕过了 skip/delegate 过滤
		if to == owner && selfApprovalExcludesOwner(enums.SelfApprovalType(n.Config.SelfApproval)) {
			logrus.WithFields(logrus.Fields{"node": n.GetSelfId(), "assignee": from, "target": to}).
				Warn("assignee redirect target is the excluded initiator; keep current assignee")
			continue
		}
		if plan == nil {
			plan = redirectPlan{}
		}
		plan[from] = to
	}
	return plan
}

// selfApprovalExcludesOwner 自审策略是否把发起人排除出有效审批人。
func selfApprovalExcludesOwner(sa enums.SelfApprovalType) bool {
	switch sa {
	case enums.SelfApprovalTypeSkip, enums.SelfApprovalTypeDelegateToManager, enums.SelfApprovalTypeDelegateToDeptManager:
		return true
	}
	return false
}

// redirectCreatedTask 建任务后换手到改投目标。走系统身份的 Reassign：
// 产生 reassign_* 任务变量、改派轨迹行（prev_assignee 记原办理人）、系统评论
// 与 Forwarded 事件；系统调用豁免动作拦截器与设计器改派开关。
// 失败只告警，任务留在原办理人名下。
func (n *UserTaskNode) redirectCreatedTask(ctx types.RuleContext, tenantID string, task *model.WfTask, from, to string) {
	if task == nil || to == "" {
		return
	}
	rctx := service.WithInternalCallingMode(ctx.GetContext())
	if _, err := n.TaskService.Reassign(rctx, systemActorForTenant(tenantID), task.ID, to, "指派期改投"); err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"taskId": task.ID, "node": n.GetSelfId(), "from": from, "to": to,
		}).Warn("assignee redirect failed; task stays with original assignee")
	}
}

// applyRedirects 按改投名单为刚建出的任务换手。
func (n *UserTaskNode) applyRedirects(ctx types.RuleContext, tenantID string, task *model.WfTask, plan redirectPlan) {
	if plan == nil || task == nil || task.Assignee == nil {
		return
	}
	if to, ok := plan[*task.Assignee]; ok {
		n.redirectCreatedTask(ctx, tenantID, task, *task.Assignee, to)
	}
}
