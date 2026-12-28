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
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/gflow-engine/utils/eltemplate"
)

// 内置审批人类型策略。身份服务查询报错向上抛：身份服务故障不是"审批人为空"，
// 吞掉会静默走兜底策略，auto_approve 下等于无审批放行。组织顶端的发起人
// 没有上级是数据常态，按空成员落节点策略。}
func init() {
	builtins := map[enums.CandidateType]ApproverResolver{
		enums.CandidateTypeUser:                    userResolver{},
		enums.CandidateTypeRole:                    roleResolver{},
		enums.CandidateTypeDeptManager:             deptManagerResolver{},
		enums.CandidateTypeDirectManager:           directManagerResolver{},
		enums.CandidateTypeInitiatorSelect:         initiatorSelectResolver{},
		enums.CandidateTypeInitiatorSelf:           initiatorSelfResolver{},
		enums.CandidateTypeMultiLevelManager:       multiLevelManagerResolver{},
		enums.CandidateTypeMultiLevelDirectManager: multiLevelDirectManagerResolver{},
		enums.CandidateTypeDept:                    deptResolver{},
	}
	for t, r := range builtins {
		// 同类型仅 init 期注册一次，失败属编程错误，静默忽略与方言注册口径一致
		_ = RegisterApproverResolver(t, r)
	}
}

// dedupeIDs 去重保序。
func dedupeIDs(ids []string) []string {
	var out []string
	set := map[string]bool{}
	for _, id := range ids {
		out = addUnique(out, set, id)
	}
	return out
}

// nonEmptyIDs 剔除空串。
func nonEmptyIDs(ids []string) []string {
	filtered := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != "" {
			filtered = append(filtered, id)
		}
	}
	return filtered
}

// cfgPoolGroups 按 cfg 内 role/department 两组实体产候选池。组类型（role/dept）
// 的类型字段不互斥——手写 DSL 可能同时携带两组 ID，落池顺序与 wf_task_assignee
// 写入顺序一致：先 role 后 department。
func cfgPoolGroups(cfg *ApproverConfig) []PoolCandidateGroup {
	var groups []PoolCandidateGroup
	if ids := nonEmptyIDs(cfg.RoleIds); len(ids) > 0 {
		groups = append(groups, PoolCandidateGroup{EntityType: string(enums.EntityTypeRole), IDs: ids})
	}
	if ids := nonEmptyIDs(cfg.DeptIds); len(ids) > 0 {
		groups = append(groups, PoolCandidateGroup{EntityType: string(enums.EntityTypeDepartment), IDs: ids})
	}
	return groups
}

type userResolver struct{}

func (userResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	return dedupeIDs(in.Cfg.UserIds), nil
}

func (userResolver) Validate(cfg *ApproverConfig) []string {
	if len(cfg.UserIds) == 0 {
		return []string{"approver.userIds is empty"}
	}
	return nil
}

func (userResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup { return nil }

type roleResolver struct{}

func (roleResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for role-based candidate resolution")
	}
	var assignees []string
	set := map[string]bool{}
	for _, rid := range in.Cfg.RoleIds {
		if rid == "" {
			continue
		}
		members, err := in.Identity.GetUserIDsByRoleID(in.Ctx, in.TenantID, rid)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve role members of %s: %w", rid, err)
		}
		for _, m := range members {
			assignees = addUnique(assignees, set, m)
		}
	}
	return assignees, nil
}

func (roleResolver) Validate(cfg *ApproverConfig) []string {
	if len(cfg.RoleIds) == 0 {
		return []string{"approver.roleIds is empty"}
	}
	return nil
}

func (roleResolver) PoolCandidates(cfg *ApproverConfig) []PoolCandidateGroup {
	return cfgPoolGroups(cfg)
}

// deptManagerResolver 部门负责人（type=manager）。scope 缺省 primary：从发起人主部门
// 沿部门树向上取第一个非本人且启用的部门负责人，levels=N 取第 N 级；scope=firstLevel
// 取主部门所在一级部门（顶层部门）负责人；scope=specified 取 DeptIds 各部门负责人。
type deptManagerResolver struct{}

func (deptManagerResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Owner == "" {
		return nil, fmt.Errorf("manager candidate requires process owner in metadata")
	}
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for manager candidate resolution")
	}
	switch strings.TrimSpace(in.Cfg.Scope) {
	case "firstLevel":
		provider, ok := in.Identity.(service.FirstLevelDepartmentManagerProvider)
		if !ok {
			return nil, fmt.Errorf("identity service not configured for first-level department manager resolution")
		}
		mgr, err := provider.GetFirstLevelDepartmentManagerUserID(in.Ctx, in.TenantID, in.Owner)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve first-level department manager of %s: %w", in.Owner, err)
		}
		if mgr == "" {
			logrus.WithFields(logrus.Fields{"node": in.NodeID, "owner": in.Owner, "scope": "firstLevel"}).
				Info("no first-level department manager found; empty approvers fall back to node policy")
			return nil, nil
		}
		return []string{mgr}, nil
	case "specified":
		var assignees []string
		set := map[string]bool{}
		for _, deptID := range in.Cfg.DeptIds {
			if deptID == "" {
				continue
			}
			mgr, err := in.Identity.GetDepartmentManagerUserID(in.Ctx, in.TenantID, deptID)
			if err != nil {
				return nil, fmt.Errorf("failed to resolve department manager of %s: %w", deptID, err)
			}
			if mgr != "" {
				assignees = addUnique(assignees, set, mgr)
			}
		}
		return assignees, nil
	case "", "primary":
		// levels>1 表示取第 N 级部门负责人，逐级向上只保留终点
		levels := in.Cfg.Levels
		if levels <= 0 {
			levels = 1
		}
		// 宿主实现扩展接口时沿发起人主部门所在部门树解析，避免逐级 GetUserManagerID
		// 从各负责人主部门重新起算导致串链；未实现时退回逐级兼容路径。
		if managers, ok, err := departmentManagerHierarchy(in, levels); ok {
			if err != nil {
				return nil, err
			}
			if len(managers) < levels {
				logrus.WithFields(logrus.Fields{"node": in.NodeID, "owner": in.Owner, "level": len(managers) + 1}).
					Info("no manager found; empty approvers fall back to node policy")
				return nil, nil
			}
			if managerID := managers[levels-1]; managerID != "" {
				return []string{managerID}, nil
			}
			return nil, nil
		}
		current := in.Owner
		managerID := ""
		visited := map[string]bool{in.Owner: true}
		for i := 0; i < levels; i++ {
			mgr, err := in.Identity.GetUserManagerID(in.Ctx, in.TenantID, current)
			if err != nil {
				return nil, fmt.Errorf("failed to resolve manager of %s: %w", current, err)
			}
			if mgr == "" {
				// 组织顶端的发起人没有上级是数据常态而非故障
				logrus.WithFields(logrus.Fields{"node": in.NodeID, "owner": in.Owner, "level": i + 1}).
					Info("no manager found; empty approvers fall back to node policy")
				return nil, nil
			}
			if visited[mgr] {
				logrus.WithFields(logrus.Fields{
					"node": in.NodeID, "user": current, "cycleTo": mgr,
				}).Warn("manager chain has a cycle; treating as top of organization")
				return nil, nil
			}
			visited[mgr] = true
			managerID = mgr
			current = mgr
		}
		return []string{managerID}, nil
	default:
		return nil, fmt.Errorf("unsupported manager scope %q", in.Cfg.Scope)
	}
}

func (deptManagerResolver) Validate(cfg *ApproverConfig) []string {
	switch strings.TrimSpace(cfg.Scope) {
	case "", "primary", "firstLevel":
		return nil
	case "specified":
		if len(nonEmptyIDs(cfg.DeptIds)) == 0 {
			return []string{"approver.deptIds is empty for manager scope=specified"}
		}
		return nil
	default:
		return []string{fmt.Sprintf("approver.scope %q is not supported for manager", cfg.Scope)}
	}
}

func (deptManagerResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup { return nil }

// userDirectManagerID 取人员的直属上级：宿主实现 UserDirectManagerProvider 时走人员
// 资料（users.manager_id）；未实现时退回 GetUserManagerID（部门负责人链，兼容旧宿主）。
func userDirectManagerID(identity service.IdentityService, in ApproverResolveInput, userID string) (string, error) {
	if provider, ok := identity.(service.UserDirectManagerProvider); ok {
		return provider.GetUserDirectManagerID(in.Ctx, in.TenantID, userID)
	}
	return identity.GetUserManagerID(in.Ctx, in.TenantID, userID)
}

// directManagerResolver 直属上级（type=directManager）：沿人员直属上级链取第 N 级（只保留终点）。
type directManagerResolver struct{}

func (directManagerResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Owner == "" {
		return nil, fmt.Errorf("directManager candidate requires process owner in metadata")
	}
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for directManager candidate resolution")
	}
	levels := in.Cfg.Levels
	if levels <= 0 {
		levels = 1
	}
	current := in.Owner
	managerID := ""
	visited := map[string]bool{in.Owner: true}
	for i := 0; i < levels; i++ {
		mgr, err := userDirectManagerID(in.Identity, in, current)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve direct manager of %s: %w", current, err)
		}
		if mgr == "" {
			logrus.WithFields(logrus.Fields{"node": in.NodeID, "owner": in.Owner, "level": i + 1}).
				Info("no direct manager found; empty approvers fall back to node policy")
			return nil, nil
		}
		if visited[mgr] {
			logrus.WithFields(logrus.Fields{
				"node": in.NodeID, "user": current, "cycleTo": mgr,
			}).Warn("direct manager chain has a cycle; treating as top of organization")
			return nil, nil
		}
		visited[mgr] = true
		managerID = mgr
		current = mgr
	}
	return []string{managerID}, nil
}

func (directManagerResolver) Validate(*ApproverConfig) []string { return nil }

func (directManagerResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup { return nil }

type initiatorSelectResolver struct{}

func (initiatorSelectResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Expression == nil {
		logrus.Warn("initiatorSelectedTemplate is nil")
		return nil, nil
	}
	v, err := in.Expression(in.Vars)
	if err != nil {
		// 模板求值报错（变量缺失/类型不符）向上抛，不落空静默走兜底
		return nil, fmt.Errorf("failed to execute initiator selected template: %w", err)
	}
	return dedupeIDs(toStringSlice(v)), nil
}

func (initiatorSelectResolver) Validate(cfg *ApproverConfig) []string {
	if strings.TrimSpace(cfg.Expression) == "" {
		return []string{"approver.expression is empty"}
	}
	if _, err := eltemplate.NewTemplate(strings.TrimSpace(cfg.Expression)); err != nil {
		return []string{fmt.Sprintf("approver.expression compile: %v", err)}
	}
	return nil
}

func (initiatorSelectResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup { return nil }

type initiatorSelfResolver struct{}

func (initiatorSelfResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Owner == "" {
		return nil, nil
	}
	return []string{in.Owner}, nil
}

func (initiatorSelfResolver) Validate(*ApproverConfig) []string { return nil }

func (initiatorSelfResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup { return nil }

// walkManagerChain 沿上级链收集成员：levels>0 取第 1..N 级；levels<0 直到最上层。
// visited 防组织关系成环（A 的上级是 B、B 的上级是 A）导致死循环。
// next 返回空串表示到顶；返回 error 表示身份服务故障（必须与到顶区分，向上抛）。
func walkManagerChain(in ApproverResolveInput, next func(userID string) (string, error)) ([]string, error) {
	levels := in.Cfg.Levels
	current := in.Owner
	visited := map[string]bool{in.Owner: true}
	var assignees []string
	set := map[string]bool{}
	for i := 0; levels < 0 || i < levels; i++ {
		mgr, err := next(current)
		if err != nil {
			return nil, err
		}
		if mgr == "" {
			break
		}
		if visited[mgr] {
			logrus.WithFields(logrus.Fields{
				"node": in.NodeID, "user": current, "cycleTo": mgr,
			}).Warn("manager chain has a cycle; treating as top of organization")
			break
		}
		visited[mgr] = true
		assignees = addUnique(assignees, set, mgr)
		current = mgr
	}
	return assignees, nil
}

// departmentManagerHierarchy 经宿主可选扩展接口沿发起人主部门所在部门树解析
// 各级部门负责人；levels<0 传 0 表示到顶。ok=false 表示宿主未实现该接口。
func departmentManagerHierarchy(in ApproverResolveInput, levels int) ([]string, bool, error) {
	provider, ok := in.Identity.(service.DepartmentManagerHierarchyProvider)
	if !ok {
		return nil, false, nil
	}
	queryLevels := levels
	if queryLevels < 0 {
		queryLevels = 0
	}
	managers, err := provider.GetDepartmentManagerHierarchy(in.Ctx, in.TenantID, in.Owner, queryLevels)
	if err != nil {
		return nil, true, fmt.Errorf("failed to resolve manager hierarchy of %s: %w", in.Owner, err)
	}
	return managers, true, nil
}

// multiLevelManagerResolver 连续多级部门负责人（type=multiLevelManager）。
type multiLevelManagerResolver struct{}

func (multiLevelManagerResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Owner == "" {
		return nil, fmt.Errorf("multi_level_manager candidate requires process owner in metadata")
	}
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for multi_level_manager candidate resolution")
	}
	// levels>0：审批到第 N 级；levels<0：到最上层；levels=0 不取层级
	// （Normalize 会归一为 1，保持与 walkManagerChain 一致）。
	if in.Cfg.Levels == 0 {
		return nil, nil
	}
	if managers, ok, err := departmentManagerHierarchy(in, in.Cfg.Levels); ok {
		if err != nil {
			return nil, err
		}
		assignees := make([]string, 0, len(managers))
		set := map[string]bool{}
		for _, mgr := range managers {
			assignees = addUnique(assignees, set, mgr)
		}
		return assignees, nil
	}
	return walkManagerChain(in, func(userID string) (string, error) {
		mgr, err := in.Identity.GetUserManagerID(in.Ctx, in.TenantID, userID)
		// err 与「到顶」必须分开：identity 故障按解析失败报错（任务创建失败可救援），
		// 吞错会把升级链静默截断在中途或落进审批人为空兜底（默认转管理员/可配自动通过）
		if err != nil {
			return "", fmt.Errorf("failed to resolve manager of %s: %w", userID, err)
		}
		return mgr, nil
	})
}

func (multiLevelManagerResolver) Validate(*ApproverConfig) []string { return nil }

func (multiLevelManagerResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup {
	return nil
}

// multiLevelDirectManagerResolver 连续多级直属上级（type=multiLevelDirectManager），
// 沿人员直属上级链逐级向上，levels 语义与 multiLevelManager 一致。
type multiLevelDirectManagerResolver struct{}

func (multiLevelDirectManagerResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Owner == "" {
		return nil, fmt.Errorf("multiLevelDirectManager candidate requires process owner in metadata")
	}
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for multiLevelDirectManager candidate resolution")
	}
	return walkManagerChain(in, func(userID string) (string, error) {
		mgr, err := userDirectManagerID(in.Identity, in, userID)
		if err != nil {
			return "", fmt.Errorf("failed to resolve direct manager of %s: %w", userID, err)
		}
		return mgr, nil
	})
}

func (multiLevelDirectManagerResolver) Validate(*ApproverConfig) []string { return nil }

func (multiLevelDirectManagerResolver) PoolCandidates(*ApproverConfig) []PoolCandidateGroup {
	return nil
}

type deptResolver struct{}

func (deptResolver) Resolve(in ApproverResolveInput) ([]string, error) {
	if in.Identity == nil {
		return nil, fmt.Errorf("identity service not configured for dept-based candidate resolution")
	}
	var assignees []string
	set := map[string]bool{}
	for _, did := range in.Cfg.DeptIds {
		if did == "" {
			continue
		}
		members, err := in.Identity.GetUserIDsByDepartmentID(in.Ctx, in.TenantID, did)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve dept members of %s: %w", did, err)
		}
		for _, m := range members {
			assignees = addUnique(assignees, set, m)
		}
	}
	return assignees, nil
}

func (deptResolver) Validate(cfg *ApproverConfig) []string {
	if len(cfg.DeptIds) == 0 {
		return []string{"approver.deptIds is empty"}
	}
	return nil
}

func (deptResolver) PoolCandidates(cfg *ApproverConfig) []PoolCandidateGroup {
	return cfgPoolGroups(cfg)
}
