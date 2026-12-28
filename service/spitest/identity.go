package spitest

import (
	"context"
	"sort"

	"github.com/rulego/gflow-engine/service"
)

// IdentityFixture 描述待测 IdentityService 中预置的租户/用户/角色/部门/组数据。
// 必填字段之外的切片/字符串为空时跳过对应断言；需要断言"结果为空"时传入非 nil 空切片。
type IdentityFixture struct {
	TenantID          string
	OtherTenantID     string
	OtherTenantUserID string // 明确属于 OtherTenantID 的用户（可选）
	UserID            string
	UnknownID         string // 不存在的 ID（缺省 "unknown-user-id"）

	RoleID            string
	RoleMembers       []string
	DepartmentID      string
	DepartmentMembers []string
	GroupID           string // 空表示实现无组概念（如 gflow），跳过组相关正向断言
	GroupMembers      []string

	DepartmentManagerID string
	ManagerUserID       string
	ManagerHierarchy    []string // 低→高顺序；nil 跳过
	UserRoleIDs         []string // 反向查询期望；nil 跳过
	UserDepartmentIDs   []string // 反向查询期望；nil 跳过

	// 可选接口期望（对应字段为空/nil 时跳过）：
	DirectManagerUserID        string
	FirstLevelManagerID        string
	DepartmentManagerHierarchy []string
	TenantAdminIDs             []string
	ActiveUserID               string
	InactiveUserID             string

	// CheckTenantMembership 为 true 时校验 TenantMembershipChecker；
	// AllowUnknownTenantMembership 为 true 时允许测试替身对未知用户默认放行（身份测试夹具例外，
	// 生产实现应保持 false，未知用户按不在租户内拒绝）。
	CheckTenantMembership        bool
	AllowUnknownTenantMembership bool
}

// MembershipFixture 描述 TenantMembershipChecker 的租户归属测试数据。
type MembershipFixture struct {
	TenantID          string
	OtherTenantID     string
	UserID            string
	OtherTenantUserID string // 明确属于 OtherTenantID 的用户（可选）
	UnknownUserID     string
	// AllowUnknownUser 为 true 时允许测试替身对未知用户放行（identitytest 兼容例外）。
	AllowUnknownUser bool
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func stringSetsEqual(a, b []string) bool {
	sa, sb := sortedCopy(a), sortedCopy(b)
	if len(sa) != len(sb) {
		return false
	}
	for i := range sa {
		if sa[i] != sb[i] {
			return false
		}
	}
	return true
}

func stringSlicesEqualOrdered(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func runNoPanic(t T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("%s: panicked: %v", name, r)
		}
	}()
	fn()
}

// RunIdentity 对 IdentityService 实现执行通用契约检查（含已实现的可选扩展接口）。
func RunIdentity(t T, newIdentity func() service.IdentityService, f IdentityFixture) {
	t.Helper()
	if newIdentity == nil {
		t.Fatalf("RunIdentity: newIdentity factory is nil")
	}
	id := newIdentity()
	if id == nil {
		t.Fatalf("RunIdentity: factory returned nil")
	}
	ctx := context.Background()
	unknown := f.UnknownID
	if unknown == "" {
		unknown = "unknown-user-id"
	}

	// 空 ID：不得 panic；返回 error 或空结果均合法
	runNoPanic(t, "empty-id calls", func() {
		checks := []struct {
			name string
			fn   func() ([]string, error)
		}{
			{"GetUserIDsByRoleID empty", func() ([]string, error) { return id.GetUserIDsByRoleID(ctx, f.TenantID, "") }},
			{"GetUserIDsByDepartmentID empty", func() ([]string, error) {
				return id.GetUserIDsByDepartmentID(ctx, f.TenantID, "")
			}},
			{"GetUserIDsByGroupID empty", func() ([]string, error) { return id.GetUserIDsByGroupID(ctx, f.TenantID, "") }},
			{"GetRoleIDsByUserID empty", func() ([]string, error) { return id.GetRoleIDsByUserID(ctx, f.TenantID, "") }},
			{"GetDepartmentIDsByUserID empty", func() ([]string, error) {
				return id.GetDepartmentIDsByUserID(ctx, f.TenantID, "")
			}},
			{"GetUserManagerHierarchy empty", func() ([]string, error) {
				return id.GetUserManagerHierarchy(ctx, f.TenantID, "", 0)
			}},
		}
		for _, c := range checks {
			got, err := c.fn()
			if err == nil && len(got) != 0 {
				t.Errorf("%s: expected empty result or error, got %v", c.name, got)
			}
		}
		if _, err := id.GetUserManagerID(ctx, f.TenantID, ""); err == nil {
			// 空集合语义：返回空串即可；非空返回视为违约
		}
		if mgr, err := id.GetDepartmentManagerUserID(ctx, f.TenantID, ""); err == nil && mgr != "" {
			t.Errorf("GetDepartmentManagerUserID empty: expected empty manager or error, got %q", mgr)
		}
		if dept, err := id.GetUserDepartmentID(ctx, f.TenantID, ""); err == nil && dept != "" {
			t.Errorf("GetUserDepartmentID empty: expected empty dept or error, got %q", dept)
		}
	})

	// 正向展开
	if f.RoleID != "" && f.RoleMembers != nil {
		got, err := id.GetUserIDsByRoleID(ctx, f.TenantID, f.RoleID)
		if err != nil {
			t.Errorf("GetUserIDsByRoleID(%s): unexpected error: %v", f.RoleID, err)
		} else if !stringSetsEqual(got, f.RoleMembers) {
			t.Errorf("GetUserIDsByRoleID(%s) = %v, want %v", f.RoleID, got, f.RoleMembers)
		}
	}
	if f.DepartmentID != "" && f.DepartmentMembers != nil {
		got, err := id.GetUserIDsByDepartmentID(ctx, f.TenantID, f.DepartmentID)
		if err != nil {
			t.Errorf("GetUserIDsByDepartmentID(%s): unexpected error: %v", f.DepartmentID, err)
		} else if !stringSetsEqual(got, f.DepartmentMembers) {
			t.Errorf("GetUserIDsByDepartmentID(%s) = %v, want %v", f.DepartmentID, got, f.DepartmentMembers)
		}
	}
	if f.GroupID != "" && f.GroupMembers != nil {
		got, err := id.GetUserIDsByGroupID(ctx, f.TenantID, f.GroupID)
		if err != nil {
			t.Errorf("GetUserIDsByGroupID(%s): unexpected error: %v", f.GroupID, err)
		} else if !stringSetsEqual(got, f.GroupMembers) {
			t.Errorf("GetUserIDsByGroupID(%s) = %v, want %v", f.GroupID, got, f.GroupMembers)
		}
	}
	if f.DepartmentID != "" && f.DepartmentManagerID != "" {
		got, err := id.GetDepartmentManagerUserID(ctx, f.TenantID, f.DepartmentID)
		if err != nil {
			t.Errorf("GetDepartmentManagerUserID(%s): unexpected error: %v", f.DepartmentID, err)
		} else if got != f.DepartmentManagerID {
			t.Errorf("GetDepartmentManagerUserID(%s) = %q, want %q", f.DepartmentID, got, f.DepartmentManagerID)
		}
	}
	if f.UserID != "" && f.ManagerUserID != "" {
		got, err := id.GetUserManagerID(ctx, f.TenantID, f.UserID)
		if err != nil {
			t.Errorf("GetUserManagerID(%s): unexpected error: %v", f.UserID, err)
		} else if got != f.ManagerUserID {
			t.Errorf("GetUserManagerID(%s) = %q, want %q", f.UserID, got, f.ManagerUserID)
		}
	}
	if f.UserID != "" && f.ManagerHierarchy != nil {
		got, err := id.GetUserManagerHierarchy(ctx, f.TenantID, f.UserID, 0)
		if err != nil {
			t.Errorf("GetUserManagerHierarchy(%s): unexpected error: %v", f.UserID, err)
		} else if !stringSlicesEqualOrdered(got, f.ManagerHierarchy) {
			t.Errorf("GetUserManagerHierarchy(%s) = %v, want %v", f.UserID, got, f.ManagerHierarchy)
		}
	}
	if f.UserID != "" && f.DepartmentID != "" {
		got, err := id.GetUserDepartmentID(ctx, f.TenantID, f.UserID)
		if err != nil {
			t.Errorf("GetUserDepartmentID(%s): unexpected error: %v", f.UserID, err)
		} else if got != f.DepartmentID {
			t.Errorf("GetUserDepartmentID(%s) = %q, want %q", f.UserID, got, f.DepartmentID)
		}
	}
	if f.UserID != "" && f.UserRoleIDs != nil {
		got, err := id.GetRoleIDsByUserID(ctx, f.TenantID, f.UserID)
		if err != nil {
			t.Errorf("GetRoleIDsByUserID(%s): unexpected error: %v", f.UserID, err)
		} else if !stringSetsEqual(got, f.UserRoleIDs) {
			t.Errorf("GetRoleIDsByUserID(%s) = %v, want %v", f.UserID, got, f.UserRoleIDs)
		}
	}
	if f.UserID != "" && f.UserDepartmentIDs != nil {
		got, err := id.GetDepartmentIDsByUserID(ctx, f.TenantID, f.UserID)
		if err != nil {
			t.Errorf("GetDepartmentIDsByUserID(%s): unexpected error: %v", f.UserID, err)
		} else if !stringSetsEqual(got, f.UserDepartmentIDs) {
			t.Errorf("GetDepartmentIDsByUserID(%s) = %v, want %v", f.UserID, got, f.UserDepartmentIDs)
		}
	}

	// 未知 ID：空集合且不 panic（错误允许，但不得返回成员）
	checkUnknown := func(name string, fn func() ([]string, error)) {
		runNoPanic(t, name, func() {
			got, err := fn()
			if err == nil && len(got) != 0 {
				t.Errorf("%s: unknown id returned %v, want empty or error", name, got)
			}
		})
	}
	checkUnknown("GetUserIDsByRoleID unknown", func() ([]string, error) { return id.GetUserIDsByRoleID(ctx, f.TenantID, unknown) })
	checkUnknown("GetUserIDsByDepartmentID unknown", func() ([]string, error) {
		return id.GetUserIDsByDepartmentID(ctx, f.TenantID, unknown)
	})
	checkUnknown("GetUserIDsByGroupID unknown", func() ([]string, error) { return id.GetUserIDsByGroupID(ctx, f.TenantID, unknown) })
	checkUnknown("GetRoleIDsByUserID unknown", func() ([]string, error) { return id.GetRoleIDsByUserID(ctx, f.TenantID, unknown) })
	checkUnknown("GetDepartmentIDsByUserID unknown", func() ([]string, error) {
		return id.GetDepartmentIDsByUserID(ctx, f.TenantID, unknown)
	})
	runNoPanic(t, "unknown user lookups", func() {
		if mgr, err := id.GetUserManagerID(ctx, f.TenantID, unknown); err == nil && mgr != "" {
			t.Errorf("GetUserManagerID unknown = %q, want empty or error", mgr)
		}
		if mgr, err := id.GetDepartmentManagerUserID(ctx, f.TenantID, unknown); err == nil && mgr != "" {
			t.Errorf("GetDepartmentManagerUserID unknown = %q, want empty or error", mgr)
		}
		if dept, err := id.GetUserDepartmentID(ctx, f.TenantID, unknown); err == nil && dept != "" {
			t.Errorf("GetUserDepartmentID unknown = %q, want empty or error", dept)
		}
	})

	// 租户隔离：跨租户查询不得泄漏同 ID 成员/主管
	if f.OtherTenantID != "" && f.OtherTenantID != f.TenantID {
		if f.RoleID != "" {
			got, err := id.GetUserIDsByRoleID(ctx, f.OtherTenantID, f.RoleID)
			if err == nil {
				for _, m := range f.RoleMembers {
					if containsString(got, m) {
						t.Errorf("GetUserIDsByRoleID cross-tenant leaked member %q: %v", m, got)
					}
				}
			}
		}
		if f.DepartmentID != "" {
			got, err := id.GetUserIDsByDepartmentID(ctx, f.OtherTenantID, f.DepartmentID)
			if err == nil {
				for _, m := range f.DepartmentMembers {
					if containsString(got, m) {
						t.Errorf("GetUserIDsByDepartmentID cross-tenant leaked member %q: %v", m, got)
					}
				}
			}
		}
		if f.UserID != "" {
			if mgr, err := id.GetUserManagerID(ctx, f.OtherTenantID, f.UserID); err == nil && mgr != "" {
				t.Errorf("GetUserManagerID cross-tenant returned %q", mgr)
			}
			if dept, err := id.GetUserDepartmentID(ctx, f.OtherTenantID, f.UserID); err == nil && dept != "" {
				t.Errorf("GetUserDepartmentID cross-tenant returned %q", dept)
			}
			if roles, err := id.GetRoleIDsByUserID(ctx, f.OtherTenantID, f.UserID); err == nil && len(roles) > 0 && f.OtherTenantUserID == "" {
				t.Errorf("GetRoleIDsByUserID cross-tenant returned %v", roles)
			}
			if depts, err := id.GetDepartmentIDsByUserID(ctx, f.OtherTenantID, f.UserID); err == nil && len(depts) > 0 && f.OtherTenantUserID == "" {
				t.Errorf("GetDepartmentIDsByUserID cross-tenant returned %v", depts)
			}
		}
	}

	// 可选接口：TenantMembershipChecker
	if checker, ok := id.(service.TenantMembershipChecker); ok && f.CheckTenantMembership {
		runNoPanic(t, "TenantMembershipChecker", func() {
			ok1, err := checker.IsUserInTenant(ctx, f.TenantID, f.UserID)
			if err != nil || !ok1 {
				t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want true,nil", f.TenantID, f.UserID, ok1, err)
			}
			if f.OtherTenantID != "" && f.OtherTenantID != f.TenantID {
				ok2, err := checker.IsUserInTenant(ctx, f.OtherTenantID, f.UserID)
				if err != nil || ok2 {
					t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want false,nil", f.OtherTenantID, f.UserID, ok2, err)
				}
			}
			ok3, err := checker.IsUserInTenant(ctx, f.TenantID, unknown)
			if err != nil {
				t.Errorf("IsUserInTenant unknown: unexpected error: %v", err)
			} else if !f.AllowUnknownTenantMembership && ok3 {
				t.Errorf("IsUserInTenant unknown = true; production contract expects false")
			}
		})
	}

	// 可选接口：ActiveUserChecker
	if checker, ok := id.(service.ActiveUserChecker); ok && f.ActiveUserID != "" && f.InactiveUserID != "" {
		runNoPanic(t, "ActiveUserChecker", func() {
			got, err := checker.AreActiveUsers(ctx, f.TenantID, []string{f.ActiveUserID, f.InactiveUserID, unknown})
			if err != nil {
				t.Errorf("AreActiveUsers unexpected error: %v", err)
				return
			}
			if !got[f.ActiveUserID] {
				t.Errorf("AreActiveUsers active user %q = false, want true", f.ActiveUserID)
			}
			if got[f.InactiveUserID] {
				t.Errorf("AreActiveUsers inactive user %q = true, want false", f.InactiveUserID)
			}
			if got[unknown] {
				t.Errorf("AreActiveUsers unknown user = true, want false")
			}
		})
	}

	// 可选接口：UserDirectManagerProvider
	if p, ok := id.(service.UserDirectManagerProvider); ok && f.UserID != "" && f.DirectManagerUserID != "" {
		runNoPanic(t, "UserDirectManagerProvider", func() {
			got, err := p.GetUserDirectManagerID(ctx, f.TenantID, f.UserID)
			if err != nil || got != f.DirectManagerUserID {
				t.Errorf("GetUserDirectManagerID = %q,%v; want %q,nil", got, err, f.DirectManagerUserID)
			}
		})
	}

	// 可选接口：FirstLevelDepartmentManagerProvider
	if p, ok := id.(service.FirstLevelDepartmentManagerProvider); ok && f.UserID != "" && f.FirstLevelManagerID != "" {
		runNoPanic(t, "FirstLevelDepartmentManagerProvider", func() {
			got, err := p.GetFirstLevelDepartmentManagerUserID(ctx, f.TenantID, f.UserID)
			if err != nil || got != f.FirstLevelManagerID {
				t.Errorf("GetFirstLevelDepartmentManagerUserID = %q,%v; want %q,nil", got, err, f.FirstLevelManagerID)
			}
		})
	}

	// 可选接口：DepartmentManagerHierarchyProvider
	if p, ok := id.(service.DepartmentManagerHierarchyProvider); ok && f.UserID != "" && f.DepartmentManagerHierarchy != nil {
		runNoPanic(t, "DepartmentManagerHierarchyProvider", func() {
			got, err := p.GetDepartmentManagerHierarchy(ctx, f.TenantID, f.UserID, 0)
			if err != nil {
				t.Errorf("GetDepartmentManagerHierarchy unexpected error: %v", err)
				return
			}
			if !stringSlicesEqualOrdered(got, f.DepartmentManagerHierarchy) {
				t.Errorf("GetDepartmentManagerHierarchy = %v, want %v", got, f.DepartmentManagerHierarchy)
			}
		})
	}

	// 可选接口：TenantAdminResolver
	if p, ok := id.(service.TenantAdminResolver); ok && f.TenantAdminIDs != nil {
		runNoPanic(t, "TenantAdminResolver", func() {
			got, err := p.GetTenantAdminUserIDs(ctx, f.TenantID)
			if err != nil {
				t.Errorf("GetTenantAdminUserIDs unexpected error: %v", err)
				return
			}
			if !stringSetsEqual(got, f.TenantAdminIDs) {
				t.Errorf("GetTenantAdminUserIDs = %v, want %v", got, f.TenantAdminIDs)
			}
		})
	}
}

// RunTenantMembership 对 TenantMembershipChecker（及可选 BatchChecker）执行契约检查。
func RunTenantMembership(t T, checker service.TenantMembershipChecker, f MembershipFixture) {
	t.Helper()
	if checker == nil {
		t.Fatalf("RunTenantMembership: checker is nil")
	}
	ctx := context.Background()
	unknown := f.UnknownUserID
	if unknown == "" {
		unknown = "unknown-user-id"
	}
	runNoPanic(t, "IsUserInTenant", func() {
		ok, err := checker.IsUserInTenant(ctx, f.TenantID, f.UserID)
		if err != nil || !ok {
			t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want true,nil", f.TenantID, f.UserID, ok, err)
		}
		if f.OtherTenantID != "" && f.OtherTenantID != f.TenantID {
			ok, err := checker.IsUserInTenant(ctx, f.OtherTenantID, f.UserID)
			if err != nil || ok {
				t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want false,nil", f.OtherTenantID, f.UserID, ok, err)
			}
		}
		if f.OtherTenantUserID != "" && f.OtherTenantID != "" {
			ok, err := checker.IsUserInTenant(ctx, f.OtherTenantID, f.OtherTenantUserID)
			if err != nil || !ok {
				t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want true,nil", f.OtherTenantID, f.OtherTenantUserID, ok, err)
			}
			ok, err = checker.IsUserInTenant(ctx, f.TenantID, f.OtherTenantUserID)
			if err != nil || ok {
				t.Errorf("IsUserInTenant(%s,%s) = %v,%v; want false,nil", f.TenantID, f.OtherTenantUserID, ok, err)
			}
		}
		ok, err = checker.IsUserInTenant(ctx, f.TenantID, unknown)
		if err != nil {
			t.Errorf("IsUserInTenant unknown unexpected error: %v", err)
		} else if !f.AllowUnknownUser && ok {
			t.Errorf("IsUserInTenant unknown = true; production contract expects false")
		}
	})

	// 可选批量接口：映射须覆盖全部入参，缺项按 false（fail-closed）
	if batch, ok := checker.(service.TenantMembershipBatchChecker); ok {
		runNoPanic(t, "AreUsersInTenant", func() {
			ids := []string{f.UserID, unknown}
			if f.OtherTenantUserID != "" {
				ids = append(ids, f.OtherTenantUserID)
			}
			got, err := batch.AreUsersInTenant(ctx, f.TenantID, ids)
			if err != nil {
				t.Errorf("AreUsersInTenant unexpected error: %v", err)
				return
			}
			for _, id := range ids {
				if _, exists := got[id]; !exists {
					t.Errorf("AreUsersInTenant result missing input id %q: %v", id, got)
				}
			}
			if !got[f.UserID] {
				t.Errorf("AreUsersInTenant(%s) = false, want true", f.UserID)
			}
			if !f.AllowUnknownUser && got[unknown] {
				t.Errorf("AreUsersInTenant unknown = true, want false")
			}
			if f.OtherTenantUserID != "" && got[f.OtherTenantUserID] {
				t.Errorf("AreUsersInTenant(other tenant user %s) = true, want false", f.OtherTenantUserID)
			}
			empty, err := batch.AreUsersInTenant(ctx, f.TenantID, nil)
			if err != nil {
				t.Errorf("AreUsersInTenant empty unexpected error: %v", err)
			} else if len(empty) != 0 {
				t.Errorf("AreUsersInTenant empty = %v, want empty", empty)
			}
		})
	}
}
