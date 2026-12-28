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

// Package identitytest 提供内存身份服务测试辅助实现：供引擎测试、示例与
// 外部宿主测试显式注入，替代生产包内置的 Mock 身份数据。
// 仅用于测试/本地调试，不可用于生产环境。
package identitytest

import (
	"context"
	"fmt"

	"github.com/rulego/gflow-engine/service"
)

// Identity 内存测试身份实现：实现 service.IdentityService 及常用可选扩展接口。
// 不加锁，仅适用于无并发访问的测试场景。
type Identity struct {
	users       map[string]*service.User
	userGroups  map[string][]string // userID -> groupIDs
	userManager map[string]string   // userID -> managerID
	userDept    map[string]string   // userID -> departmentID
	deptManager map[string]string   // departmentID -> managerID
	roleUsers   map[string][]string // roleID -> userIDs
	// tenantAdminIDs 空审批人兜底（emptyApproverPolicy=tenant_admin）的管理员名单
	tenantAdminIDs []string
}

// Option 构造选项。
type Option func(*Identity)

// WithSeedData 载入原引擎 Mock 的测试夹具（user001.. / dept001 / role001 等）。
func WithSeedData() Option {
	return func(id *Identity) {
		id.initSeedData()
	}
}

// New 创建测试身份实现；默认空数据，传 WithSeedData() 载入种子夹具。
func New(opts ...Option) *Identity {
	id := &Identity{
		users:       make(map[string]*service.User),
		userGroups:  make(map[string][]string),
		userManager: make(map[string]string),
		userDept:    make(map[string]string),
		deptManager: make(map[string]string),
		roleUsers:   make(map[string][]string),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(id)
		}
	}
	return id
}

// initSeedData 载入测试夹具（ID/关系与引擎原 Mock 一致，展示名称中性化）。
func (s *Identity) initSeedData() {
	users := []*service.User{
		{ID: "user001", FirstName: "User", LastName: "1", Email: "user001@example.com", TenantID: "tenant1"},
		{ID: "user002", FirstName: "User", LastName: "2", Email: "user002@example.com", TenantID: "tenant1"},
		{ID: "user003", FirstName: "User", LastName: "3", Email: "user003@example.com", TenantID: "tenant1"},
		{ID: "user004", FirstName: "User", LastName: "4", Email: "user004@example.com", TenantID: "tenant1"},
		{ID: "user005", FirstName: "User", LastName: "5", Email: "user005@example.com", TenantID: "tenant1"},
		{ID: "manager001", FirstName: "Manager", LastName: "1", Email: "manager001@example.com", TenantID: "tenant1"},
		{ID: "director001", FirstName: "Director", LastName: "1", Email: "director001@example.com", TenantID: "tenant1"},
	}
	for _, user := range users {
		s.AddUser(user)
	}

	s.AddUserDepartment("user001", "dept001")
	s.AddUserDepartment("user002", "dept001")
	s.AddUserDepartment("user003", "dept001")
	s.AddUserDepartment("user004", "dept002")
	s.AddUserDepartment("user005", "dept002")
	s.AddUserDepartment("manager001", "dept001")

	s.userGroups["user001"] = []string{"dept001", "role001"}
	s.userGroups["user002"] = []string{"dept001", "role002"}
	s.userGroups["user003"] = []string{"dept001", "role003"}
	s.userGroups["user004"] = []string{"dept002"}
	s.userGroups["user005"] = []string{"dept002"}
	s.userGroups["manager001"] = []string{"dept001"}

	s.SetUserManager("user001", "manager001")
	s.SetUserManager("user002", "manager001")
	s.SetUserManager("user003", "manager001")
	s.SetUserManager("manager001", "director001")

	s.SetDepartmentManager("dept001", "manager001")
	s.SetDepartmentManager("dept002", "user004")

	s.AddUserRoles("role001", []string{"user001"})
	s.AddUserRoles("role002", []string{"user002"})
	s.AddUserRoles("role003", []string{"user003"})
}

// AddUser 添加/覆盖用户。
func (s *Identity) AddUser(user *service.User) {
	if user == nil {
		return
	}
	if s.users == nil {
		s.users = make(map[string]*service.User)
	}
	s.users[user.ID] = user
}

// AddUserRoles 设置角色与用户的映射关系。
func (s *Identity) AddUserRoles(roleID string, userIDs []string) {
	if s.roleUsers == nil {
		s.roleUsers = make(map[string][]string)
	}
	s.roleUsers[roleID] = userIDs
}

// AddUserDepartment 设置用户与部门的映射关系。
func (s *Identity) AddUserDepartment(userID, departmentID string) {
	if s.userDept == nil {
		s.userDept = make(map[string]string)
	}
	s.userDept[userID] = departmentID
}

// SetDepartmentManager 设置部门与部门经理的映射关系。
func (s *Identity) SetDepartmentManager(departmentID, managerUserID string) {
	if s.deptManager == nil {
		s.deptManager = make(map[string]string)
	}
	s.deptManager[departmentID] = managerUserID
}

// SetUserManager 设置用户与直接主管的映射关系。
func (s *Identity) SetUserManager(userID, managerUserID string) {
	if s.userManager == nil {
		s.userManager = make(map[string]string)
	}
	s.userManager[userID] = managerUserID
}

// SetTenantAdmins 配置 GetTenantAdminUserIDs 的返回名单。
func (s *Identity) SetTenantAdmins(ids []string) {
	s.tenantAdminIDs = ids
}

// IsTestIdentity 标记本实现为测试身份实现，供 RequireIdentityService 识别拒绝。
func (s *Identity) IsTestIdentity() bool { return true }

// GetUserIDsByRoleID 根据角色 ID 获取用户 ID 列表。
func (s *Identity) GetUserIDsByRoleID(ctx context.Context, tenantID string, roleID string) ([]string, error) {
	if roleID == "" {
		return nil, fmt.Errorf("role ID cannot be empty")
	}
	userIDs, exists := s.roleUsers[roleID]
	if !exists {
		return []string{}, nil
	}
	result := make([]string, 0, len(userIDs))
	for _, userID := range userIDs {
		if user, exists := s.users[userID]; exists && (tenantID == "" || user.TenantID == tenantID) {
			result = append(result, userID)
		}
	}
	return result, nil
}

// GetDepartmentManagerUserID 获取部门主管用户 ID。
func (s *Identity) GetDepartmentManagerUserID(ctx context.Context, tenantID string, departmentID string) (string, error) {
	if departmentID == "" {
		return "", fmt.Errorf("department ID cannot be empty")
	}
	managerID, exists := s.deptManager[departmentID]
	if !exists {
		return "", nil
	}
	if user, exists := s.users[managerID]; exists && (tenantID == "" || user.TenantID == tenantID) {
		return managerID, nil
	}
	return "", nil
}

// GetUserIDsByGroupID 根据组 ID 获取用户 ID 列表。
func (s *Identity) GetUserIDsByGroupID(ctx context.Context, tenantID string, groupID string) ([]string, error) {
	if groupID == "" {
		return nil, fmt.Errorf("group ID cannot be empty")
	}
	var result []string
	for userID, groupIDs := range s.userGroups {
		for _, gID := range groupIDs {
			if gID == groupID {
				if user, exists := s.users[userID]; exists && (tenantID == "" || user.TenantID == tenantID) {
					result = append(result, userID)
				}
				break
			}
		}
	}
	return result, nil
}

// GetUserIDsByDepartmentID 根据部门 ID 获取用户 ID 列表。
func (s *Identity) GetUserIDsByDepartmentID(ctx context.Context, tenantID string, departmentID string) ([]string, error) {
	if departmentID == "" {
		return nil, fmt.Errorf("department ID cannot be empty")
	}
	var result []string
	for userID, deptID := range s.userDept {
		if deptID == departmentID {
			if user, exists := s.users[userID]; exists && (tenantID == "" || user.TenantID == tenantID) {
				result = append(result, userID)
			}
		}
	}
	return result, nil
}

// GetUserManagerID 获取用户的直接主管 ID。
func (s *Identity) GetUserManagerID(ctx context.Context, tenantID string, userID string) (string, error) {
	if userID == "" {
		return "", fmt.Errorf("user ID cannot be empty")
	}
	managerID, exists := s.userManager[userID]
	if !exists {
		return "", nil
	}
	if user, exists := s.users[managerID]; exists && (tenantID == "" || user.TenantID == tenantID) {
		return managerID, nil
	}
	return "", nil
}

// GetUserDirectManagerID 获取用户的直属上级 ID（本测试实现中 userManager 即直属上级映射）。
func (s *Identity) GetUserDirectManagerID(ctx context.Context, tenantID string, userID string) (string, error) {
	return s.GetUserManagerID(ctx, tenantID, userID)
}

// GetFirstLevelDepartmentManagerUserID 获取用户主部门所在一级部门负责人（测试组织仅一层）。
func (s *Identity) GetFirstLevelDepartmentManagerUserID(ctx context.Context, tenantID string, userID string) (string, error) {
	deptID, ok := s.userDept[userID]
	if !ok || deptID == "" {
		return "", nil
	}
	return s.GetDepartmentManagerUserID(ctx, tenantID, deptID)
}

// GetDepartmentManagerHierarchy 获取沿部门树的各级部门负责人。
func (s *Identity) GetDepartmentManagerHierarchy(ctx context.Context, tenantID string, userID string, levels int) ([]string, error) {
	return s.GetUserManagerHierarchy(ctx, tenantID, userID, levels)
}

// GetUserManagerHierarchy 获取用户的多级主管层级。
func (s *Identity) GetUserManagerHierarchy(ctx context.Context, tenantID string, userID string, levels int) ([]string, error) {
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	var result []string
	currentUserID := userID
	level := 0
	visited := make(map[string]bool)
	for {
		if levels > 0 && level >= levels {
			break
		}
		if visited[currentUserID] {
			break
		}
		visited[currentUserID] = true
		managerID, err := s.GetUserManagerID(ctx, tenantID, currentUserID)
		if err != nil {
			return nil, err
		}
		if managerID == "" {
			break
		}
		result = append(result, managerID)
		currentUserID = managerID
		level++
	}
	return result, nil
}

// GetUserDepartmentID 获取用户所属部门 ID。
func (s *Identity) GetUserDepartmentID(ctx context.Context, tenantID string, userID string) (string, error) {
	if userID == "" {
		return "", fmt.Errorf("user ID cannot be empty")
	}
	deptID, exists := s.userDept[userID]
	if !exists {
		return "", nil
	}
	if user, exists := s.users[userID]; exists && (tenantID == "" || user.TenantID == tenantID) {
		return deptID, nil
	}
	return "", nil
}

// GetRoleIDsByUserID 反向 SPI：按用户 ID 查其角色 ID 列表。
func (s *Identity) GetRoleIDsByUserID(ctx context.Context, tenantID string, userID string) ([]string, error) {
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	user, exists := s.users[userID]
	if !exists {
		return []string{}, nil
	}
	if tenantID != "" && user.TenantID != tenantID {
		return []string{}, nil
	}
	var result []string
	for roleID, userIDs := range s.roleUsers {
		for _, uid := range userIDs {
			if uid == userID {
				result = append(result, roleID)
				break
			}
		}
	}
	return result, nil
}

// GetDepartmentIDsByUserID 反向 SPI：按用户 ID 查其部门 ID 列表。
func (s *Identity) GetDepartmentIDsByUserID(ctx context.Context, tenantID string, userID string) ([]string, error) {
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	user, exists := s.users[userID]
	if !exists {
		return []string{}, nil
	}
	if tenantID != "" && user.TenantID != tenantID {
		return []string{}, nil
	}
	deptID := s.userDept[userID]
	if deptID == "" {
		return []string{}, nil
	}
	return []string{deptID}, nil
}

// GetTenantAdminUserIDs 实现 TenantAdminResolver：返回 SetTenantAdmins 配置的名单。
func (s *Identity) GetTenantAdminUserIDs(_ context.Context, _ string) ([]string, error) {
	return s.tenantAdminIDs, nil
}

// IsUserInTenant 实现 TenantMembershipChecker：已知用户按登记租户判断，未知用户放行
// （测试夹具不枚举全部测试用户，避免未登记用户被误拒）。
func (s *Identity) IsUserInTenant(_ context.Context, tenantID string, userID string) (bool, error) {
	user, ok := s.users[userID]
	if !ok {
		return true, nil
	}
	return tenantID == "" || user.TenantID == tenantID, nil
}
