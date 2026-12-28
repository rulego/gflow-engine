package identitytest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/service"
)

var (
	_ service.IdentityService                     = (*Identity)(nil)
	_ service.TenantAdminResolver                 = (*Identity)(nil)
	_ service.TenantMembershipChecker             = (*Identity)(nil)
	_ service.UserDirectManagerProvider           = (*Identity)(nil)
	_ service.FirstLevelDepartmentManagerProvider = (*Identity)(nil)
	_ service.DepartmentManagerHierarchyProvider  = (*Identity)(nil)
)

func TestNewEmptyIdentity(t *testing.T) {
	id := New()
	require.True(t, id.IsTestIdentity())
	ctx := context.Background()
	ids, err := id.GetUserIDsByRoleID(ctx, "tenant1", "role001")
	require.NoError(t, err)
	require.Empty(t, ids)

	id.AddUser(&service.User{ID: "u1", TenantID: "t1"})
	id.AddUserRoles("r1", []string{"u1"})
	ids, err = id.GetUserIDsByRoleID(ctx, "t1", "r1")
	require.NoError(t, err)
	require.Equal(t, []string{"u1"}, ids)
	ids, err = id.GetUserIDsByRoleID(ctx, "t2", "r1")
	require.NoError(t, err)
	require.Empty(t, ids, "租户不匹配应过滤")
}

func TestSeedData(t *testing.T) {
	id := New(WithSeedData())
	ctx := context.Background()

	ids, err := id.GetUserIDsByRoleID(ctx, "tenant1", "role001")
	require.NoError(t, err)
	require.Equal(t, []string{"user001"}, ids)

	manager, err := id.GetDepartmentManagerUserID(ctx, "tenant1", "dept001")
	require.NoError(t, err)
	require.Equal(t, "manager001", manager)

	members, err := id.GetUserIDsByDepartmentID(ctx, "tenant1", "dept001")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"user001", "user002", "user003", "manager001"}, members)

	groupMembers, err := id.GetUserIDsByGroupID(ctx, "tenant1", "dept001")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"user001", "user002", "user003", "manager001"}, groupMembers)

	manager, err = id.GetUserManagerID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, "manager001", manager)
	direct, err := id.GetUserDirectManagerID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, "manager001", direct)

	hierarchy, err := id.GetUserManagerHierarchy(ctx, "tenant1", "user001", 2)
	require.NoError(t, err)
	require.Equal(t, []string{"manager001", "director001"}, hierarchy)
	deptHierarchy, err := id.GetDepartmentManagerHierarchy(ctx, "tenant1", "user001", 0)
	require.NoError(t, err)
	require.Equal(t, []string{"manager001", "director001"}, deptHierarchy)

	firstLevel, err := id.GetFirstLevelDepartmentManagerUserID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, "manager001", firstLevel)

	dept, err := id.GetUserDepartmentID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, "dept001", dept)

	roles, err := id.GetRoleIDsByUserID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, []string{"role001"}, roles)

	depts, err := id.GetDepartmentIDsByUserID(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.Equal(t, []string{"dept001"}, depts)

	// 跨租户按空结果处理
	_, err = id.GetUserIDsByRoleID(ctx, "other", "role001")
	require.NoError(t, err)
	mgr, err := id.GetUserManagerID(ctx, "other", "user001")
	require.NoError(t, err)
	require.Empty(t, mgr)
}

func TestMutators(t *testing.T) {
	id := New()
	ctx := context.Background()

	id.AddUser(&service.User{ID: "u1", TenantID: "t1"})
	id.AddUser(&service.User{ID: "u2", TenantID: "t1"})
	id.AddUserDepartment("u1", "d1")
	id.SetDepartmentManager("d1", "u1")
	id.SetUserManager("u1", "u2")
	id.SetUserManager("u2", "u1")
	id.SetTenantAdmins([]string{"admin1"})

	dept, err := id.GetUserDepartmentID(ctx, "t1", "u1")
	require.NoError(t, err)
	require.Equal(t, "d1", dept)
	mgr, err := id.GetDepartmentManagerUserID(ctx, "t1", "d1")
	require.NoError(t, err)
	require.Equal(t, "u1", mgr)
	userMgr, err := id.GetUserManagerID(ctx, "t1", "u1")
	require.NoError(t, err)
	require.Equal(t, "u2", userMgr)
	admins, err := id.GetTenantAdminUserIDs(ctx, "t1")
	require.NoError(t, err)
	require.Equal(t, []string{"admin1"}, admins)
	hierarchy, err := id.GetUserManagerHierarchy(ctx, "t1", "u1", 0)
	require.NoError(t, err)
	require.Equal(t, []string{"u2", "u1"}, hierarchy, "成环时访问标记应终止遍历")
}

func TestTenantMembership(t *testing.T) {
	id := New(WithSeedData())
	ctx := context.Background()

	ok, err := id.IsUserInTenant(ctx, "tenant1", "user001")
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = id.IsUserInTenant(ctx, "tenant2", "user001")
	require.NoError(t, err)
	require.False(t, ok, "已知用户的租户归属按登记值校验")
	ok, err = id.IsUserInTenant(ctx, "tenant2", "unknown-user")
	require.NoError(t, err)
	require.True(t, ok, "未登记用户默认放行，保持测试夹具兼容")
}

// RequireIdentityService 必须把 identitytest 识别为测试身份并拒绝。
func TestRequireIdentityServiceRejectsTestIdentity(t *testing.T) {
	_, err := service.NewWorkflowEngineBuilder().
		SetName("identitytest-reject").
		SetConfig(&config.Config{Database: &config.DatabaseConfig{Driver: "sqlite", Dsn: ":memory:"}}).
		SetIdentityService(New(WithSeedData())).
		RequireIdentityService().
		Build()
	require.Error(t, err)
}
