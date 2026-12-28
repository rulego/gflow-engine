package identitytest_test

import (
	"testing"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/service/identitytest"
	"github.com/rulego/gflow-engine/service/spitest"
)

func TestIdentityContract(t *testing.T) {
	spitest.RunIdentity(t, func() service.IdentityService {
		return identitytest.New(identitytest.WithSeedData())
	}, spitest.IdentityFixture{
		TenantID:                     "tenant1",
		OtherTenantID:                "tenant2",
		UserID:                       "user001",
		RoleID:                       "role001",
		RoleMembers:                  []string{"user001"},
		DepartmentID:                 "dept001",
		DepartmentMembers:            []string{"user001", "user002", "user003", "manager001"},
		GroupID:                      "dept001",
		GroupMembers:                 []string{"user001", "user002", "user003", "manager001"},
		DepartmentManagerID:          "manager001",
		ManagerUserID:                "manager001",
		ManagerHierarchy:             []string{"manager001", "director001"},
		UserRoleIDs:                  []string{"role001"},
		UserDepartmentIDs:            []string{"dept001"},
		DirectManagerUserID:          "manager001",
		FirstLevelManagerID:          "manager001",
		DepartmentManagerHierarchy:   []string{"manager001", "director001"},
		TenantAdminIDs:               []string{},
		CheckTenantMembership:        true,
		AllowUnknownTenantMembership: true,
	})
}

func TestTenantMembershipContract(t *testing.T) {
	id := identitytest.New(identitytest.WithSeedData())
	spitest.RunTenantMembership(t, id, spitest.MembershipFixture{
		TenantID:         "tenant1",
		OtherTenantID:    "tenant2",
		UserID:           "user001",
		AllowUnknownUser: true,
	})
}
