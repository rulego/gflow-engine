package components

import (
	"context"
	"testing"

	"github.com/rulego/gflow-engine/service"
	"github.com/stretchr/testify/require"
)

// delegateFallbackIdentity 只覆盖 getDelegateManager 回退链用到的方法，其余调用 panic。
type delegateFallbackIdentity struct {
	service.IdentityService
	deptID        string
	deptManagerID string
	managerID     string
}

func (e delegateFallbackIdentity) GetUserManagerID(context.Context, string, string) (string, error) {
	return e.managerID, nil
}

func (e delegateFallbackIdentity) GetUserDepartmentID(context.Context, string, string) (string, error) {
	return e.deptID, nil
}

func (e delegateFallbackIdentity) GetDepartmentManagerUserID(context.Context, string, string) (string, error) {
	return e.deptManagerID, nil
}

// 部门存在但未配置负责人时，manager_<userID> 变量预设值仍应命中；
// 身份源为空（未接宿主）时同样走变量兜底，不再直接返回空。
func TestGetDelegateManager_VariableFallback(t *testing.T) {
	vars := map[string]interface{}{"manager_u1": "preset-boss"}

	t.Run("部门无负责人回退变量预设", func(t *testing.T) {
		n := &UserTaskNode{IdentityService: delegateFallbackIdentity{deptID: "d1"}}
		require.Equal(t, "preset-boss", n.getDelegateManager(context.Background(), "t1", "u1", vars))
	})

	t.Run("身份源为空回退变量预设", func(t *testing.T) {
		n := &UserTaskNode{}
		require.Equal(t, "preset-boss", n.getDelegateManager(context.Background(), "t1", "u1", vars))
	})

	t.Run("部门负责人优先于变量预设", func(t *testing.T) {
		n := &UserTaskNode{IdentityService: delegateFallbackIdentity{deptID: "d1", deptManagerID: "dept-boss"}}
		require.Equal(t, "dept-boss", n.getDelegateManager(context.Background(), "t1", "u1", vars))
	})

	t.Run("直属上级优先于部门负责人", func(t *testing.T) {
		n := &UserTaskNode{IdentityService: delegateFallbackIdentity{deptID: "d1", deptManagerID: "dept-boss", managerID: "direct-boss"}}
		require.Equal(t, "direct-boss", n.getDelegateManager(context.Background(), "t1", "u1", vars))
	})

	t.Run("整条链无结果且无变量返回空", func(t *testing.T) {
		n := &UserTaskNode{IdentityService: delegateFallbackIdentity{deptID: "d1"}}
		require.Equal(t, "", n.getDelegateManager(context.Background(), "t1", "u2", vars))
	})
}

// 自审委托给上级：部门无负责人时按变量预设替换发起人，而不是把发起人移除后交空审批人兜底。
func TestHandleSelfApproval_DelegateToManager_VariableFallback(t *testing.T) {
	n := &UserTaskNode{
		IdentityService: delegateFallbackIdentity{deptID: "d1"},
		Config:          UserTaskNodeConfiguration{SelfApproval: "delegateToManager"},
	}
	vars := map[string]interface{}{"manager_owner1": "preset-boss"}
	got := n.handleSelfApproval(context.Background(), "t1", "owner1", []string{"owner1"}, vars)
	require.Equal(t, []string{"preset-boss"}, got)
}
