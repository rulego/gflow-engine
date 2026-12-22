package components

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
)

// firstLevelIdentity 在 managerChainIdentity 基础上实现一级部门负责人扩展接口。
type firstLevelIdentity struct {
	managerChainIdentity
}

var firstLevelManagers = map[string]string{
	"staff": "d1",
	"m1":    "d1",
}

func (firstLevelIdentity) GetFirstLevelDepartmentManagerUserID(_ context.Context, _, userID string) (string, error) {
	return firstLevelManagers[userID], nil
}

// errIdentity 任意查询都返回故障，验证错误向上抛而不落空兜底。
type errIdentity struct {
	managerChainIdentity
}

var errManagerBoom = errors.New("identity store down")

func (errIdentity) GetFirstLevelDepartmentManagerUserID(context.Context, string, string) (string, error) {
	return "", errManagerBoom
}

func (errIdentity) GetUserDirectManagerID(context.Context, string, string) (string, error) {
	return "", errManagerBoom
}

func TestDeptManagerResolver_Scope(t *testing.T) {
	newNode := func(cfg ApproverConfig) *UserTaskNode {
		return &UserTaskNode{
			IdentityService: firstLevelIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: cfg},
		}
	}

	t.Run("scope 缺省按 primary 兼容存量", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "manager", Levels: 1}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"m1"}, got)
	})

	t.Run("scope=firstLevel 取一级部门负责人", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "manager", Scope: "firstLevel"}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"d1"}, got)
	})

	t.Run("scope=firstLevel 无人走空审批人策略（不报错）", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "manager", Scope: "firstLevel"}).resolveAssignees(context.Background(), "t", "nobody", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("scope=firstLevel 身份服务故障向上抛", func(t *testing.T) {
		node := &UserTaskNode{
			IdentityService: errIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: "firstLevel"}},
		}
		_, err := node.resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorIs(t, err, errManagerBoom)
	})

	t.Run("scope=firstLevel 宿主未实现扩展接口报错", func(t *testing.T) {
		node := &UserTaskNode{
			IdentityService: managerChainIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: "firstLevel"}},
		}
		_, err := node.resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorContains(t, err, "first-level department manager")
	})

	t.Run("scope=specified 按指定部门取负责人并去重", func(t *testing.T) {
		node := &UserTaskNode{
			IdentityService: delegateIdentity{},
			Config: UserTaskNodeConfiguration{Approver: ApproverConfig{
				Type: "manager", Scope: "specified", DeptIds: []string{"d1", "d1", "", "d2"},
			}},
		}
		got, err := node.resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"boss"}, got) // d2 无负责人落空跳过
	})

	t.Run("未知 scope 运行期报错且部署期拦截", func(t *testing.T) {
		cfg := UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: "bogus"}}
		cfg.Normalize()
		require.Contains(t, cfg.Validate(), `approver.scope "bogus" is not supported for manager`)
		_, err := newNode(ApproverConfig{Type: "manager", Scope: "bogus"}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorContains(t, err, "unsupported manager scope")
	})

	t.Run("Validate specified 必须选部门", func(t *testing.T) {
		cfg := UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: "specified"}}
		cfg.Normalize()
		require.Contains(t, cfg.Validate(), "approver.deptIds is empty for manager scope=specified")
		cfg = UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: "specified", DeptIds: []string{"d1"}}}
		cfg.Normalize()
		require.Empty(t, cfg.Validate())
	})
}

// directChainIdentity 实现人员直属上级扩展接口，部门链与管理链故意不同，
// 用于确认 directManager 不再走 GetUserManagerID（部门负责人链）。
type directChainIdentity struct {
	managerChainIdentity
}

var directChain = map[string]string{
	"staff": "b",
	"b":     "c",
	"c":     "d",
}

func (directChainIdentity) GetUserDirectManagerID(_ context.Context, _, userID string) (string, error) {
	return directChain[userID], nil
}

func TestDirectManagerResolver(t *testing.T) {
	newNode := func(cfg ApproverConfig) *UserTaskNode {
		return &UserTaskNode{
			IdentityService: directChainIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: cfg},
		}
	}

	t.Run("直属上级默认取第 1 级", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "directManager"}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"b"}, got)
	})

	t.Run("直属上级 levels=2 取第 2 级", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "directManager", Levels: 2}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"c"}, got)
	})

	t.Run("直属上级 levels=3 取第 3 级", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "directManager", Levels: 3}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"d"}, got)
	})

	t.Run("直属上级链不足以空落兜底", func(t *testing.T) {
		got, err := newNode(ApproverConfig{Type: "directManager", Levels: 5}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("直属上级身份服务故障向上抛", func(t *testing.T) {
		node := &UserTaskNode{
			IdentityService: errIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "directManager"}},
		}
		_, err := node.resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorIs(t, err, errManagerBoom)
	})

	t.Run("旧宿主未实现扩展接口时退回 GetUserManagerID", func(t *testing.T) {
		got, err := (&UserTaskNode{
			IdentityService: managerChainIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "directManager"}},
		}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"m1"}, got)
	})

	t.Run("直属上级链成环落空走节点兜底", func(t *testing.T) {
		got, err := (&UserTaskNode{
			IdentityService: directCycleIdentity{},
			Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "directManager", Levels: 2}},
		}).resolveAssignees(context.Background(), "t", "a", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})
}

// cycleManagerIdentity 部门负责人链成环：a→b→a。
type cycleManagerIdentity struct {
	managerChainIdentity
}

func (cycleManagerIdentity) GetUserManagerID(_ context.Context, _, userID string) (string, error) {
	switch userID {
	case "a":
		return "b", nil
	case "b":
		return "a", nil
	}
	return "", nil
}

// 定级部门负责人逐级回退路径（宿主未实现层级接口时）成环须落空，不得解析出发起人本人。
func TestDeptManagerResolver_PrimaryCycle(t *testing.T) {
	got, err := (&UserTaskNode{
		IdentityService: cycleManagerIdentity{},
		Config:          UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Levels: 2}},
	}).resolveAssignees(context.Background(), "t", "a", nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

// directCycleIdentity 人员直属上级成环：a→b→a。
type directCycleIdentity struct {
	managerChainIdentity
}

func (directCycleIdentity) GetUserDirectManagerID(_ context.Context, _, userID string) (string, error) {
	switch userID {
	case "a":
		return "b", nil
	case "b":
		return "a", nil
	}
	return "", nil
}

func TestMultiLevelDirectManagerResolver(t *testing.T) {
	newNode := func(levels int) *UserTaskNode {
		return &UserTaskNode{
			IdentityService: directChainIdentity{},
			Config: UserTaskNodeConfiguration{
				Approver: ApproverConfig{Type: "multiLevelDirectManager", Levels: levels},
			},
		}
	}

	t.Run("levels=2 逐级全审", func(t *testing.T) {
		got, err := newNode(2).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"b", "c"}, got)
	})

	t.Run("levels=-1 审到组织顶层", func(t *testing.T) {
		got, err := newNode(-1).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"b", "c", "d"}, got)
	})

	t.Run("组织环不死循环", func(t *testing.T) {
		node := &UserTaskNode{
			IdentityService: directCycleIdentity{},
			Config: UserTaskNodeConfiguration{
				Approver: ApproverConfig{Type: "multiLevelDirectManager", Levels: -1},
			},
		}
		done := make(chan []string, 1)
		go func() {
			got, err := node.resolveAssignees(context.Background(), "t", "a", nil)
			require.NoError(t, err)
			done <- got
		}()
		select {
		case got := <-done:
			require.Equal(t, []string{"b"}, got)
		case <-time.After(3 * time.Second):
			t.Fatal("resolveAssignees hung on cyclic direct manager chain (infinite loop)")
		}
	})
}

func TestUserTaskConfig_NormalizeManagerTypes(t *testing.T) {
	for _, typ := range []string{"manager", "directManager", "multiLevelManager", "multiLevelDirectManager"} {
		cfg := UserTaskNodeConfiguration{Approver: ApproverConfig{Type: typ}}
		cfg.Normalize()
		require.Equal(t, 1, cfg.Approver.Levels, "%s levels 应缺省为 1", typ)
	}
	cfg := UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "multiLevelManager", Levels: -1}}
	cfg.Normalize()
	require.Equal(t, -1, cfg.Approver.Levels, "负值（到最上层）必须保留")
	cfg = UserTaskNodeConfiguration{Approver: ApproverConfig{Type: "manager", Scope: " firstLevel "}}
	cfg.Normalize()
	require.Equal(t, "firstLevel", cfg.Approver.Scope)
}

// hierarchyIdentity 的 GetUserManagerID 返回会串线的错误链（staff→m1→m2），
// GetDepartmentManagerHierarchy 返回正确的部门树链（m1→boss）。
type hierarchyIdentity struct {
	managerChainIdentity
}

var hierarchyErr = errors.New("hierarchy store down")

func (hierarchyIdentity) GetUserManagerID(_ context.Context, _, userID string) (string, error) {
	switch userID {
	case "staff":
		return "m1", nil
	case "m1":
		return "m2", nil
	}
	return "", nil
}

func (hierarchyIdentity) GetDepartmentManagerHierarchy(_ context.Context, _, userID string, levels int) ([]string, error) {
	if userID != "staff" {
		return nil, nil
	}
	chain := []string{"m1", "boss"}
	if levels > 0 && len(chain) > levels {
		return chain[:levels], nil
	}
	return chain, nil
}

type hierarchyErrIdentity struct {
	hierarchyIdentity
}

func (hierarchyErrIdentity) GetDepartmentManagerHierarchy(context.Context, string, string, int) ([]string, error) {
	return nil, hierarchyErr
}

func TestDeptManagerResolver_DepartmentTreeHierarchy(t *testing.T) {
	newNode := func(identity service.IdentityService, cfg ApproverConfig) *UserTaskNode {
		return &UserTaskNode{IdentityService: identity, Config: UserTaskNodeConfiguration{Approver: cfg}}
	}

	t.Run("manager levels=2 沿部门树取上级部门负责人，不逐级串线", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "manager", Levels: 2}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"boss"}, got)
	})

	t.Run("manager levels=1 取第 1 级", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "manager", Levels: 1}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"m1"}, got)
	})

	t.Run("manager levels 超出部门树层级落空兜底", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "manager", Levels: 3}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("multiLevelManager levels=2 逐级全审", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "multiLevelManager", Levels: 2}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"m1", "boss"}, got)
	})

	t.Run("multiLevelManager levels=-1 到顶不串线", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "multiLevelManager", Levels: -1}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"m1", "boss"}, got)
	})

	t.Run("multiLevelManager levels=0 不取层级（与兼容路径一致）", func(t *testing.T) {
		got, err := newNode(hierarchyIdentity{}, ApproverConfig{Type: "multiLevelManager", Levels: 0}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.NoError(t, err)
		require.Empty(t, got)
	})

	t.Run("层级解析故障向上抛", func(t *testing.T) {
		_, err := newNode(hierarchyErrIdentity{}, ApproverConfig{Type: "manager", Levels: 2}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorIs(t, err, hierarchyErr)
		_, err = newNode(hierarchyErrIdentity{}, ApproverConfig{Type: "multiLevelManager", Levels: -1}).resolveAssignees(context.Background(), "t", "staff", nil)
		require.ErrorIs(t, err, hierarchyErr)
	})
}
