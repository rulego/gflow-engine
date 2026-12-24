package components

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"context"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
)

// voteCfg 构造 approveMode=vote 的最小配置（Normalize 落缺省后校验）。
func voteCfg(approver ApproverConfig, rule *VoteRule) UserTaskNodeConfiguration {
	c := UserTaskNodeConfiguration{
		Approver:    approver,
		ApproveMode: string(enums.ApprovalTypeVote),
		VoteRule:    rule,
	}
	c.Normalize()
	return c
}

func TestValidate_VoteRuleCountVsUserIds(t *testing.T) {
	t.Run("count exceeds deduped non-empty userIds rejected", func(t *testing.T) {
		c := voteCfg(ApproverConfig{Type: "user", UserIds: []string{"u1", "u2", "u1", ""}},
			&VoteRule{Type: "count", Value: 3})
		issues := c.Validate()
		require.Len(t, issues, 1)
		require.Contains(t, issues[0], "voteRule.value 3 exceeds approver.userIds count 2")
	})

	t.Run("count equal to userIds allowed", func(t *testing.T) {
		c := voteCfg(ApproverConfig{Type: "user", UserIds: []string{"u1", "u2"}},
			&VoteRule{Type: "count", Value: 2})
		require.Empty(t, c.Validate())
	})

	t.Run("count below userIds allowed", func(t *testing.T) {
		c := voteCfg(ApproverConfig{Type: "user", UserIds: []string{"u1", "u2", "u3"}},
			&VoteRule{Type: "count", Value: 2})
		require.Empty(t, c.Validate())
	})

	t.Run("dynamic approver type not rejected by headcount", func(t *testing.T) {
		// role/dept 等动态类型部署期不知道人数，不因票数大于配置项数误拒
		c := voteCfg(ApproverConfig{Type: "role", RoleIds: []string{"r1"}},
			&VoteRule{Type: "count", Value: 5})
		require.Empty(t, c.Validate())
	})
}

func TestValidate_VoteRulePercentRange(t *testing.T) {
	for _, v := range []float64{0, -1, 100.1} {
		c := voteCfg(ApproverConfig{Type: "user", UserIds: []string{"u1"}},
			&VoteRule{Type: "percent", Value: v})
		issues := c.Validate()
		require.Len(t, issues, 1, "percent=%v 应被拒", v)
		require.True(t, strings.Contains(issues[0], "percent"), "issue 应指明 percent: %s", issues[0])
	}
	for _, v := range []float64{1, 50, 100} {
		c := voteCfg(ApproverConfig{Type: "user", UserIds: []string{"u1"}},
			&VoteRule{Type: "percent", Value: v})
		require.Empty(t, c.Validate(), "percent=%v 应允许", v)
	}
}

func TestUserTaskConfig_TimeoutActionCustomRegistered(t *testing.T) {
	unregistered := &UserTaskNodeConfiguration{Timeout: &TimeoutPolicy{DueInMinutes: 30, Action: "neverRegisteredAction"}}
	unregistered.Normalize()
	assert.Contains(t, unregistered.Validate(), `timeout.action "neverRegisteredAction" is not supported`)

	// 注册表是进程级的，重复跑时同名动作已注册，注册一次即可
	if !service.IsTimeoutActionRegistered("configTestEscalate") {
		require.NoError(t, service.RegisterTimeoutActionHandler("configTestEscalate", service.TimeoutActionHandlerFunc(func(context.Context, *model.WfTask) error { return nil })))
	}
	registered := &UserTaskNodeConfiguration{Timeout: &TimeoutPolicy{DueInMinutes: 30, Action: "configTestEscalate"}}
	registered.Normalize()
	assert.NotContains(t, registered.Validate(), "configTestEscalate")
}
