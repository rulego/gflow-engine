package components

import (
	"fmt"
	"strings"
	"testing"
	"time"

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

// 超时时长上限：超过约 10.7 万天的 dueInMinutes 相加后回绕成负数，到期时间落到过去、
// 任务创建即逾期。userTask 与 waitTask 都要在部署期拦下。
func TestTimeoutPolicy_DueInMinutesUpperBound(t *testing.T) {
	// 这个天数换算的时长超出 time.Duration 上限
	const tooManyDays = 200000
	days := tooManyDays
	due := time.Now().Add(time.Duration(days*1440) * time.Minute)
	require.True(t, due.Before(time.Now()), "前提：超长时长回绕成过去的到期时间")

	over := &UserTaskNodeConfiguration{Timeout: &TimeoutPolicy{DueInMinutes: TimeoutDueInMinutesMax + 1}}
	over.Normalize()
	assert.Contains(t, over.Validate(),
		fmt.Sprintf("timeout.dueInMinutes must not exceed %d", TimeoutDueInMinutesMax))

	atMax := &UserTaskNodeConfiguration{
		Approver: ApproverConfig{Type: "user", UserIds: []string{"u1"}},
		Timeout:  &TimeoutPolicy{DueInMinutes: TimeoutDueInMinutesMax},
	}
	atMax.Normalize()
	assert.Empty(t, atMax.Validate())

	waitIssues := validateWaitTaskConfig(map[string]interface{}{
		"signal":  "sig",
		"timeout": map[string]interface{}{"dueInMinutes": tooManyDays * 1440, "action": "remind"},
	})
	waitJoined := strings.Join(waitIssues, "; ")
	assert.Contains(t, waitJoined, "timeout.dueInMinutes must not exceed")
	assert.NotContains(t, waitJoined, "timeout.action")
}

// 提醒调度三键的部署期校验：格式、互斥、与超时时长的关系。
func TestValidateTimeoutRemindSchedule(t *testing.T) {
	cases := []struct {
		name string
		p    TimeoutPolicy
		want []string
	}{
		{"legacy untouched", TimeoutPolicy{DueInMinutes: 60}, nil},
		{"lead ok", TimeoutPolicy{DueInMinutes: 1440, RemindLeadMinutes: 240}, nil},
		{"daily ok", TimeoutPolicy{DueInMinutes: 1440, RemindDailyAt: "17:00"}, nil},
		{"repeat ok", TimeoutPolicy{DueInMinutes: 1440, RemindRepeat: "4h"}, nil},
		{"lead not less than due", TimeoutPolicy{DueInMinutes: 60, RemindLeadMinutes: 60},
			[]string{"timeout.remindLeadMinutes must be less than timeout.dueInMinutes"}},
		{"lead over horizon", TimeoutPolicy{DueInMinutes: 60000, RemindLeadMinutes: TimeoutRemindLeadMax + 1},
			[]string{"timeout.remindLeadMinutes must not exceed 43200"}},
		{"daily bad format", TimeoutPolicy{DueInMinutes: 1440, RemindDailyAt: "7:00"},
			[]string{`timeout.remindDailyAt "7:00" must be HH:mm (00:00-23:59)`}},
		{"repeat bad format", TimeoutPolicy{DueInMinutes: 1440, RemindRepeat: "4w"},
			[]string{`timeout.remindRepeat "4w" must be a positive integer followed by s/m/h/d`}},
		{"lead and daily exclusive", TimeoutPolicy{DueInMinutes: 1440, RemindLeadMinutes: 60, RemindDailyAt: "17:00"},
			[]string{"timeout.remindLeadMinutes and timeout.remindDailyAt are mutually exclusive; keep one"}},
	}
	for _, tc := range cases {
		got := validateTimeoutRemindSchedule(&tc.p)
		assert.Equal(t, tc.want, got, tc.name)
	}
}
