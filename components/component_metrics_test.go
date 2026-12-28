package components

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
)

type componentMetricRecorder struct {
	mu     sync.Mutex
	events []service.MetricEvent
}

func (r *componentMetricRecorder) record(_ context.Context, evt service.MetricEvent) {
	r.mu.Lock()
	r.events = append(r.events, evt)
	r.mu.Unlock()
}

func (r *componentMetricRecorder) byKind(kind service.MetricKind) []service.MetricEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []service.MetricEvent
	for _, e := range r.events {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func TestComponentMetrics_ApproverResolverAndRedirect(t *testing.T) {
	rec := &componentMetricRecorder{}
	SetMetricsListener(rec.record)
	defer SetMetricsListener(nil)

	// 内置 user 解析器：经 UserTaskNode.resolveRawAssignees 调用点上报
	node := &UserTaskNode{Config: UserTaskNodeConfiguration{Approver: ApproverConfig{
		Type: string(enums.CandidateTypeUser), UserIds: []string{"u1", "u2"},
	}}}
	assignees, err := node.resolveRawAssignees(context.Background(), "t1", "owner", nil)
	require.NoError(t, err)
	require.Equal(t, []string{"u1", "u2"}, assignees)

	events := rec.byKind(service.MetricKindSPICall)
	require.Len(t, events, 1)
	require.Equal(t, "approver_resolver", events[0].Name)
	require.Equal(t, "resolve", events[0].Method)
	require.Equal(t, "t1", events[0].TenantID)
	require.NoError(t, events[0].Err)

	// 指派期改投解析器：链式解析每次调用上报
	chain := resolveRedirectChain(AssigneeRedirectResolverFunc(func(in AssigneeRedirectInput) (string, error) {
		if in.Assignee == "u1" {
			return "redirected", nil
		}
		return "", nil
	}), AssigneeRedirectInput{Ctx: context.Background(), TenantID: "t1", NodeID: "n1", Assignee: "u1"})
	require.Equal(t, "redirected", chain)
	events = rec.byKind(service.MetricKindSPICall)
	require.Len(t, events, 3, "chain 两次询问（u1→redirected，再确认 redirected 不变）")
	require.Equal(t, "assignee_redirect_resolver", events[1].Name)
	require.Equal(t, "resolve_redirect", events[1].Method)
	require.Equal(t, "t1", events[1].TenantID)
	require.Equal(t, "n1", events[1].NodeID)
	require.NoError(t, events[1].Err)
}

func TestComponentMetrics_RuleChainExecutor(t *testing.T) {
	rec := &componentMetricRecorder{}
	SetMetricsListener(rec.record)
	defer SetMetricsListener(nil)

	exec := &autoTestExecutor{err: errors.New("executor boom")}
	node := &AutomationCallNode{Config: AutomationCallNodeConfig{TargetId: "target-1"}, Executor: exec}
	ctx := &autoCaptureCtx{}
	meta := types.NewMetadata()
	meta.PutValue("tenant_id", "t1")
	meta.PutValue("instance_id", "i1")
	meta.PutValue("task_id", "tk1")
	node.OnMsg(ctx, types.NewMsg(0, "wf", types.JSON, meta, `{}`))
	require.Error(t, ctx.failure)

	events := rec.byKind(service.MetricKindSPICall)
	require.Len(t, events, 1)
	require.Equal(t, "rule_chain_executor", events[0].Name)
	require.Equal(t, "execute", events[0].Method)
	require.Equal(t, "t1", events[0].TenantID)
	require.Equal(t, "i1", events[0].InstanceID)
	require.Error(t, events[0].Err)
	require.GreaterOrEqual(t, events[0].Duration, time.Duration(0))
}

// autoTestExecutor 最小 RuleChainExecutor 测试实现。
type autoTestExecutor struct{ err error }

func (e *autoTestExecutor) Execute(string, types.RuleMsg) error { return e.err }
func (e *autoTestExecutor) ExecuteAsync(string, types.RuleMsg)  {}
func (e *autoTestExecutor) ExecuteAndCollect(string, types.RuleMsg, time.Duration) (types.RuleMsg, error) {
	return types.RuleMsg{}, e.err
}

type autoCaptureCtx struct {
	types.RuleContext
	failure error
}

func (c *autoCaptureCtx) GetContext() context.Context            { return context.Background() }
func (c *autoCaptureCtx) GetSelfId() string                      { return "auto1" }
func (c *autoCaptureCtx) TellFailure(_ types.RuleMsg, err error) { c.failure = err }
func (c *autoCaptureCtx) TellSuccess(_ types.RuleMsg)            {}
