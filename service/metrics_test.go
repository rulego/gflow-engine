package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// metricRecorder 线程安全收集指标样本。
type metricRecorder struct {
	mu     sync.Mutex
	events []MetricEvent
}

func (r *metricRecorder) record(_ context.Context, evt MetricEvent) {
	r.mu.Lock()
	r.events = append(r.events, evt)
	r.mu.Unlock()
}

func (r *metricRecorder) snapshot() []MetricEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]MetricEvent(nil), r.events...)
}

func (r *metricRecorder) byKind(kind MetricKind) []MetricEvent {
	var out []MetricEvent
	for _, evt := range r.snapshot() {
		if evt.Kind == kind {
			out = append(out, evt)
		}
	}
	return out
}

func buildMetricsEngine(t *testing.T, rec *metricRecorder) WorkflowEngine {
	t.Helper()
	eng, err := NewWorkflowEngineBuilder().
		SetName("metrics-test").
		SetMetricsListener(rec.record).
		Build()
	require.NoError(t, err)
	return eng
}

func TestMetrics_DisabledByDefault(t *testing.T) {
	eng, err := NewWorkflowEngineBuilder().SetName("no-metrics").Build()
	require.NoError(t, err)
	assert.Nil(t, metricsListenerOf(eng))
}

func TestBuilder_SetMetricsListener(t *testing.T) {
	rec := &metricRecorder{}
	eng := buildMetricsEngine(t, rec)
	p, ok := eng.(metricsListenerProvider)
	require.True(t, ok, "WorkflowEngineImpl 应满足 metricsListenerProvider")
	assert.NotNil(t, p.GetMetricsListener())
}

func TestMetrics_InstanceTxEvent(t *testing.T) {
	db := newTestDB(t)
	insertTestInstance(t, db, "inst-m1", string(enums.InstanceStatusActive))
	rec := &metricRecorder{}
	s := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(query.Use(db)),
		workflowEngine: buildMetricsEngine(t, rec),
	}

	ran := false
	err := s.withInstanceTx(context.Background(), "inst-m1", func(scope *InstanceScope) error {
		ran = true
		return nil
	})
	require.NoError(t, err)
	require.True(t, ran)

	events := rec.byKind(MetricKindInstanceTx)
	require.Len(t, events, 1)
	evt := events[0]
	assert.Equal(t, "inst-m1", evt.InstanceID)
	assert.Equal(t, "t1", evt.TenantID)
	assert.NoError(t, evt.Err)
	assert.GreaterOrEqual(t, evt.Duration, time.Duration(0))
	assert.GreaterOrEqual(t, evt.Wait, time.Duration(0))
	assert.LessOrEqual(t, evt.Wait, evt.Duration)
}

func TestMetrics_InstanceTxErrorEvent(t *testing.T) {
	db := newTestDB(t)
	rec := &metricRecorder{}
	s := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(query.Use(db)),
		workflowEngine: buildMetricsEngine(t, rec),
	}

	err := s.withInstanceTx(context.Background(), "inst-missing", func(scope *InstanceScope) error { return nil })
	require.ErrorIs(t, err, ErrInstanceNotFound)

	events := rec.byKind(MetricKindInstanceTx)
	require.Len(t, events, 1)
	assert.Equal(t, "inst-missing", events[0].InstanceID)
	assert.Empty(t, events[0].TenantID)
	assert.ErrorIs(t, events[0].Err, ErrInstanceNotFound)
	assert.Zero(t, events[0].Wait)
}

func TestMetrics_ExecGateWaitEvents(t *testing.T) {
	db := newTestDB(t)
	insertTestInstance(t, db, "inst-g1", string(enums.InstanceStatusActive))
	rec := &metricRecorder{}
	s := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(query.Use(db)),
		workflowEngine: buildMetricsEngine(t, rec),
	}

	// normal 外层取闩 + 驱动；reentrant 同 goroutine 嵌套驱动免取
	err := s.withDriveGate(context.Background(), "inst-g1", func(ctx context.Context) error {
		return s.withDriveGate(ctx, "inst-g1", func(ctx context.Context) error { return nil })
	})
	require.NoError(t, err)
	// strict 单次 TryLock 路径
	err = s.withDriveGate(WithStrictDistGate(context.Background()), "inst-g1", func(ctx context.Context) error { return nil })
	require.NoError(t, err)

	events := rec.byKind(MetricKindExecGateWait)
	require.Len(t, events, 3)
	assert.Equal(t, "normal", events[0].Name)
	assert.Equal(t, "inst-g1", events[0].InstanceID)
	assert.NoError(t, events[0].Err)
	assert.Equal(t, "reentrant", events[1].Name)
	assert.Equal(t, "strict", events[2].Name)
	assert.NoError(t, events[2].Err)
}

func TestMetrics_EnginePoolEvents(t *testing.T) {
	rec := &metricRecorder{}
	s := &RuntimeServiceImpl{
		workflowEngine: buildMetricsEngine(t, rec),
		enginePool:     rulego.NewRuleGo(),
	}
	def := `{"ruleChain":{"id":"proc-m","name":"m","root":true},"metadata":{"firstNodeIndex":0,"nodes":[{"id":"end","type":"end","name":"End"}],"connections":[]}}`
	exec, err := s.initExecution("tenant-m", "proc-m", def)
	require.NoError(t, err)
	require.NotNil(t, exec)

	// processDAO 未装配：对账走硬驱逐
	s.reconcileLoadedChain("proc-m")

	events := rec.byKind(MetricKindEnginePool)
	require.Len(t, events, 2)
	assert.Equal(t, "load", events[0].Name)
	assert.Equal(t, "proc-m", events[0].ProcessID)
	assert.Equal(t, "tenant-m", events[0].TenantID)
	assert.NoError(t, events[0].Err)
	assert.GreaterOrEqual(t, events[0].Duration, time.Duration(0))
	assert.Equal(t, "evict", events[1].Name)
	assert.Equal(t, "proc-m", events[1].ProcessID)
}

func TestMetrics_EnginePoolReloadAndError(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rec := &metricRecorder{}
	s := &RuntimeServiceImpl{
		workflowEngine: buildMetricsEngine(t, rec),
		enginePool:     rulego.NewRuleGo(),
		processDAO:     dao.NewProcessDAOWithQuery(q),
	}
	def := `{"ruleChain":{"id":"proc-m2","name":"m2","root":true},"metadata":{"firstNodeIndex":0,"nodes":[{"id":"end","type":"end","name":"End"}],"connections":[]}}`
	_, err := s.initExecution("tenant-m", "proc-m2", def)
	require.NoError(t, err)

	require.NoError(t, q.RawDB().Exec(
		`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"proc-m2", "proc-m2", "m2", 1, def, "active", "tenant-m",
	).Error)
	s.reconcileLoadedChain("proc-m2")

	// 定义读取失败：保留旧链，样本带 Err。
	// 达梦模式共享预建 schema，DROP TABLE wf_process 会毁掉后续测试的表结构，跳过。
	if !testdb.IsDM() {
		require.NoError(t, q.RawDB().Exec("DROP TABLE wf_process").Error)
		s.reconcileLoadedChain("proc-m2")
	}

	events := rec.byKind(MetricKindEnginePool)
	if testdb.IsDM() {
		require.Len(t, events, 2)
	} else {
		require.Len(t, events, 3)
		assert.Equal(t, "reload", events[2].Name)
		assert.Error(t, events[2].Err)
	}
	assert.Equal(t, "load", events[0].Name)
	assert.Equal(t, "reload", events[1].Name)
	assert.NoError(t, events[1].Err)
}

// fakeRuleCtx 只实现 driveFailureLogger 用到的 SetEndFunc / Self，其余方法嵌入接口。
type fakeRuleCtx struct {
	types.RuleContext
	endFunc types.OnEndFunc
	self    types.NodeCtx
}

func (f *fakeRuleCtx) SetEndFunc(fn types.OnEndFunc) types.RuleContext {
	f.endFunc = fn
	return f
}

func (f *fakeRuleCtx) Self() types.NodeCtx { return f.self }

type fakeJoinNodeCtx struct{ types.NodeCtx }

func (fakeJoinNodeCtx) Type() string { return constants.NodeTypeJoin }

func TestMetrics_DriveErrorEvent(t *testing.T) {
	rec := &metricRecorder{}
	s := &RuntimeServiceImpl{workflowEngine: buildMetricsEngine(t, rec)}

	opt := s.driveFailureLogger(context.Background(), "inst-d1", "execute-next")
	rc := &fakeRuleCtx{}
	opt(rc)
	require.NotNil(t, rc.endFunc)
	rc.endFunc(rc, types.RuleMsg{}, errors.New("boom"), "Failure")

	events := rec.byKind(MetricKindDriveError)
	require.Len(t, events, 1)
	assert.Equal(t, "execute-next", events[0].Name)
	assert.Equal(t, "inst-d1", events[0].InstanceID)
	assert.Equal(t, "Failure", events[0].Relation)
	assert.EqualError(t, events[0].Err, "boom")
}

func TestMetrics_DriveErrorSkipsJoinWaitTimeout(t *testing.T) {
	rec := &metricRecorder{}
	s := &RuntimeServiceImpl{workflowEngine: buildMetricsEngine(t, rec)}

	opt := s.driveFailureLogger(context.Background(), "inst-d2", "execute-next")
	rc := &fakeRuleCtx{self: fakeJoinNodeCtx{}}
	opt(rc)
	require.NotNil(t, rc.endFunc)
	rc.endFunc(rc, types.RuleMsg{}, context.DeadlineExceeded, "Failure")

	assert.Empty(t, rec.byKind(MetricKindDriveError))
}

func TestMetrics_ListenerPanicDoesNotBreakFlow(t *testing.T) {
	db := newTestDB(t)
	insertTestInstance(t, db, "inst-p1", string(enums.InstanceStatusActive))
	eng, err := NewWorkflowEngineBuilder().
		SetName("metrics-panic").
		SetMetricsListener(func(context.Context, MetricEvent) { panic("listener boom") }).
		Build()
	require.NoError(t, err)
	s := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(query.Use(db)),
		workflowEngine: eng,
	}

	ran := false
	err = s.withInstanceTx(context.Background(), "inst-p1", func(scope *InstanceScope) error {
		ran = true
		return nil
	})
	require.NoError(t, err)
	assert.True(t, ran, "监听器 panic 不得影响事务执行")
}
