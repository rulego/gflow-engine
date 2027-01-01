package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// TestLimitsConfigBuilding Builder/Config 两种配置入口与默认值、校验。
func TestLimitsConfigBuilding(t *testing.T) {
	require.Equal(t, config.DefaultLimits(), DefaultLimits(), "service.DefaultLimits 委托 config")

	// 默认
	engine, err := NewWorkflowEngineBuilder().SetName("lim-default").Build()
	require.NoError(t, err)
	require.Equal(t, config.DefaultLimits(), limitsOf(engine))
	require.Equal(t, config.DefaultLimits(), engine.(*WorkflowEngineImpl).GetLimits())
	require.Equal(t, config.DefaultLimits(), limitsOf(nil), "无引擎上下文回落默认")

	// Builder.SetLimits 显式设置（零值字段回落默认）
	engine, err = NewWorkflowEngineBuilder().SetName("lim-builder").
		SetLimits(config.Limits{MaxRecallCountPerInstance: 2, MaxSubProcessDepth: 3}).Build()
	require.NoError(t, err)
	got := limitsOf(engine)
	require.Equal(t, 2, got.MaxRecallCountPerInstance)
	require.Equal(t, 3, got.MaxSubProcessDepth)
	require.Equal(t, config.DefaultLimits().NodeRetryMax, got.NodeRetryMax, "未设置字段保持默认")

	// Config.Limits 生效
	engine, err = NewWorkflowEngineBuilder().SetName("lim-config").
		SetConfig(&config.Config{Limits: &config.Limits{MaxActionAttachments: 4}}).Build()
	require.NoError(t, err)
	require.Equal(t, 4, limitsOf(engine).MaxActionAttachments)

	// Builder.SetLimits 优先于 Config.Limits
	engine, err = NewWorkflowEngineBuilder().SetName("lim-priority").
		SetConfig(&config.Config{Limits: &config.Limits{MaxActionAttachments: 4, NodeRetryMax: 2}}).
		SetLimits(config.Limits{MaxActionAttachments: 7}).Build()
	require.NoError(t, err)
	got = limitsOf(engine)
	require.Equal(t, 7, got.MaxActionAttachments, "SetLimits 优先")
	require.Equal(t, config.DefaultLimits().NodeRetryMax, got.NodeRetryMax, "未在 SetLimits 给出的字段以 SetLimits 整份为准")

	// 负数配置在 Build 拒绝
	_, err = NewWorkflowEngineBuilder().SetName("lim-neg").SetLimits(config.Limits{NodeRetryMax: -1}).Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid limits config")

	_, err = NewWorkflowEngineBuilder().SetName("lim-neg-cfg").
		SetConfig(&config.Config{Limits: &config.Limits{MaxRecallCountPerInstance: -3}}).Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid limits config")
}

type limitedRecallEngine struct {
	*recallEngineDouble
	limits config.Limits
}

func (e *limitedRecallEngine) GetLimits() config.Limits { return e.limits }

// TestCustomLimitsRecallMax 自定义收回次数上限生效：默认 20 下可收回，上限 2 时拒绝。
func TestCustomLimitsRecallMax(t *testing.T) {
	q := secFixDB(t)
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "jia", TenantID: "t1", UserName: "甲"})
	def := recallDefinition(true,
		[]string{recallNode("a", "userTask"), recallNode("b", "userTask")},
		[]string{recallConn("a", "b")})
	recallSeedInstance(t, q, "inst-lim-recall", string(enums.InstanceStatusActive))
	counted := `{"_recallCount":2}`
	_, err := q.WfInstance.WithContext(ctx).Where(q.WfInstance.ID.Eq("inst-lim-recall")).
		UpdateSimple(q.WfInstance.Variables.Value(counted))
	require.NoError(t, err)
	base := time.Now().Add(-time.Hour)
	recallSeedTask(t, q, "t-lim-a", "inst-lim-recall", "a", constants.TaskTypeUserTask,
		string(enums.TaskStatusCompleted), "jia", base, base.Add(time.Minute), `{"approved":true}`)
	recallSeedTask(t, q, "t-lim-b", "inst-lim-recall", "b", constants.TaskTypeUserTask,
		string(enums.TaskStatusActive), "yi", base.Add(2*time.Minute), time.Time{}, "")

	svc, eng := newRecallSvc(q, def, nil)
	svc.workflowEngine = &limitedRecallEngine{recallEngineDouble: eng, limits: config.Limits{MaxRecallCountPerInstance: 2}}
	err = svc.Recall(ctx, Actor{UserID: "jia", TenantID: "t1"}, "inst-lim-recall", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "上限（2 次）")
}

// TestCustomLimitsSubProcessDepth 自定义子流程深度上限 2：三层祖先链拒绝，两层放行。
func TestCustomLimitsSubProcessDepth(t *testing.T) {
	q := secFixDB(t)
	now := time.Now()
	for _, in := range []*model.WfInstance{
		{ID: "d3", ProcessID: "p3", Name: "d3", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
		{ID: "d2", ProcessID: "p2", Name: "d2", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
		{ID: "d1", ProcessID: "p1", Name: "d1", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
	} {
		require.NoError(t, q.WfInstance.Create(in))
	}
	_, err := q.WfInstance.WithContext(context.Background()).Where(q.WfInstance.ID.Eq("d1")).
		UpdateSimple(q.WfInstance.ParentID.Value("d2"))
	require.NoError(t, err)
	_, err = q.WfInstance.WithContext(context.Background()).Where(q.WfInstance.ID.Eq("d2")).
		UpdateSimple(q.WfInstance.ParentID.Value("d3"))
	require.NoError(t, err)

	eng, err := NewWorkflowEngineBuilder().SetName("lim-depth").
		SetLimits(config.Limits{MaxSubProcessDepth: 2}).Build()
	require.NoError(t, err)
	s := &RuntimeServiceImpl{
		workflowEngine: eng,
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
	}
	err = s.checkSubProcessDepth(context.Background(), "d1", "child-def")
	require.Error(t, err)
	require.Contains(t, err.Error(), "上限 2")

	// 两层：d1 -> d2，深度 2 不超限
	_, err = q.WfInstance.WithContext(context.Background()).Where(q.WfInstance.ID.Eq("d2")).
		UpdateSimple(q.WfInstance.ParentID.Value(""))
	require.NoError(t, err)
	require.NoError(t, s.checkSubProcessDepth(context.Background(), "d1", "child-def"))
}

// 环状递归检测：A→B→A（要启动的流程已出现在祖先链）与自环 A→A 都必须在启动前拒绝，
// 否则子流程会无限递归创建实例。
func TestCheckSubProcessDepth_CycleDetected(t *testing.T) {
	q := secFixDB(t)
	now := time.Now()
	for _, in := range []*model.WfInstance{
		// a 的流程定义是 def-b，它的父实例 b 的流程定义是 def-a
		{ID: "cyc-a", ProcessID: "def-b", Name: "a", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
		{ID: "cyc-b", ProcessID: "def-a", Name: "b", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
		// 自环：实例流程定义就是 def-self
		{ID: "cyc-self", ProcessID: "def-self", Name: "self", Status: string(enums.InstanceStatusActive), TenantID: "t1", CreatedBy: "u", StartUserID: "u", CreatedAt: now},
	} {
		require.NoError(t, q.WfInstance.Create(in))
	}
	_, err := q.WfInstance.WithContext(context.Background()).Where(q.WfInstance.ID.Eq("cyc-a")).
		UpdateSimple(q.WfInstance.ParentID.Value("cyc-b"))
	require.NoError(t, err)

	s := &RuntimeServiceImpl{instanceDAO: dao.NewInstanceDAOWithQuery(q)}

	// A→B→A：b（在 a 的祖先链上）就是 def-a → 拒绝
	err = s.checkSubProcessDepth(context.Background(), "cyc-a", "def-a")
	require.Error(t, err)
	require.Contains(t, err.Error(), "递归环")
	require.Contains(t, err.Error(), "def-a")

	// 自环 A→A：实例自身的流程定义就是 def-self → 拒绝
	err = s.checkSubProcessDepth(context.Background(), "cyc-self", "def-self")
	require.Error(t, err)
	require.Contains(t, err.Error(), "递归环")

	// 对照：不在祖先链中的新流程定义放行
	require.NoError(t, s.checkSubProcessDepth(context.Background(), "cyc-a", "def-other"))
}

// TestCustomLimitsAttachmentRefs 自定义附件数量/大小上限生效并复用默认校验逻辑。
func TestCustomLimitsAttachmentRefs(t *testing.T) {
	limits := config.Limits{MaxActionAttachments: 1, MaxAttachmentBytes: 100}
	ok := []dto.ApprovalAttachment{{Filename: "a.pdf", Path: "t1/a.pdf", Size: 50}}
	require.NoError(t, validateDefaultAttachmentRefs("t1", ok, limits))
	tooMany := append(ok, dto.ApprovalAttachment{Filename: "b.pdf", Path: "t1/b.pdf", Size: 50})
	err := validateDefaultAttachmentRefs("t1", tooMany, limits)
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceed limit 1")
	tooBig := []dto.ApprovalAttachment{{Filename: "a.pdf", Path: "t1/a.pdf", Size: 101}}
	err = validateDefaultAttachmentRefs("t1", tooBig, limits)
	require.Error(t, err)
	require.Contains(t, err.Error(), "out of range")
}

// TestCustomLimitsFormSnapshotMaxBytes 更小的快照上限跳过修改标记；上限放宽后正常标记。
func TestCustomLimitsFormSnapshotMaxBytes(t *testing.T) {
	base := time.Date(2026, 10, 23, 9, 0, 0, 0, time.Local)
	startRow := snapTask("t-start-lim", base.Add(5*time.Minute), `{"amount":2000}`, base)
	startRow.TaskType = constants.TaskTypeStartTask
	tasks := []*model.WfTask{
		startRow,
		snapTask("t1-lim", base.Add(10*time.Minute), `{"amount":3000}`, base),
	}
	approvals := []dto.ExecutionInfo{{TaskID: "t-start-lim"}, {TaskID: "t1-lim"}}

	// 上限 5 字节：全部快照超限退出比对链，不标记
	markFormModifiedWithLimit(tasks, approvals, nil, nil, 5)
	require.False(t, approvals[1].FormModified)
	require.Equal(t, 0, approvals[1].FormChangedCount)

	// 放宽后恢复标记
	approvals2 := []dto.ExecutionInfo{{TaskID: "t-start-lim"}, {TaskID: "t1-lim"}}
	markFormModifiedWithLimit(tasks, approvals2, nil, nil, config.DefaultLimits().FormSnapshotMaxBytes)
	require.True(t, approvals2[1].FormModified)
	require.Equal(t, 1, approvals2[1].FormChangedCount)
}

// TestFormStatisticsLimits 统计服务构造时限制值注入（默认/自定义均保留在服务上）。
func TestFormStatisticsLimits(t *testing.T) {
	q := secFixDB(t)
	def := NewFormStatisticsService(q).(*formStatisticsServiceImpl)
	require.Equal(t, config.DefaultLimits().FormStatsMaxInstances, def.limits.FormStatsMaxInstances)
	custom := NewFormStatisticsServiceWithClockAndLimits(q, nil, config.Limits{FormStatsMaxInstances: 123}).(*formStatisticsServiceImpl)
	require.EqualValues(t, 123, custom.limits.FormStatsMaxInstances)
}
