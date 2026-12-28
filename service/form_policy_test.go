package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/types/dto"
)

type testFormPolicy struct {
	allowed map[string]bool
}

func (p *testFormPolicy) FilterVariables(_ context.Context, _ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
	return vars, map[string]FieldAccess{"amount": FieldAccessRead}, nil
}
func (p *testFormPolicy) NormalizeStartVariables(_ context.Context, _ FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	return vars, false
}
func (p *testFormPolicy) AllowedActions(_ context.Context, _ FormPolicyInput) (map[string]bool, error) {
	return p.allowed, nil
}
func (p *testFormPolicy) ReadonlyFields(_ context.Context, _ FormPolicyInput) (map[string]FieldAccess, error) {
	return map[string]FieldAccess{}, nil
}
func (p *testFormPolicy) CheckStartAllowed(_ context.Context, _ StartPolicyInput) error { return nil }
func (p *testFormPolicy) DiffVariables(_ context.Context, _ FormPolicyInput, _, _ map[string]any) []FieldChange {
	return nil
}

type testAttachmentPolicy struct{ fieldKey string }

func (p *testAttachmentPolicy) ResolveFieldKey(_ context.Context, _ FormPolicyInput) string {
	return p.fieldKey
}
func (p *testAttachmentPolicy) ValidateRefs(_ context.Context, _ FormPolicyInput, _ []dto.ApprovalAttachment) error {
	return nil
}

func TestNoopFormPolicy(t *testing.T) {
	ctx := context.Background()
	var p NoopFormPolicy
	in := FormPolicyInput{TenantID: "t1", Action: "approve"}
	vars := map[string]any{"amount": 100, "name": "x"}

	filtered, readonly, err := p.FilterVariables(ctx, in, vars)
	require.NoError(t, err)
	require.Equal(t, vars, filtered)
	require.Nil(t, readonly)

	normalized, changed := p.NormalizeStartVariables(ctx, in, vars)
	require.Equal(t, vars, normalized)
	require.False(t, changed)

	actions, err := p.AllowedActions(ctx, in)
	require.NoError(t, err)
	require.Empty(t, actions)

	fields, err := p.ReadonlyFields(ctx, in)
	require.NoError(t, err)
	require.Empty(t, fields)
	require.NoError(t, p.CheckStartAllowed(ctx, StartPolicyInput{}))
	require.Nil(t, p.DiffVariables(ctx, in, vars, vars))
}

func TestNoopAttachmentPolicy(t *testing.T) {
	ctx := context.Background()
	var p NoopAttachmentPolicy
	require.Equal(t, "attachments", p.ResolveFieldKey(ctx, FormPolicyInput{}))
	// 默认实现保留既有引用校验（数量/大小/字段完整/path 租户前缀）
	require.Error(t, p.ValidateRefs(ctx, FormPolicyInput{}, []dto.ApprovalAttachment{{Filename: "a.pdf"}}),
		"缺 path 的引用应被默认校验拒绝")
	in := FormPolicyInput{TenantID: "t1"}
	require.NoError(t, p.ValidateRefs(ctx, in, []dto.ApprovalAttachment{
		{Filename: "a.pdf", Path: "t1/approval/a.pdf", Size: 100},
	}))
}

func TestFormPolicyDefaultsAndInjection(t *testing.T) {
	// 未注入：Noop + compat
	plain, err := NewWorkflowEngineBuilder().SetName("fp-default").Build()
	require.NoError(t, err)
	require.IsType(t, NoopFormPolicy{}, formPolicyOf(plain))
	require.IsType(t, defaultAttachmentPolicy{}, attachmentPolicyOf(plain), "未注入时默认策略按引擎 limits 校验")
	require.Equal(t, FormPolicyModeCompat, formPolicyModeOf(plain))
	require.IsType(t, NoopFormPolicy{}, formPolicyOf(nil))
	require.IsType(t, defaultAttachmentPolicy{}, attachmentPolicyOf(nil))
	require.Equal(t, FormPolicyModeCompat, formPolicyModeOf(nil))

	// 显式注入后可取回
	fp := &testFormPolicy{allowed: map[string]bool{"approve": true}}
	ap := &testAttachmentPolicy{fieldKey: "files"}
	engine, err := NewWorkflowEngineBuilder().
		SetName("fp-injected").
		SetFormPolicy(fp).
		SetAttachmentPolicy(ap).
		SetFormPolicyMode(FormPolicyModeSPI).
		Build()
	require.NoError(t, err)
	require.Same(t, fp, formPolicyOf(engine))
	require.Same(t, ap, attachmentPolicyOf(engine))
	require.Equal(t, FormPolicyModeSPI, formPolicyModeOf(engine))

	impl, ok := engine.(*WorkflowEngineImpl)
	require.True(t, ok)
	require.Same(t, fp, impl.GetFormPolicy())
	require.Same(t, ap, impl.GetAttachmentPolicy())
	require.Equal(t, FormPolicyModeSPI, impl.GetFormPolicyMode())

	allowed, err := fp.AllowedActions(context.Background(), FormPolicyInput{})
	require.NoError(t, err)
	require.True(t, allowed["approve"])
}
