package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/types/dto"
)

// stubEngineForAttachment 只实现附件策略与 limits 两个可选 getter，用于验证
// 未注入宿主策略时的默认回落路径。
type stubEngineForAttachment struct {
	WorkflowEngine
	ap     AttachmentPolicy
	limits config.Limits
}

func (s *stubEngineForAttachment) GetAttachmentPolicy() AttachmentPolicy { return s.ap }
func (s *stubEngineForAttachment) GetLimits() config.Limits              { return s.limits }

type customAttachmentPolicy struct{}

func (customAttachmentPolicy) ResolveFieldKey(context.Context, FormPolicyInput) string {
	return "attachments"
}
func (customAttachmentPolicy) ValidateRefs(context.Context, FormPolicyInput, []dto.ApprovalAttachment) error {
	return nil
}

// 未注入宿主策略时引擎会返回 NoopAttachmentPolicy 占位，不能被误判为已注入；
// 默认校验必须按引擎配置的 limits 执行，而不是 Noop 写死的 DefaultLimits。
func TestAttachmentPolicyFallsBackToEngineLimits(t *testing.T) {
	engine := &stubEngineForAttachment{
		ap:     NoopAttachmentPolicy{},
		limits: config.Limits{MaxActionAttachments: 1},
	}
	assert.False(t, hasInjectedAttachmentPolicy(engine))
	engine.ap = &NoopAttachmentPolicy{}
	assert.False(t, hasInjectedAttachmentPolicy(engine), "指针形态 Noop 也视为未注入")

	refs := []dto.ApprovalAttachment{
		{Filename: "a.txt", Size: 10, Path: "t1/a.txt"},
		{Filename: "b.txt", Size: 10, Path: "t1/b.txt"},
	}
	err := attachmentPolicyOf(engine).ValidateRefs(context.Background(), FormPolicyInput{TenantID: "t1"}, refs)
	require.Error(t, err, "默认策略必须按引擎配置的附件数量上限校验")
	assert.Contains(t, err.Error(), "exceed limit 1")

	// 真注入了自定义策略时原样使用
	engine.ap = customAttachmentPolicy{}
	assert.True(t, hasInjectedAttachmentPolicy(engine))
	require.NoError(t, attachmentPolicyOf(engine).ValidateRefs(context.Background(), FormPolicyInput{TenantID: "t1"}, refs))
}
