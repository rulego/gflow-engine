package components

import (
	"context"
	"testing"

	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/dto"
)

type fakeAttachmentPolicyKey struct {
	key    string
	inputs []service.FormPolicyInput
}

func (f *fakeAttachmentPolicyKey) ResolveFieldKey(_ context.Context, in service.FormPolicyInput) string {
	f.inputs = append(f.inputs, in)
	return f.key
}
func (f *fakeAttachmentPolicyKey) ValidateRefs(context.Context, service.FormPolicyInput, []dto.ApprovalAttachment) error {
	return nil
}

type ruleCtxStub struct{ types.RuleContext }

func (ruleCtxStub) GetContext() context.Context { return context.Background() }

func TestAIAgentAttachmentFieldKeyPolicy(t *testing.T) {
	policy := &fakeAttachmentPolicyKey{key: "files"}
	n := &AIAgentNode{Config: AIAgentNodeConfiguration{AgentID: "a"}, AttachmentPolicy: policy}

	// New() 从注册原型传播 AttachmentPolicy
	inst := n.New().(*AIAgentNode)
	require.Same(t, policy, inst.AttachmentPolicy)

	msg := types.NewMsg(0, "test", types.JSON, types.NewMetadata(), `{}`)
	msg.Metadata.PutValue("tenant_id", "t1")
	require.Equal(t, "files", inst.attachmentFieldKey(ruleCtxStub{}, msg))
	require.Len(t, policy.inputs, 1)
	require.Equal(t, "t1", policy.inputs[0].TenantID)

	// 策略返回空键回落默认 attachments
	empty := &fakeAttachmentPolicyKey{key: "  "}
	inst.AttachmentPolicy = empty
	require.Equal(t, "attachments", inst.attachmentFieldKey(ruleCtxStub{}, msg))

	// 未注入策略默认 attachments
	inst.AttachmentPolicy = nil
	require.Equal(t, "attachments", inst.attachmentFieldKey(ruleCtxStub{}, msg))
}

func TestExtractAttachmentRefsFieldKey(t *testing.T) {
	msg := types.NewMsg(0, "test", types.JSON, types.NewMetadata(), `{}`)
	vars := map[string]interface{}{
		"files": []interface{}{
			map[string]interface{}{"name": "a.pdf", "url": "https://example.com/a.pdf", "path": "t1/a.pdf"},
		},
		"attachments": []interface{}{
			map[string]interface{}{"name": "b.pdf", "url": "https://example.com/b.pdf"},
		},
	}
	refs := extractAttachmentRefs(msg, vars, "files")
	require.Len(t, refs, 1)
	require.Equal(t, "a.pdf", refs[0].Name)

	// 空 fieldKey 退回 attachments
	refs = extractAttachmentRefs(msg, vars, "")
	require.Len(t, refs, 1)
	require.Equal(t, "b.pdf", refs[0].Name)

	// metadata 历史入口优先于变量字段
	msg.Metadata.PutValue("attachments", `[{"name":"m.pdf","url":"https://example.com/m.pdf"}]`)
	refs = extractAttachmentRefs(msg, vars, "files")
	require.Len(t, refs, 1)
	require.Equal(t, "m.pdf", refs[0].Name)
}
