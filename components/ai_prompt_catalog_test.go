package components

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAIPromptText(t *testing.T) {
	// 默认/中文/未知语言回落到中文默认文案
	require.Equal(t, "## 表单数据", aiPromptText("", "context.form_data", "## 表单数据"))
	require.Equal(t, "## 表单数据", aiPromptText("zh-CN", "context.form_data", "## 表单数据"))
	require.Equal(t, "## 表单数据", aiPromptText("fr-FR", "context.form_data", "## 表单数据"))
	// 英文语言
	require.Equal(t, "## Form Data", aiPromptText("en", "context.form_data", "## 表单数据"))
	require.Equal(t, "## Form Data", aiPromptText("en-US", "context.form_data", "## 表单数据"))
	// 未登记 key 回落 defaultText；参数按 fmt.Sprintf 填充
	require.Equal(t, "fallback", aiPromptText("en", "missing.key", "fallback"))
	require.Equal(t, "字段 amount 只读", aiPromptText("zh-CN", "k", "字段 %s 只读", "amount"))
	require.Equal(t, "field amount readonly", aiPromptText("en", "missing", "field %s readonly", "amount"))
	// 裁决协议默认逐字等于既有常量，英文含语言无关的裁决标记
	require.Equal(t, aiDecisionProtocol, aiPromptText("", "protocol.decision", "ignored"))
	en := aiPromptText("en", "protocol.decision", "ignored")
	require.Contains(t, en, "AI_DECISION: PASS")
	require.Contains(t, en, "AI_DECISION: REJECT")
	require.Equal(t, AIDecisionPass, ExtractDecision("AI_DECISION: PASS"))
	require.Equal(t, AIDecisionReject, ExtractDecision("AI_DECISION: REJECT"))

	for key, entry := range aiPromptCatalog {
		require.NotEmpty(t, entry.zh, "zh entry %s", key)
		require.NotEmpty(t, entry.en, "en entry %s", key)
	}
}
