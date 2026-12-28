/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package components

import (
	"fmt"
	"strings"
)

// aiPromptEntry 单条提示词/兜底文案的中英文对照。
type aiPromptEntry struct {
	zh, en string
}

// aiPromptCatalog AI 节点提示词与兜底文案目录。默认语言（空/zh-*）输出与改造前
// 中文逐字一致；英文只影响提示词与兜底待办文案，裁决标记 AI_DECISION: PASS/REJECT
// 保持语言无关。
var aiPromptCatalog = map[string]aiPromptEntry{
	"protocol.decision": {
		zh: aiDecisionProtocol,
		en: "[Workflow Decision] This call comes from an approval workflow. After completing your analysis, you must output a decision marker on its own final line using the exact format AI_DECISION: PASS or AI_DECISION: REJECT (PASS=approve and continue, REJECT=reject). The marker must occupy its own line; keep the rest of your output in your original format.",
	},

	"context.form_data":      {zh: "## 表单数据", en: "## Form Data"},
	"context.attachments":    {zh: "## 附件", en: "## Attachments"},
	"context.process_info":   {zh: "## 流程信息", en: "## Process Information"},
	"context.prev_comments":  {zh: "## 前序审批意见", en: "## Previous Approval Comments"},
	"context.initiator":      {zh: "## 发起人", en: "## Initiator"},
	"context.document_title": {zh: "## 文档：", en: "## Document: "},
	"content.placeholder":    {zh: "请处理", en: "Please process"},

	"attachment.image_attached":       {zh: "（已附图）", en: " (image attached)"},
	"attachment.doc_summary_attached": {zh: "（已附文本摘要）", en: " (text summary attached)"},

	"fallback.raw.truncated_suffix": {zh: "...(截断)", en: "...(truncated)"},
	"fallback.unresolved.title":     {zh: "AI智能体未判定", en: "AI Agent Could Not Decide"},
	"fallback.unresolved.desc": {
		zh: "智能体未按判定协议输出明确标记（AI_DECISION: PASS/REJECT）。AI 原始输出：\n%s\n\n请人工判定本节点：同意则流程继续；拒绝将按拒绝策略处理。",
		en: "The agent did not output an explicit AI_DECISION: PASS/REJECT marker as required. Raw AI output:\n%s\n\nPlease review this step manually: approve to continue the workflow; reject to apply the rejection strategy.",
	},
	"fallback.failure.title": {zh: "AI智能体调用失败", en: "AI Agent Call Failed"},
	"fallback.failure.desc": {
		zh: "智能体调用失败: %v\n\n请人工处理本节点：同意则流程继续；拒绝将按拒绝策略处理。",
		en: "Agent call failed: %v\n\nPlease review this step manually: approve to continue the workflow; reject to apply the rejection strategy.",
	},
}

// normalizeAIPromptLanguage 归一语言取值：""/zh* -> zh，en* -> en，其余返回空串（回落默认中文）。
func normalizeAIPromptLanguage(language string) string {
	l := strings.ToLower(strings.TrimSpace(language))
	switch {
	case l == "" || strings.HasPrefix(l, "zh"):
		return "zh"
	case strings.HasPrefix(l, "en"):
		return "en"
	}
	return ""
}

// aiPromptText 按语言取提示词/兜底文案，未配置语言默认 zh-CN；未知语言回落 defaultText（中文）。
func aiPromptText(language, key, defaultText string, args ...any) string {
	text := defaultText
	if entry, ok := aiPromptCatalog[key]; ok {
		switch normalizeAIPromptLanguage(language) {
		case "en":
			if entry.en != "" {
				text = entry.en
			}
		case "zh":
			if entry.zh != "" {
				text = entry.zh
			}
		}
	}
	if len(args) == 0 {
		return text
	}
	return fmt.Sprintf(text, args...)
}
