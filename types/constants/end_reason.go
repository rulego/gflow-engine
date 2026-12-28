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

package constants

import "strings"

// end_reason 机器码：语义判定只认这些稳定值，展示详情不参与判定。
const (
	EndReasonCodeRejected       = "rejected"
	EndReasonCodeWithdrawn      = "withdrawn"
	EndReasonCodeRecalled       = "recalled"
	EndReasonCodeReturnedVoid   = "returned_void"
	EndReasonCodeForceCompleted = "force_completed"
	EndReasonCodeTerminated     = "terminated"
	EndReasonCodeDeleted        = "deleted"
)

// EndReasonCodeOf 把 end_reason 归一化为机器码；空值/未知自由文本返回空串。
// 旧中文前缀只作为兼容输入；新格式固定为 "<code>" 或 "<code>: <detail>"（含全角冒号容错）。
func EndReasonCodeOf(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return ""
	}
	// 旧中文前缀（兼容存量）
	switch {
	case strings.HasPrefix(reason, EndReasonPrefixRejected), strings.HasPrefix(reason, "AI拒绝"):
		return EndReasonCodeRejected
	case strings.HasPrefix(reason, EndReasonPrefixWithdrawn):
		return EndReasonCodeWithdrawn
	case strings.HasPrefix(reason, EndReasonPrefixRecall):
		return EndReasonCodeRecalled
	case strings.HasPrefix(reason, EndReasonPrefixReturnedVoid):
		return EndReasonCodeReturnedVoid
	case strings.HasPrefix(reason, EndReasonPrefixForceCompleted):
		return EndReasonCodeForceCompleted
	case strings.HasPrefix(reason, "流程实例被终止"):
		return EndReasonCodeTerminated
	case strings.HasPrefix(reason, "流程实例被删除"):
		return EndReasonCodeDeleted
	}
	// 英文码：精确等于或后跟冒号（半角/全角）；不做无边界前缀匹配
	code := reason
	if i := strings.IndexAny(code, ":："); i >= 0 {
		code = code[:i]
	}
	code = strings.TrimSpace(code)
	if _, ok := knownEndReasonCodes[code]; ok {
		return code
	}
	return ""
}

var knownEndReasonCodes = map[string]struct{}{
	// 实例/任务共用的机器码
	EndReasonCodeRejected: {}, EndReasonCodeWithdrawn: {}, EndReasonCodeRecalled: {},
	EndReasonCodeReturnedVoid: {}, EndReasonCodeForceCompleted: {},
	EndReasonCodeTerminated: {}, EndReasonCodeDeleted: {},
	// 任务层既有英文结果（EndReason/ApprovalResult）
	"approved": {}, "returned": {}, "cc": {}, "claimed_by_other": {},
	"delegated": {}, "resolved": {}, "reassigned": {}, "resubmitted": {},
	"abandoned": {}, "forwarded": {}, "signalled": {}, "timeout_auto_approved": {},
}

// EndReasonLegacyPrefixes 返回某机器码对应的旧中文前缀（供 DAO 查询双读兼容）。
func EndReasonLegacyPrefixes(code string) []string {
	switch code {
	case EndReasonCodeRejected:
		return []string{EndReasonPrefixRejected, "AI拒绝"}
	case EndReasonCodeWithdrawn:
		return []string{EndReasonPrefixWithdrawn}
	case EndReasonCodeRecalled:
		return []string{EndReasonPrefixRecall}
	case EndReasonCodeReturnedVoid:
		return []string{EndReasonPrefixReturnedVoid}
	case EndReasonCodeForceCompleted:
		return []string{EndReasonPrefixForceCompleted}
	case EndReasonCodeTerminated:
		return []string{"流程实例被终止"}
	case EndReasonCodeDeleted:
		return []string{"流程实例被删除"}
	}
	return nil
}
