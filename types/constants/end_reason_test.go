package constants

import "testing"

func TestEndReasonCodeOf(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   string
	}{
		// 旧中文前缀
		{"legacy rejected", "审批拒绝：终止流程", EndReasonCodeRejected},
		{"legacy ai rejected", "AI拒绝：终止流程", EndReasonCodeRejected},
		{"legacy withdrawn", "申请人撤回：放弃修改", EndReasonCodeWithdrawn},
		{"legacy recalled", "审批人收回，重新待审", EndReasonCodeRecalled},
		{"legacy returned void", "审批退回作废：approved", EndReasonCodeReturnedVoid},
		{"legacy force completed", "强制完成作废", EndReasonCodeForceCompleted},
		{"legacy terminated", "流程实例被终止", EndReasonCodeTerminated},
		{"legacy deleted", "流程实例被删除", EndReasonCodeDeleted},

		// 新格式：精确与冒号前缀
		{"code rejected", "rejected", EndReasonCodeRejected},
		{"code rejected detail", "rejected: 驳回", EndReasonCodeRejected},
		{"code rejected fullwidth", "rejected：驳回", EndReasonCodeRejected},
		{"code returned void", "returned_void: approved", EndReasonCodeReturnedVoid},
		{"code withdrawn", "withdrawn", EndReasonCodeWithdrawn},

		// 任务既有英文值
		{"approved", "approved", "approved"},
		{"returned detail", "returned: 原因", "returned"},
		{"cc", "cc", "cc"},
		{"resolved", "resolved", "resolved"},
		{"signalled", "signalled", "signalled"},
		{"timeout auto approved", "timeout_auto_approved", "timeout_auto_approved"},

		// 边界与自由文本
		{"returned_void not returned", "returned_void", EndReasonCodeReturnedVoid},
		{"process execution failed", "Process execution failed", ""},
		{"threshold free text", "terminated by countersign threshold reached", ""},
		{"cancelled sibling", "cancelled by sibling completion", ""},
		{"empty", "", ""},
		{"blank", "   ", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := EndReasonCodeOf(tc.reason); got != tc.want {
				t.Fatalf("EndReasonCodeOf(%q) = %q, want %q", tc.reason, got, tc.want)
			}
		})
	}
}

func TestEndReasonLegacyPrefixes(t *testing.T) {
	if got := EndReasonLegacyPrefixes(EndReasonCodeRejected); len(got) != 2 || got[0] != EndReasonPrefixRejected || got[1] != "AI拒绝" {
		t.Fatalf("rejected legacy prefixes = %v", got)
	}
	if got := EndReasonLegacyPrefixes(EndReasonCodeReturnedVoid); len(got) != 1 || got[0] != EndReasonPrefixReturnedVoid {
		t.Fatalf("returned_void legacy prefixes = %v", got)
	}
	if got := EndReasonLegacyPrefixes("unknown"); got != nil {
		t.Fatalf("unknown legacy prefixes = %v, want nil", got)
	}
}
