package spitest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/dto"
)

// AttachmentPolicyCase 单条附件策略用例；WantValid 为 nil 时仅做通用契约检查。
type AttachmentPolicyCase struct {
	Name      string
	Input     service.FormPolicyInput
	Refs      []dto.ApprovalAttachment
	WantValid *bool // true=必须放行；false=必须拒绝且错误带 ErrValidation
}

// RunAttachmentPolicy 执行 AttachmentPolicy 通用契约检查与用例断言。
func RunAttachmentPolicy(t T, policy service.AttachmentPolicy, cases []AttachmentPolicyCase) {
	t.Helper()
	if policy == nil {
		t.Fatalf("RunAttachmentPolicy: policy is nil")
	}
	ctx := context.Background()
	fieldKey := policy.ResolveFieldKey(ctx, service.FormPolicyInput{})
	if fieldKey == "" {
		t.Errorf("ResolveFieldKey returned empty string, want non-empty (default attachments)")
	}

	runNoPanic(t, "AttachmentPolicy nil refs", func() {
		if err := policy.ValidateRefs(ctx, service.FormPolicyInput{TenantID: "t1"}, nil); err != nil {
			t.Errorf("ValidateRefs(nil) unexpected error: %v", err)
		}
		if err := policy.ValidateRefs(ctx, service.FormPolicyInput{TenantID: "t1"}, []dto.ApprovalAttachment{}); err != nil {
			t.Errorf("ValidateRefs(empty) unexpected error: %v", err)
		}
	})

	for _, c := range cases {
		c := c
		name := c.Name
		if name == "" {
			name = "case"
		}
		refs := append([]dto.ApprovalAttachment(nil), c.Refs...)
		before, _ := json.Marshal(refs)
		runNoPanic(t, name+"/ValidateRefs", func() {
			err := policy.ValidateRefs(ctx, cloneFormInput(c.Input), refs)
			after, _ := json.Marshal(refs)
			if !reflect.DeepEqual(before, after) {
				t.Errorf("%s/ValidateRefs mutated refs input", name)
			}
			if c.WantValid == nil {
				if err != nil && !errors.Is(err, service.ErrValidation) {
					t.Errorf("%s/ValidateRefs rejection error must wrap ErrValidation: %v", name, err)
				}
				return
			}
			if *c.WantValid {
				if err != nil {
					t.Errorf("%s/ValidateRefs expected allow, got error: %v", name, err)
				}
				return
			}
			if err == nil {
				t.Errorf("%s/ValidateRefs expected rejection, got nil", name)
			} else if !errors.Is(err, service.ErrValidation) {
				t.Errorf("%s/ValidateRefs rejection error must wrap ErrValidation: %v", name, err)
			}
		})
	}
}
