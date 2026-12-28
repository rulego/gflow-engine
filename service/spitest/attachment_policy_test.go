package spitest_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/service/spitest"
	"github.com/rulego/gflow-engine/types/dto"
)

type compliantAttachmentPolicy struct{}

func (compliantAttachmentPolicy) ResolveFieldKey(context.Context, service.FormPolicyInput) string {
	return "attachments"
}

func (compliantAttachmentPolicy) ValidateRefs(_ context.Context, in service.FormPolicyInput, refs []dto.ApprovalAttachment) error {
	for _, ref := range refs {
		if !strings.HasPrefix(ref.Path, in.TenantID+"/") {
			return fmt.Errorf("bad path: %w", service.ErrValidation)
		}
	}
	return nil
}

type mutatingBadAttachmentPolicy struct{ compliantAttachmentPolicy }

func (mutatingBadAttachmentPolicy) ValidateRefs(ctx context.Context, in service.FormPolicyInput, refs []dto.ApprovalAttachment) error {
	if len(refs) > 0 {
		refs[0].Filename = "mutated"
	}
	return nil
}

func TestRunAttachmentPolicy(t *testing.T) {
	allow, deny := true, false
	spitest.RunAttachmentPolicy(t, compliantAttachmentPolicy{}, []spitest.AttachmentPolicyCase{
		{
			Name:      "valid",
			Input:     service.FormPolicyInput{TenantID: "t1"},
			Refs:      []dto.ApprovalAttachment{{Filename: "a.pdf", Path: "t1/a.pdf", Size: 1}},
			WantValid: &allow,
		},
		{
			Name:      "wrong tenant",
			Input:     service.FormPolicyInput{TenantID: "t1"},
			Refs:      []dto.ApprovalAttachment{{Filename: "a.pdf", Path: "t2/a.pdf", Size: 1}},
			WantValid: &deny,
		},
	})

	rec := &recordingT{}
	spitest.RunAttachmentPolicy(rec, mutatingBadAttachmentPolicy{}, []spitest.AttachmentPolicyCase{{
		Name:      "mutates",
		Input:     service.FormPolicyInput{TenantID: "t1"},
		Refs:      []dto.ApprovalAttachment{{Filename: "a.pdf", Path: "t1/a.pdf", Size: 1}},
		WantValid: &allow,
	}})
	if len(rec.errors) == 0 || !strings.Contains(strings.Join(rec.errors, "\n"), "mutated refs input") {
		t.Fatalf("expected mutation violation, got: %v", rec.errors)
	}
}
