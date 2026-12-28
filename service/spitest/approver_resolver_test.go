package spitest_test

import (
	"context"
	"strings"
	"testing"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/service/spitest"
)

type testApproverResolver struct{}

func (testApproverResolver) Resolve(in components.ApproverResolveInput) ([]string, error) {
	if in.Cfg == nil {
		return nil, nil
	}
	return append([]string(nil), in.Cfg.UserIds...), nil
}
func (testApproverResolver) Validate(cfg *components.ApproverConfig) []string {
	if cfg == nil || len(cfg.UserIds) == 0 {
		return []string{"userIds is empty"}
	}
	return nil
}
func (testApproverResolver) PoolCandidates(cfg *components.ApproverConfig) []components.PoolCandidateGroup {
	if cfg == nil {
		return nil
	}
	return []components.PoolCandidateGroup{{EntityType: "person", IDs: cfg.UserIds}}
}

func TestRunApproverResolver(t *testing.T) {
	spitest.RunApproverResolver(t, testApproverResolver{}, []spitest.ApproverResolverCase{
		{
			Name:         "resolve ok",
			ResolveInput: components.ApproverResolveInput{Ctx: context.Background(), Cfg: &components.ApproverConfig{UserIds: []string{"u1", "u2"}}},
			WantResolve:  []string{"u1", "u2"},
		},
		{
			Name:               "validate empty",
			CheckValidate:      true,
			ValidateCfg:        &components.ApproverConfig{},
			WantValidateIssues: true,
		},
		{
			Name:          "validate ok",
			CheckValidate: true,
			ValidateCfg:   &components.ApproverConfig{UserIds: []string{"u1"}},
		},
		{
			Name:      "pool",
			CheckPool: true,
			PoolCfg:   &components.ApproverConfig{UserIds: []string{"u1"}},
			WantPoolCandidates: []components.PoolCandidateGroup{
				{EntityType: "person", IDs: []string{"u1"}},
			},
		},
	})
}

type emptyIDResolver struct{}

func (emptyIDResolver) Resolve(components.ApproverResolveInput) ([]string, error) { return nil, nil }
func (emptyIDResolver) Validate(*components.ApproverConfig) []string              { return nil }
func (emptyIDResolver) PoolCandidates(*components.ApproverConfig) []components.PoolCandidateGroup {
	return []components.PoolCandidateGroup{{EntityType: "person", IDs: []string{"u1", ""}}}
}

func TestRunApproverResolver_DetectsEmptyPoolID(t *testing.T) {
	rec := &recordingT{}
	spitest.RunApproverResolver(rec, emptyIDResolver{}, []spitest.ApproverResolverCase{{
		Name:      "pool",
		CheckPool: true,
		PoolCfg:   &components.ApproverConfig{},
	}})
	if len(rec.errors) == 0 || !strings.Contains(strings.Join(rec.errors, "\n"), "empty id") {
		t.Fatalf("expected empty id violation, got: %v", rec.errors)
	}
}
