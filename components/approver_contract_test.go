package components_test

import (
	"context"
	"testing"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/service/spitest"
	"github.com/rulego/gflow-engine/types/enums"
)

// TestBuiltinApproverResolversContract 内置用户型解析器接入 spitest 契约套件。
func TestBuiltinApproverResolversContract(t *testing.T) {
	resolver := components.LookupApproverResolver(enums.CandidateTypeUser)
	if resolver == nil {
		t.Fatal("builtin user resolver not registered")
	}
	spitest.RunApproverResolver(t, resolver, []spitest.ApproverResolverCase{
		{
			Name: "resolve dedup",
			ResolveInput: components.ApproverResolveInput{
				Ctx: context.Background(),
				Cfg: &components.ApproverConfig{Type: string(enums.CandidateTypeUser), UserIds: []string{"u1", "u2", "u1", ""}},
			},
			WantResolve: []string{"u1", "u2"},
		},
	})
}
