package spitest

import (
	"github.com/rulego/gflow-engine/components"
)

// ApproverResolverCase 单条审批人解析策略用例。
type ApproverResolverCase struct {
	Name string

	ResolveInput       components.ApproverResolveInput
	Vars               map[string]any
	WantResolve        []string
	WantResolveErr     bool
	WantResolveSkipped bool // 只做 no-panic 检查（如依赖 Expression 的回调场景）

	ValidateCfg        *components.ApproverConfig
	WantValidateIssues bool // true=期望返回非空问题列表，false=期望通过（空）
	CheckValidate      bool

	PoolCfg            *components.ApproverConfig
	CheckPool          bool
	WantPoolCandidates []components.PoolCandidateGroup
}

// RunApproverResolver 对 ApproverResolver 实现执行通用契约检查与用例断言。
func RunApproverResolver(t T, resolver components.ApproverResolver, cases []ApproverResolverCase) {
	t.Helper()
	if resolver == nil {
		t.Fatalf("RunApproverResolver: resolver is nil")
	}
	runNoPanic(t, "ApproverResolver empty cfg", func() {
		// 空配置不得 panic；返回问题列表与否由实现决定
		_ = resolver.Validate(&components.ApproverConfig{})
		_ = resolver.PoolCandidates(&components.ApproverConfig{})
	})
	for _, c := range cases {
		c := c
		name := c.Name
		if name == "" {
			name = "case"
		}
		if !c.WantResolveSkipped {
			in := c.ResolveInput
			vars := cloneAnyMap(c.Vars)
			if vars != nil {
				in.Vars = vars
			}
			snapVars := cloneAnyMap(in.Vars)
			runNoPanic(t, name+"/Resolve", func() {
				got, err := resolver.Resolve(in)
				if !mapsEquivalent(in.Vars, snapVars) {
					t.Errorf("%s/Resolve mutated Vars input", name)
				}
				if c.WantResolveErr {
					if err == nil {
						t.Errorf("%s/Resolve expected error, got nil (result=%v)", name, got)
					}
					return
				}
				if err != nil {
					t.Errorf("%s/Resolve unexpected error: %v", name, err)
					return
				}
				if !stringSetsEqual(got, c.WantResolve) {
					t.Errorf("%s/Resolve = %v, want %v", name, got, c.WantResolve)
				}
			})
		}
		if c.CheckValidate {
			runNoPanic(t, name+"/Validate", func() {
				issues := resolver.Validate(c.ValidateCfg)
				if c.WantValidateIssues && len(issues) == 0 {
					t.Errorf("%s/Validate expected issues, got none", name)
				}
				if !c.WantValidateIssues && len(issues) != 0 {
					t.Errorf("%s/Validate unexpected issues: %v", name, issues)
				}
			})
		}
		if c.CheckPool {
			runNoPanic(t, name+"/PoolCandidates", func() {
				got := resolver.PoolCandidates(c.PoolCfg)
				for _, g := range got {
					for _, id := range g.IDs {
						if id == "" {
							t.Errorf("%s/PoolCandidates returned empty id in group %q", name, g.EntityType)
						}
					}
				}
				if c.WantPoolCandidates != nil && !poolGroupsEqual(got, c.WantPoolCandidates) {
					t.Errorf("%s/PoolCandidates = %+v, want %+v", name, got, c.WantPoolCandidates)
				}
			})
		}
	}
}

func poolGroupsEqual(a, b []components.PoolCandidateGroup) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].EntityType != b[i].EntityType || !stringSetsEqual(a[i].IDs, b[i].IDs) {
			return false
		}
	}
	return true
}
