package spitest_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/service/spitest"
)

// compliantPolicy 满足 FormPolicy 纯函数/错误哨兵等通用契约的测试实现。
type compliantPolicy struct{}

func (compliantPolicy) FilterVariables(_ context.Context, _ service.FormPolicyInput, vars map[string]any) (map[string]any, map[string]service.FieldAccess, error) {
	out := map[string]any{}
	readonly := map[string]service.FieldAccess{}
	for k, v := range vars {
		if strings.HasPrefix(k, "blocked") {
			readonly[k] = service.FieldAccessRead
			continue
		}
		out[k] = v
	}
	return out, readonly, nil
}

func (compliantPolicy) NormalizeStartVariables(_ context.Context, _ service.FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	out := map[string]any{}
	changed := false
	for k, v := range vars {
		if s, ok := v.(string); ok && s == "1" {
			out[k] = float64(1)
			changed = true
			continue
		}
		out[k] = v
	}
	if !changed {
		return vars, false
	}
	return out, true
}

func (compliantPolicy) AllowedActions(_ context.Context, in service.FormPolicyInput) (map[string]bool, error) {
	cfg := in.NodeConfig
	if in.NodeID == "" {
		cfg = in.ProcessConfig
	}
	out := map[string]bool{}
	if cfg == nil {
		return out, nil
	}
	raw, ok := cfg["actionPermissions"]
	if !ok {
		return out, nil
	}
	m, ok := raw.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("actionPermissions has wrong type")
	}
	for k, v := range m {
		if b, ok := v.(bool); ok {
			out[k] = b
		}
	}
	return out, nil
}

func (compliantPolicy) ReadonlyFields(_ context.Context, in service.FormPolicyInput) (map[string]service.FieldAccess, error) {
	if in.NodeConfig == nil {
		return map[string]service.FieldAccess{}, nil
	}
	raw, ok := in.NodeConfig["formPermissions"].(map[string]interface{})
	if !ok {
		return map[string]service.FieldAccess{}, nil
	}
	out := map[string]service.FieldAccess{}
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = service.FieldAccess(s)
		}
	}
	return out, nil
}

func (compliantPolicy) CheckStartAllowed(_ context.Context, in service.StartPolicyInput) error {
	if in.Actor.UserID == "deny" {
		return fmt.Errorf("denied: %w", service.ErrPermissionDenied)
	}
	return nil
}

func (compliantPolicy) DiffVariables(_ context.Context, _ service.FormPolicyInput, prev, cur map[string]any) []service.FieldChange {
	var out []service.FieldChange
	for k, v := range cur {
		if pv, ok := prev[k]; !ok || fmt.Sprint(pv) != fmt.Sprint(v) {
			out = append(out, service.FieldChange{Key: k, OldValue: prev[k], NewValue: v, Access: service.FieldAccessWrite})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func TestRunFormPolicy_Compliant(t *testing.T) {
	changedTrue, changedFalse := true, false
	allowedTrue, allowedFalse := true, false
	diffCount := 1
	cases := []spitest.FormPolicyCase{
		{
			Name:         "filter",
			Input:        service.FormPolicyInput{TenantID: "t1", NodeID: "n1", Action: "approve"},
			Vars:         map[string]any{"a": 1, "blockedFlag": "x"},
			WantFiltered: map[string]any{"a": 1},
			WantReadonly: map[string]service.FieldAccess{"blockedFlag": service.FieldAccessRead},
		},
		{
			Name:           "normalize changed",
			Input:          service.FormPolicyInput{TenantID: "t1", Action: "start"},
			Vars:           map[string]any{"n": "1"},
			WantNormalized: map[string]any{"n": float64(1)},
			WantChanged:    &changedTrue,
		},
		{
			Name:        "normalize unchanged",
			Input:       service.FormPolicyInput{TenantID: "t1", Action: "start"},
			Vars:        map[string]any{"n": 2},
			WantChanged: &changedFalse,
		},
		{
			Name: "allowed actions node",
			Input: service.FormPolicyInput{NodeID: "n1", NodeConfig: map[string]any{
				"actionPermissions": map[string]any{"transfer": true, "return": false, "rejectStrategy": "toStarter"},
			}},
			WantAllowed: map[string]bool{"transfer": true, "return": false},
		},
		{
			Name:           "allowed actions bad type",
			Input:          service.FormPolicyInput{NodeID: "n1", NodeConfig: map[string]any{"actionPermissions": "bad"}},
			WantAllowedErr: true,
		},
		{
			Name: "readonly fields",
			Input: service.FormPolicyInput{NodeID: "n1", Action: "detail", NodeConfig: map[string]any{
				"formPermissions": map[string]any{"f1": "r", "f2": "h"},
			}},
			WantReadonlyFields: map[string]service.FieldAccess{
				"f1": service.FieldAccessRead, "f2": service.FieldAccessHidden,
			},
		},
		{
			Name:             "check start allow",
			StartInput:       &service.StartPolicyInput{Actor: service.Actor{UserID: "u1"}},
			WantStartAllowed: &allowedTrue,
		},
		{
			Name:             "check start deny",
			StartInput:       &service.StartPolicyInput{Actor: service.Actor{UserID: "deny"}},
			WantStartAllowed: &allowedFalse,
		},
		{
			Name:          "diff",
			Input:         service.FormPolicyInput{TenantID: "t1", NodeID: "n1", Action: "detail"},
			Prev:          map[string]any{"a": 1, "b": 2},
			Cur:           map[string]any{"a": 3, "b": 2},
			WantDiffCount: &diffCount,
			WantDiffKeys:  []string{"a"},
		},
	}
	spitest.RunFormPolicy(t, func() service.FormPolicy { return compliantPolicy{} }, cases)
}

// recordingT 收集套件报错，用于验证违约实现会被拦下。
type recordingT struct {
	errors []string
}

func (r *recordingT) Helper() {}
func (r *recordingT) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}
func (r *recordingT) Fatalf(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}

type mutatingBadPolicy struct{ compliantPolicy }

func (mutatingBadPolicy) FilterVariables(ctx context.Context, in service.FormPolicyInput, vars map[string]any) (map[string]any, map[string]service.FieldAccess, error) {
	vars["mutated"] = true
	return vars, nil, nil
}

func (mutatingBadPolicy) NormalizeStartVariables(_ context.Context, _ service.FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	// 返回结果与输入相同却声称 changed=true
	return vars, true
}

func TestRunFormPolicy_DetectsViolations(t *testing.T) {
	rec := &recordingT{}
	spitest.RunFormPolicy(rec, func() service.FormPolicy { return mutatingBadPolicy{} }, []spitest.FormPolicyCase{{
		Name:  "bad",
		Input: service.FormPolicyInput{TenantID: "t1", Action: "approve"},
		Vars:  map[string]any{"a": 1},
	}})
	if len(rec.errors) == 0 {
		t.Fatal("expected violations to be reported")
	}
	joined := strings.Join(rec.errors, "\n")
	if !strings.Contains(joined, "mutated vars") {
		t.Errorf("expected input mutation violation, got: %s", joined)
	}
	if !strings.Contains(joined, "changed=true") {
		t.Errorf("expected changed inconsistency violation, got: %s", joined)
	}
}
