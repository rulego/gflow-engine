package spitest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"github.com/rulego/gflow-engine/service"
)

// FormPolicyCase 单条策略用例：Input 描述调用快照，Vars 为待过滤/归一变量；
// Want* 字段为 nil 时跳过对应断言（要断言空 map 请传非 nil 空字面量）。
type FormPolicyCase struct {
	Name  string
	Input service.FormPolicyInput
	Vars  map[string]any

	WantFiltered       map[string]any
	WantReadonly       map[string]service.FieldAccess
	WantFilterErr      bool
	WantNormalized     map[string]any
	WantChanged        *bool
	WantAllowed        map[string]bool
	WantAllowedErr     bool
	WantReadonlyFields map[string]service.FieldAccess
	StartInput         *service.StartPolicyInput
	WantStartAllowed   *bool
	Prev, Cur          map[string]any
	WantDiffCount      *int
	WantDiffKeys       []string
}

// RunFormPolicy 执行 FormPolicy 通用契约检查与用例期望断言。
func RunFormPolicy(t T, newPolicy func() service.FormPolicy, cases []FormPolicyCase) {
	t.Helper()
	if newPolicy == nil {
		t.Fatalf("RunFormPolicy: newPolicy factory is nil")
	}
	policy := newPolicy()
	if policy == nil {
		t.Fatalf("RunFormPolicy: factory returned nil")
	}
	ctx := context.Background()

	// 通用边界：nil/空输入不得 panic
	runNoPanic(t, "FormPolicy empty/nil inputs", func() {
		if _, _, err := policy.FilterVariables(ctx, service.FormPolicyInput{}, nil); err != nil {
			t.Errorf("FilterVariables(empty,nil) unexpected error: %v", err)
		}
		if normalized, changed := policy.NormalizeStartVariables(ctx, service.FormPolicyInput{}, nil); changed && len(normalized) != 0 {
			t.Errorf("NormalizeStartVariables(empty,nil) changed=true with result %v", normalized)
		}
		if _, err := policy.AllowedActions(ctx, service.FormPolicyInput{}); err != nil {
			t.Errorf("AllowedActions(empty) unexpected error: %v", err)
		}
		if fields, err := policy.ReadonlyFields(ctx, service.FormPolicyInput{}); err != nil {
			t.Errorf("ReadonlyFields(empty) unexpected error: %v", err)
		} else {
			for k, v := range fields {
				checkFieldAccess(t, "ReadonlyFields(empty) key "+k, v)
			}
		}
		if err := policy.CheckStartAllowed(ctx, service.StartPolicyInput{}); err != nil {
			t.Errorf("CheckStartAllowed(empty) unexpected error: %v", err)
		}
		same := map[string]any{"a": 1}
		if changes := policy.DiffVariables(ctx, service.FormPolicyInput{}, same, map[string]any{"a": 1}); len(changes) != 0 {
			t.Errorf("DiffVariables identical input returned %d changes, want 0", len(changes))
		}
	})

	for _, c := range cases {
		c := c
		name := c.Name
		if name == "" {
			name = "case"
		}
		t.Helper()

		// FilterVariables
		{
			in := cloneFormInput(c.Input)
			vars := cloneAnyMap(c.Vars)
			snapIn := cloneFormInput(in)
			snapVars := cloneAnyMap(vars)
			runNoPanic(t, name+"/FilterVariables", func() {
				filtered, readonly, err := policy.FilterVariables(ctx, in, vars)
				checkInputUnchanged(t, name+"/FilterVariables", in, snapIn, vars, snapVars)
				if c.WantFilterErr {
					if err == nil {
						t.Errorf("%s/FilterVariables: expected error, got nil", name)
					}
					return
				}
				if err != nil {
					t.Errorf("%s/FilterVariables: unexpected error: %v", name, err)
					return
				}
				// filtered 必须是输入键的子集（子表可按列剔除，值允许被裁剪）
				for k := range filtered {
					if _, ok := snapVars[k]; !ok {
						t.Errorf("%s/FilterVariables: result contains unknown key %q", name, k)
					}
				}
				for k, v := range readonly {
					checkFieldAccess(t, name+"/FilterVariables readonly "+k, v)
				}
				if c.WantFiltered != nil && !mapsEquivalent(filtered, c.WantFiltered) {
					t.Errorf("%s/FilterVariables = %v, want %v", name, filtered, c.WantFiltered)
				}
				if c.WantReadonly != nil && !accessMapsEqual(readonly, c.WantReadonly) {
					t.Errorf("%s/FilterVariables readonly = %v, want %v", name, readonly, c.WantReadonly)
				}
			})
		}

		// NormalizeStartVariables
		{
			in := cloneFormInput(c.Input)
			vars := cloneAnyMap(c.Vars)
			snapIn := cloneFormInput(in)
			snapVars := cloneAnyMap(vars)
			runNoPanic(t, name+"/NormalizeStartVariables", func() {
				normalized, changed := policy.NormalizeStartVariables(ctx, in, vars)
				checkInputUnchanged(t, name+"/NormalizeStartVariables", in, snapIn, vars, snapVars)
				same := mapsEquivalent(normalized, snapVars)
				if same && changed {
					t.Errorf("%s/NormalizeStartVariables: result equals input but changed=true", name)
				}
				if !same && !changed {
					t.Errorf("%s/NormalizeStartVariables: result differs from input but changed=false", name)
				}
				if c.WantChanged != nil && changed != *c.WantChanged {
					t.Errorf("%s/NormalizeStartVariables changed=%v, want %v", name, changed, *c.WantChanged)
				}
				if c.WantNormalized != nil && !mapsEquivalent(normalized, c.WantNormalized) {
					t.Errorf("%s/NormalizeStartVariables = %v, want %v", name, normalized, c.WantNormalized)
				}
			})
		}

		// AllowedActions
		{
			in := cloneFormInput(c.Input)
			snapIn := cloneFormInput(in)
			runNoPanic(t, name+"/AllowedActions", func() {
				allowed, err := policy.AllowedActions(ctx, in)
				checkInputUnchanged(t, name+"/AllowedActions", in, snapIn, nil, nil)
				if c.WantAllowedErr {
					if err == nil {
						t.Errorf("%s/AllowedActions: expected error, got nil", name)
					}
					return
				}
				if err != nil {
					t.Errorf("%s/AllowedActions: unexpected error: %v", name, err)
					return
				}
				if c.WantAllowed != nil {
					if !boolMapsEqual(allowed, c.WantAllowed) {
						t.Errorf("%s/AllowedActions = %v, want %v", name, allowed, c.WantAllowed)
					}
					return
				}
				// 未配置 actionPermissions 时不得补默认值
				if !hasActionPermissionsConfig(in) && len(allowed) != 0 {
					t.Errorf("%s/AllowedActions: no actionPermissions configured but got %v", name, allowed)
				}
			})
		}

		// ReadonlyFields
		{
			in := cloneFormInput(c.Input)
			snapIn := cloneFormInput(in)
			runNoPanic(t, name+"/ReadonlyFields", func() {
				fields, err := policy.ReadonlyFields(ctx, in)
				checkInputUnchanged(t, name+"/ReadonlyFields", in, snapIn, nil, nil)
				if err != nil {
					t.Errorf("%s/ReadonlyFields: unexpected error: %v", name, err)
					return
				}
				for k, v := range fields {
					checkFieldAccess(t, name+"/ReadonlyFields key "+k, v)
				}
				if c.WantReadonlyFields != nil && !accessMapsEqual(fields, c.WantReadonlyFields) {
					t.Errorf("%s/ReadonlyFields = %v, want %v", name, fields, c.WantReadonlyFields)
				}
			})
		}

		// CheckStartAllowed
		if c.WantStartAllowed != nil {
			startIn := cloneStartInput(c.StartInput)
			if startIn == nil {
				startIn = &service.StartPolicyInput{
					TenantID:      c.Input.TenantID,
					Actor:         c.Input.Actor,
					ProcessID:     c.Input.ProcessID,
					ProcessConfig: cloneAnyMap(c.Input.ProcessConfig),
					Variables:     cloneAnyMap(c.Input.Variables),
				}
			}
			runNoPanic(t, name+"/CheckStartAllowed", func() {
				err := policy.CheckStartAllowed(ctx, *startIn)
				allowed := err == nil
				if allowed != *c.WantStartAllowed {
					t.Errorf("%s/CheckStartAllowed allowed=%v, want %v (err=%v)", name, allowed, *c.WantStartAllowed, err)
				}
				if err != nil && !errors.Is(err, service.ErrPermissionDenied) && !errors.Is(err, service.ErrValidation) {
					t.Errorf("%s/CheckStartAllowed error must wrap ErrPermissionDenied/ErrValidation: %v", name, err)
				}
			})
		}

		// DiffVariables
		if c.Prev != nil || c.Cur != nil || c.WantDiffCount != nil {
			prev := cloneAnyMap(c.Prev)
			cur := cloneAnyMap(c.Cur)
			snapPrev, snapCur := cloneAnyMap(prev), cloneAnyMap(cur)
			runNoPanic(t, name+"/DiffVariables", func() {
				changes := policy.DiffVariables(ctx, cloneFormInput(c.Input), prev, cur)
				if !mapsEquivalent(prev, snapPrev) || !mapsEquivalent(cur, snapCur) {
					t.Errorf("%s/DiffVariables mutated prev/cur input", name)
				}
				if c.WantDiffCount != nil && len(changes) != *c.WantDiffCount {
					t.Errorf("%s/DiffVariables count=%d, want %d (changes=%v)", name, len(changes), *c.WantDiffCount, changes)
				}
				if c.WantDiffKeys != nil {
					gotKeys := make([]string, 0, len(changes))
					for _, ch := range changes {
						gotKeys = append(gotKeys, ch.Key)
						checkFieldAccess(t, name+"/DiffVariables access "+ch.Key, ch.Access)
					}
					sort.Strings(gotKeys)
					want := sortedCopy(c.WantDiffKeys)
					if !stringSlicesEqualOrdered(gotKeys, want) {
						t.Errorf("%s/DiffVariables keys=%v, want %v", name, gotKeys, want)
					}
				}
			})
		}
	}
}

func checkFieldAccess(t T, context string, v service.FieldAccess) {
	t.Helper()
	switch v {
	case "", service.FieldAccessRead, service.FieldAccessWrite, service.FieldAccessHidden:
	default:
		t.Errorf("%s: invalid FieldAccess %q (want r/w/h)", context, v)
	}
}

func hasActionPermissionsConfig(in service.FormPolicyInput) bool {
	for _, cfg := range []map[string]any{in.NodeConfig, in.ProcessConfig} {
		if cfg == nil {
			continue
		}
		if raw, ok := cfg["actionPermissions"]; ok {
			if m, ok := raw.(map[string]interface{}); ok && len(m) > 0 {
				return true
			}
		}
	}
	return false
}

func checkInputUnchanged(t T, name string, in, snap service.FormPolicyInput, vars, snapVars map[string]any) {
	t.Helper()
	if !mapsEquivalent(in.NodeConfig, snap.NodeConfig) {
		t.Errorf("%s mutated FormPolicyInput.NodeConfig", name)
	}
	if !mapsEquivalent(in.ProcessConfig, snap.ProcessConfig) {
		t.Errorf("%s mutated FormPolicyInput.ProcessConfig", name)
	}
	if !mapsEquivalent(in.Variables, snap.Variables) {
		t.Errorf("%s mutated FormPolicyInput.Variables", name)
	}
	if snapVars != nil && !mapsEquivalent(vars, snapVars) {
		t.Errorf("%s mutated vars input", name)
	}
}

func cloneFormInput(in service.FormPolicyInput) service.FormPolicyInput {
	out := in
	out.FormSchema = append([]byte(nil), in.FormSchema...)
	out.Variables = cloneAnyMap(in.Variables)
	out.NodeConfig = cloneAnyMap(in.NodeConfig)
	out.ProcessConfig = cloneAnyMap(in.ProcessConfig)
	return out
}

func cloneStartInput(in *service.StartPolicyInput) *service.StartPolicyInput {
	if in == nil {
		return nil
	}
	out := *in
	out.ProcessConfig = cloneAnyMap(in.ProcessConfig)
	out.Variables = cloneAnyMap(in.Variables)
	return &out
}

func cloneAnyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAnyValue(v)
	}
	return out
}

func cloneAnyValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		return cloneAnyMap(val)
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = cloneAnyValue(item)
		}
		return out
	case []string:
		return append([]string(nil), val...)
	default:
		return v
	}
}

// mapsEquivalent 深比较两个 JSON 风格 map；nil 与空 map 等价，数字类型经 JSON 归一。
func mapsEquivalent(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !valuesEquivalent(av, bv) {
			return false
		}
	}
	return true
}

func valuesEquivalent(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ba, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA == nil && errB == nil {
		return string(ba) == string(bb)
	}
	return reflect.DeepEqual(a, b)
}

func accessMapsEqual(a, b map[string]service.FieldAccess) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		if bv, ok := b[k]; !ok || av != bv {
			return false
		}
	}
	return true
}

func boolMapsEqual(a, b map[string]bool) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		if bv, ok := b[k]; !ok || av != bv {
			return false
		}
	}
	return true
}
