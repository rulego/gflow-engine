package constants

import "testing"

func TestReservedVarsCoverAllConstants(t *testing.T) {
	keys := []string{
		string(KeyCurrentUser), KeyTaskID, KeyInstanceID, KeyProcessID, KeyProcessKey, KeyBusinessKey,
		KeyOwner, KeyOperator, KeyOnBehalfOf, KeyAssignee, KeyTenantID, KeyDescription,
		string(KeyCallingMode), KeyDelayOffsetMs, KeySequentialAssignees, KeyEndExecLock,
		KeyForkResume, KeyForkResumeHop,
		VarsApproved, VarsComment, VarsProxyOperator, VarsProxyTime,
		VarsFallbackPolicy, VarsFallbackFrom, VarsFallbackReason, VarsFallbackTime,
		VarsSignAddedBy,
		VarsTransferFrom, VarsTransferReason, VarsTransferTime,
		VarsForwardBy, VarsForwardTo, VarsTraceOperator, VarsTraceTarget,
		VarsReassignPrefix + "operator", VarsReassignPrefix + "from",
		VarsReassignPrefix + "to", VarsReassignPrefix + "reason", VarsReassignPrefix + "time",
		VarsRecallCount,
		VarsAIRestartPrefix + "node1", VarsAIOutputPrefix + "node1",
		VarsStarter, VarsStarterResubmit, VarsChildEndReason,
		VarsSubProcessParentNode, VarsWaitTaskSignal,
	}
	for _, key := range keys {
		if !IsReservedVarKey(key) {
			t.Errorf("保留键未在注册表命中: %q", key)
		}
		if _, ok := ReservedVarSpecOf(key); !ok {
			t.Errorf("ReservedVarSpecOf(%q) not found", key)
		}
	}
}

func TestReservedVarPrefixBoundaries(t *testing.T) {
	cases := []struct {
		key  string
		want bool
	}{
		{"ai_out_node1", true},
		{"ai_restart_node1", true},
		{"reassign_operator", true},
		{"reassign_any", true},
		{"approved_by_risk", false},
		{"ai_output", false},
		{"proxy_operator_extra", false},
		{"amount", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := IsReservedVarKey(tc.key); got != tc.want {
			t.Errorf("IsReservedVarKey(%q) = %v, want %v", tc.key, got, tc.want)
		}
	}
}

func TestReservedVarSpecLayersAndNoDuplicates(t *testing.T) {
	seen := map[string]bool{}
	for _, spec := range ReservedVars {
		if spec.Key == "" && spec.Prefix == "" {
			t.Fatalf("spec must have key or prefix: %+v", spec)
		}
		if spec.Key != "" && spec.Prefix != "" {
			t.Fatalf("spec must not have both key and prefix: %+v", spec)
		}
		if spec.Layer == "" {
			t.Fatalf("spec missing layer: %+v", spec)
		}
		if spec.APIWritable {
			t.Fatalf("reserved var must not be API writable: %+v", spec)
		}
		id := spec.Key + "|" + spec.Prefix
		if seen[id] {
			t.Fatalf("duplicate reserved var spec: %+v", spec)
		}
		seen[id] = true
	}

	spec, ok := ReservedVarSpecOf(VarsProxyOperator)
	if !ok || spec.Layer != ReservedLayerVariable || !spec.Stripped {
		t.Fatalf("proxy_operator spec = %+v", spec)
	}
	spec, ok = ReservedVarSpecOf(VarsStarter)
	if !ok || spec.Stripped {
		t.Fatalf("_starter must not be marked stripped: %+v", spec)
	}
	spec, ok = ReservedVarSpecOf(KeyInstanceID)
	if !ok || spec.Layer != ReservedLayerMetadata {
		t.Fatalf("instance_id spec = %+v", spec)
	}
	spec, ok = ReservedVarSpecOf(VarsReassignPrefix + "whatever")
	if !ok || spec.Prefix != VarsReassignPrefix {
		t.Fatalf("reassign_* spec = %+v", spec)
	}
}

func TestStripReservedVars(t *testing.T) {
	input := map[string]any{
		"amount":               2000,
		"proxy_operator":       "admin",
		"reassign_to":          "u2",
		VarsStarter:            map[string]any{"dept": "d1"},
		KeySequentialAssignees: []any{"u1"},
		"ai_out_node1":         "{}",
	}
	out := StripReservedVars(input, ReservedLayerVariable)
	if len(out) != 3 {
		t.Fatalf("variable layer strip result = %v", out)
	}
	if out["amount"] != 2000 || out[VarsStarter] == nil || out[KeySequentialAssignees] == nil {
		t.Fatalf("非剥离键丢失: %v", out)
	}
	for _, k := range []string{"proxy_operator", "reassign_to", "ai_out_node1"} {
		if _, ok := out[k]; ok {
			t.Errorf("key %q should be stripped", k)
		}
	}
	// 输入不被修改
	if _, ok := input["proxy_operator"]; !ok {
		t.Error("StripReservedVars mutated input map")
	}
	// 指定 metadata 层不剥变量层键
	out = StripReservedVars(input, ReservedLayerMetadata)
	if len(out) != len(input) {
		t.Errorf("metadata strip should leave variable keys untouched: %v", out)
	}
	// 空层匹配所有层
	out = StripReservedVars(input, "")
	if _, ok := out["proxy_operator"]; ok {
		t.Error("empty layer should strip variable reserved keys")
	}
	if len(StripReservedVars(nil, ReservedLayerVariable)) != 0 {
		t.Error("nil input should yield empty result")
	}
}
