package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/rulego/gflow-engine/model"
)

func subProcDSL(key, target string) string {
	node := `{"id":"n_sub","type":"subProcess","name":"子流程","configuration":{"targetId":"` + target + `"}}`
	return `{"ruleChain":{"id":"` + key + `","name":"` + key + `","root":true},"metadata":{"nodes":[` + node + `],"connections":[]}}`
}

func plainDSL(key string) string {
	return `{"ruleChain":{"id":"` + key + `","name":"` + key + `","root":true},"metadata":{"nodes":[],"connections":[]}}`
}

func TestSubProcessKeySetFromDefs(t *testing.T) {
	defs := []*model.WfProcess{
		{ID: "p1", ProcessKey: "explicit_col", ProcessType: ProcessTypeSub, DefinitionJSON: plainDSL("explicit_col")},
		{ID: "p2", ProcessKey: "explicit_dsl", ProcessType: ProcessTypeMain, DefinitionJSON: `{"ruleChain":{"id":"explicit_dsl","additionalInfo":{"processType":"sub"}},"metadata":{"nodes":[]}}`},
		{ID: "p3", ProcessKey: "parent", ProcessType: ProcessTypeMain, DefinitionJSON: subProcDSL("parent", "child")},
		{ID: "p4", ProcessKey: "self_only", ProcessType: ProcessTypeMain, DefinitionJSON: subProcDSL("self_only", "self_only")},
		{ID: "p5", ProcessKey: "child_with_empty_target", ProcessType: ProcessTypeMain, DefinitionJSON: subProcDSL("child_with_empty_target", "")},
		{ID: "p6", ProcessKey: "broken", ProcessType: ProcessTypeMain, DefinitionJSON: "not-json"},
		nil,
	}
	set := SubProcessKeySetFromDefs(defs)
	for _, want := range []string{"explicit_col", "explicit_dsl", "child"} {
		if !set[want] {
			t.Errorf("keyset 应包含 %q，实际 %v", want, set)
		}
	}
	for _, unwanted := range []string{"parent", "self_only", "child_with_empty_target", "broken"} {
		if set[unwanted] {
			t.Errorf("keyset 不应包含 %q，实际 %v", unwanted, set)
		}
	}
}

func TestIsSubProcessDefinition(t *testing.T) {
	subKeys := map[string]bool{"referenced": true}
	// 显式列值 / DSL 声明 / 引用集合都能识别；普通流程不是子流程
	cases := []struct {
		name string
		def  *model.WfProcess
		want bool
	}{
		{"列 process_type=sub", &model.WfProcess{ProcessKey: "x", ProcessType: ProcessTypeSub, DefinitionJSON: plainDSL("x")}, true},
		{"DSL additionalInfo.processType=sub", &model.WfProcess{ProcessKey: "x", ProcessType: ProcessTypeMain, DefinitionJSON: `{"ruleChain":{"additionalInfo":{"processType":"sub"}}}`}, true},
		{"被引用集合命中（停用/草稿行也可命中）", &model.WfProcess{ProcessKey: "referenced", ProcessType: ProcessTypeMain, DefinitionJSON: plainDSL("referenced")}, true},
		{"普通主流程", &model.WfProcess{ProcessKey: "main", ProcessType: ProcessTypeMain, DefinitionJSON: plainDSL("main")}, false},
		{"nil 定义", nil, false},
	}
	for _, tc := range cases {
		if got := IsSubProcessDefinition(tc.def, subKeys); got != tc.want {
			t.Errorf("%s: IsSubProcessDefinition = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// 独立发起拦截：显式类型、DSL 声明、被 active 流程引用均拒（ErrValidation），
// 父流程停用后引用失效不拦；显式 sub 不看引用直接拒。
func TestCheckStandaloneSubProcessStart(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seed := func(id, key, status, def string, processType string) {
		t.Helper()
		if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?,?, 't1', 'tester', ?, '')`,
			id, key, key, def, status, processType).Error; err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	ctx := context.Background()

	// 1) 显式 process_type=sub
	seed("p_subcol", "explicit_sub", "active", plainDSL("explicit_sub"), ProcessTypeSub)
	def := &model.WfProcess{ID: "p_subcol", ProcessKey: "explicit_sub", Name: "显式子流程", TenantID: "t1", ProcessType: ProcessTypeSub, DefinitionJSON: plainDSL("explicit_sub")}
	if err := rs.checkStandaloneSubProcessStart(ctx, def); !errors.Is(err, ErrValidation) || !strings.Contains(err.Error(), "子流程") {
		t.Errorf("显式 sub 应拒，got: %v", err)
	}

	// 2) 列 main 但 DSL additionalInfo.processType=sub（历史发布丢列值）
	oldDSL := `{"ruleChain":{"id":"old_sub","additionalInfo":{"processType":"sub"}},"metadata":{"nodes":[]}}`
	seed("p_oldsub", "old_sub", "active", oldDSL, ProcessTypeMain)
	def = &model.WfProcess{ID: "p_oldsub", ProcessKey: "old_sub", Name: "旧子流程", TenantID: "t1", ProcessType: ProcessTypeMain, DefinitionJSON: oldDSL}
	if err := rs.checkStandaloneSubProcessStart(ctx, def); !errors.Is(err, ErrValidation) {
		t.Errorf("DSL 声明 sub 应拒，got: %v", err)
	}

	// 3) 被 active 父流程的 subProcess 节点引用
	seed("p_parent", "parent", "active", subProcDSL("parent", "child_ref"), ProcessTypeMain)
	seed("p_child", "child_ref", "active", plainDSL("child_ref"), ProcessTypeMain)
	child := &model.WfProcess{ID: "p_child", ProcessKey: "child_ref", Name: "被引用子流程", TenantID: "t1", ProcessType: ProcessTypeMain, DefinitionJSON: plainDSL("child_ref")}
	if err := rs.checkStandaloneSubProcessStart(ctx, child); !errors.Is(err, ErrValidation) || !strings.Contains(err.Error(), "被其他流程作为子流程引用") {
		t.Errorf("被 active 引用应拒，got: %v", err)
	}

	// 4) StartProcessInstanceByID 入口同样拦截（显式类型与被引用两类均返回 ErrValidation）
	if _, err := rs.StartProcessInstanceByID(ctx, Actor{UserID: "u1", TenantID: "t1"}, "p_subcol", "", nil); !errors.Is(err, ErrValidation) || !strings.Contains(err.Error(), "子流程") {
		t.Errorf("StartProcessInstanceByID 应拒绝显式子流程，got: %v", err)
	}
	if _, err := rs.StartProcessInstanceByID(ctx, Actor{UserID: "u1", TenantID: "t1"}, "p_child", "", nil); !errors.Is(err, ErrValidation) {
		t.Errorf("StartProcessInstanceByID 应拒绝被引用子流程，got: %v", err)
	}

	// 5) 引用方停用后不再拦
	if err := db.Exec(`UPDATE wf_process SET status='retired' WHERE id='p_parent'`).Error; err != nil {
		t.Fatalf("retire parent: %v", err)
	}
	if err := rs.checkStandaloneSubProcessStart(ctx, child); err != nil {
		t.Errorf("父流程停用后子流程可独立发起，got: %v", err)
	}
}
