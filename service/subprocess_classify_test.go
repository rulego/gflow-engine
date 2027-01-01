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

func subDSL(key string) string {
	return `{"ruleChain":{"id":"` + key + `","name":"` + key + `","root":true,"additionalInfo":{"processType":"sub"}},"metadata":{"nodes":[],"connections":[]}}`
}

// 子流程身份只认显式声明（列或 DSL），被别的流程引用不构成子流程。
func TestIsSubProcess(t *testing.T) {
	cases := []struct {
		name string
		def  *model.WfProcess
		want bool
	}{
		{"列 process_type=sub", &model.WfProcess{ProcessKey: "x", ProcessType: ProcessTypeSub, DefinitionJSON: plainDSL("x")}, true},
		{"DSL additionalInfo.processType=sub", &model.WfProcess{ProcessKey: "x", ProcessType: ProcessTypeMain, DefinitionJSON: subDSL("x")}, true},
		{"普通主流程", &model.WfProcess{ProcessKey: "main", ProcessType: ProcessTypeMain, DefinitionJSON: plainDSL("main")}, false},
		{"nil", nil, false},
	}
	for _, tc := range cases {
		if got := IsSubProcess(tc.def); got != tc.want {
			t.Errorf("%s: IsSubProcess = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// 独立发起拦截：声明为 sub 才拒（ErrValidation）；普通主流程即使被 active 父流程的
// subProcess 节点引用也放行——任何有设计权限的人不能靠引用让别人的流程下架。
func TestCheckStandaloneSubProcessStart(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seed := func(id, key, status, def, processType string) {
		t.Helper()
		if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?,?, 't1', 'tester', ?, '')`,
			id, key, key, def, status, processType).Error; err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	ctx := context.Background()

	// 1) 显式 process_type=sub → 拒
	seed("p_subcol", "explicit_sub", "active", plainDSL("explicit_sub"), ProcessTypeSub)
	def := &model.WfProcess{ID: "p_subcol", ProcessKey: "explicit_sub", Name: "显式子流程", TenantID: "t1", ProcessType: ProcessTypeSub, DefinitionJSON: plainDSL("explicit_sub")}
	if err := rs.checkStandaloneSubProcessStart(ctx, def); !errors.Is(err, ErrValidation) || !strings.Contains(err.Error(), "子流程") {
		t.Errorf("显式 sub 应拒，got: %v", err)
	}

	// 2) 列 main 但 DSL 声明 sub（历史发布丢列值）→ 拒
	oldDSL := `{"ruleChain":{"id":"old_sub","additionalInfo":{"processType":"sub"}},"metadata":{"nodes":[]}}`
	seed("p_oldsub", "old_sub", "active", oldDSL, ProcessTypeMain)
	def = &model.WfProcess{ID: "p_oldsub", ProcessKey: "old_sub", Name: "旧子流程", TenantID: "t1", ProcessType: ProcessTypeMain, DefinitionJSON: oldDSL}
	if err := rs.checkStandaloneSubProcessStart(ctx, def); !errors.Is(err, ErrValidation) {
		t.Errorf("DSL 声明 sub 应拒，got: %v", err)
	}

	// 3) 被 active 父流程的 subProcess 节点引用的普通主流程 → 放行
	seed("p_parent", "parent", "active", subProcDSL("parent", "child_main"), ProcessTypeMain)
	seed("p_child", "child_main", "active", plainDSL("child_main"), ProcessTypeMain)
	child := &model.WfProcess{ID: "p_child", ProcessKey: "child_main", Name: "被引用的普通流程", TenantID: "t1", ProcessType: ProcessTypeMain, DefinitionJSON: plainDSL("child_main")}
	if err := rs.checkStandaloneSubProcessStart(ctx, child); err != nil {
		t.Errorf("被引用的普通主流程应可独立发起，got: %v", err)
	}

	// 4) StartProcessInstanceByID 入口：声明 sub 在守卫处即拒（裸 RS 没有 engine，
	//    放行的流程会走到 startInstanceCore 解引用 nil，放行路径由第 3 步直接验守卫）
	if _, err := rs.StartProcessInstanceByID(ctx, Actor{UserID: "u1", TenantID: "t1"}, "p_subcol", "", nil); !errors.Is(err, ErrValidation) || !strings.Contains(err.Error(), "子流程") {
		t.Errorf("StartProcessInstanceByID 应拒绝显式子流程，got: %v", err)
	}
}

// 发布后提醒：目标未选择 / 目标尚未发布 / 目标是主流程类型；目标是子流程则无提示。
func TestInspectSubProcessTargets(t *testing.T) {
	def := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"s_none","type":"subProcess","configuration":{}},
	 {"id":"s_missing","type":"subProcess","configuration":{"targetId":"not_yet"}},
	 {"id":"s_main","type":"subProcess","configuration":{"targetId":"plain"}},
	 {"id":"s_sub","type":"subProcess","configuration":{"targetId":"child"}},
	 {"id":"u","type":"userTask","configuration":{"targetId":"ignored"}}
	],"connections":[]}}`
	types := map[string]string{"plain": ProcessTypeMain, "child": ProcessTypeSub}
	issues := InspectSubProcessTargets(def, types)
	if len(issues) != 3 {
		t.Fatalf("expected 3 issues, got %+v", issues)
	}
	byNode := map[string]SubProcessTargetIssue{}
	for _, iss := range issues {
		byNode[iss.NodeID] = iss
	}
	if a := byNode["s_none"]; strings.TrimSpace(a.Target) != "" || !strings.Contains(a.Warning, "未选择") {
		t.Errorf("s_none: %+v", a)
	}
	if a := byNode["s_missing"]; a.Exists || !strings.Contains(a.Warning, "尚未发布") {
		t.Errorf("s_missing: %+v", a)
	}
	if a := byNode["s_main"]; !a.Exists || a.IsSub || !strings.Contains(a.Warning, "主流程类型") {
		t.Errorf("s_main: %+v", a)
	}
	if _, ok := byNode["s_sub"]; ok {
		t.Errorf("目标是子流程不应提示")
	}
	if got := InspectSubProcessTargets(plainDSL("p"), nil); len(got) != 0 {
		t.Errorf("无 subProcess 节点不应提示，got %+v", got)
	}
	if got := InspectSubProcessTargets("not-json", types); len(got) != 0 {
		t.Errorf("定义不可解析按无节点处理，got %+v", got)
	}
}
