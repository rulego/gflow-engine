/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package components

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/rulego/rulego/api/types"
)

// panicPseudoResolver 一被询问就 panic：解析器属宿主代码，panic 视同报错走 fail-open。
type panicPseudoResolver struct{}

func (panicPseudoResolver) ResolveRedirect(AssigneeRedirectInput) (string, error) {
	panic("resolver bug")
}

// stubRedirectResolver 按映射表应答的测试桩，记录每次被询问的办理人。
type stubRedirectResolver struct {
	mu      sync.Mutex
	routes  map[string]string // 一跳映射
	errOn   map[string]bool   // 对这些办理人返回错误
	asked   []string
	askFed  []string // 每次询问实际传入的 Assignee
	answers []string // 每次应答的返回值（含空串）
}

func (s *stubRedirectResolver) ResolveRedirect(in AssigneeRedirectInput) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, in.Assignee)
	if s.errOn[in.Assignee] {
		return "", errors.New("resolver down")
	}
	to := s.routes[in.Assignee]
	s.answers = append(s.answers, to)
	return to, nil
}

func (s *stubRedirectResolver) consulted() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.asked...)
}

// resetAssigneeRedirectRegistryForTest 清空全局改投注册表（测试隔离用）。
func resetAssigneeRedirectRegistryForTest() {
	assigneeRedirectMu.Lock()
	assigneeRedirectResolver = nil
	assigneeRedirectMu.Unlock()
}

func TestRegisterAssigneeRedirectResolver(t *testing.T) {
	resetAssigneeRedirectRegistryForTest()
	defer resetAssigneeRedirectRegistryForTest()

	if LookupAssigneeRedirectResolver() != nil {
		t.Fatalf("未注册时应返回 nil")
	}

	// nil 拒绝
	if err := RegisterAssigneeRedirectResolver(nil); err == nil {
		t.Fatalf("nil resolver 应被拒绝")
	}

	// 函数适配器：单函数即可充当策略
	fn := AssigneeRedirectResolverFunc(func(in AssigneeRedirectInput) (string, error) {
		return "fn_target", nil
	})
	if to, err := fn.ResolveRedirect(AssigneeRedirectInput{Assignee: "a"}); err != nil || to != "fn_target" {
		t.Fatalf("AssigneeRedirectResolverFunc = (%q, %v), want (fn_target, nil)", to, err)
	}

	stub := &stubRedirectResolver{}
	if err := RegisterAssigneeRedirectResolver(stub); err != nil {
		t.Fatalf("register: %v", err)
	}
	if LookupAssigneeRedirectResolver() != stub {
		t.Fatalf("注册后应可取回同一实现")
	}

	// 重复注册返回哨兵错误，先注册者生效
	err := RegisterAssigneeRedirectResolver(&stubRedirectResolver{})
	if !errors.Is(err, ErrAssigneeRedirectResolverAlreadyRegistered) {
		t.Fatalf("duplicate register = %v, want ErrAssigneeRedirectResolverAlreadyRegistered", err)
	}
	if LookupAssigneeRedirectResolver() != stub {
		t.Fatalf("重复注册不得覆盖先注册者")
	}
}

func TestResolveRedirectChain(t *testing.T) {
	base := func(assignee string) AssigneeRedirectInput {
		return AssigneeRedirectInput{
			Ctx:      context.Background(),
			TenantID: "t1",
			Owner:    "starter",
			NodeID:   "node-1",
			Assignee: assignee,
			Vars:     map[string]interface{}{"k": "v"},
		}
	}

	t.Run("不改投", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": ""}}
		if got := resolveRedirectChain(stub, base("a")); got != "a" {
			t.Fatalf("resolveRedirectChain() = %q, want a", got)
		}
		if got := stub.consulted(); len(got) != 1 {
			t.Fatalf("询问次数 = %d, want 1", len(got))
		}
	})

	t.Run("返回自身等同不改投", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": "a"}}
		if got := resolveRedirectChain(stub, base("a")); got != "a" {
			t.Fatalf("resolveRedirectChain() = %q, want a", got)
		}
	})

	t.Run("一跳", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": "b"}}
		if got := resolveRedirectChain(stub, base("a")); got != "b" {
			t.Fatalf("resolveRedirectChain() = %q, want b", got)
		}
	})

	t.Run("多跳跟随链", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": "b", "b": "c"}}
		if got := resolveRedirectChain(stub, base("a")); got != "c" {
			t.Fatalf("resolveRedirectChain() = %q, want c", got)
		}
		if got := stub.consulted(); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
			t.Fatalf("询问序列 = %v, want [a b c]", got)
		}
	})

	t.Run("成环停在最后一环", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": "b", "b": "a"}}
		if got := resolveRedirectChain(stub, base("a")); got != "b" {
			t.Fatalf("resolveRedirectChain() = %q, want b（环不得回弹到起点）", got)
		}
	})

	t.Run("自环原地停住", func(t *testing.T) {
		stub := &stubRedirectResolver{routes: map[string]string{"a": "b", "b": "b"}}
		if got := resolveRedirectChain(stub, base("a")); got != "b" {
			t.Fatalf("resolveRedirectChain() = %q, want b", got)
		}
	})

	t.Run("超跳数上限停在当前", func(t *testing.T) {
		// a→b→c→…长链，超出上限后停在已达的最后一环
		routes := map[string]string{}
		letters := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"}
		for i := 0; i < len(letters)-1; i++ {
			routes[letters[i]] = letters[i+1]
		}
		stub := &stubRedirectResolver{routes: routes}
		got := resolveRedirectChain(stub, base("a"))
		if got == "a" {
			t.Fatalf("链式改投未生效: %q", got)
		}
		if got := stub.consulted(); len(got) != redirectChainMaxHops {
			t.Fatalf("询问次数 = %d, want %d（跳数上限）", len(got), redirectChainMaxHops)
		}
	})

	t.Run("解析器报错停在当前不改投阻断", func(t *testing.T) {
		stub := &stubRedirectResolver{
			routes: map[string]string{"a": "b", "b": "c"},
			errOn:  map[string]bool{"b": true},
		}
		if got := resolveRedirectChain(stub, base("a")); got != "b" {
			t.Fatalf("resolveRedirectChain() = %q, want b（中途报错停在已达环）", got)
		}
	})
}

func TestResolveRedirectPlan(t *testing.T) {
	resetAssigneeRedirectRegistryForTest()
	defer resetAssigneeRedirectRegistryForTest()

	node := &UserTaskNode{Config: UserTaskNodeConfiguration{}, CurrentNodeDef: types.RuleNode{Id: "node-1"}}
	input := []string{"a", "b", "a", ""}

	// 未注册解析器：无名单
	if plan := node.resolveRedirectPlan(context.Background(), "t1", "starter", nil, input); plan != nil {
		t.Fatalf("未注册解析器时应返回 nil, got %v", plan)
	}

	stub := &stubRedirectResolver{routes: map[string]string{"a": "b", "b": "b"}}
	if err := RegisterAssigneeRedirectResolver(stub); err != nil {
		t.Fatalf("register: %v", err)
	}

	plan := node.resolveRedirectPlan(context.Background(), "t1", "starter", nil, input)
	if len(plan) != 1 || plan["a"] != "b" {
		t.Fatalf("resolveRedirectPlan() = %v, want map[a:b]", plan)
	}
	// 去重后 a、b 各作一次链起点；a 的链跟随到 b 再问一次，共三次
	if got := stub.consulted(); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "b" {
		t.Fatalf("询问序列 = %v, want [a b b]", got)
	}
}

func TestResolveRedirectChain_PanicStopsChain(t *testing.T) {
	base := func(assignee string) AssigneeRedirectInput {
		return AssigneeRedirectInput{
			Ctx:      context.Background(),
			TenantID: "t1",
			Owner:    "starter",
			NodeID:   "node-1",
			Assignee: assignee,
			Vars:     map[string]interface{}{},
		}
	}
	if got := resolveRedirectChain(panicPseudoResolver{}, base("a")); got != "a" {
		t.Fatalf("resolveRedirectChain() = %q, want a（panic 不得改投也不得外抛）", got)
	}
}

func TestResolveRedirectChain_TrimsTarget(t *testing.T) {
	base := func(assignee string) AssigneeRedirectInput {
		return AssigneeRedirectInput{
			Ctx:      context.Background(),
			TenantID: "t1",
			Owner:    "starter",
			NodeID:   "node-1",
			Assignee: assignee,
			Vars:     map[string]interface{}{},
		}
	}
	stub := &stubRedirectResolver{routes: map[string]string{"a": " b "}}
	if got := resolveRedirectChain(stub, base("a")); got != "b" {
		t.Fatalf("resolveRedirectChain() = %q, want b（目标须去首尾空白）", got)
	}
	// 清洗后为空白：与"不改投"同义
	stub2 := &stubRedirectResolver{routes: map[string]string{"a": "   "}}
	if got := resolveRedirectChain(stub2, base("a")); got != "a" {
		t.Fatalf("resolveRedirectChain() = %q, want a（空白目标不改投）", got)
	}
}

func TestResolveRedirectPlan_SkipKeepsExcludedInitiatorOut(t *testing.T) {
	resetAssigneeRedirectRegistryForTest()
	defer resetAssigneeRedirectRegistryForTest()

	// selfApproval=skip 已把发起人排除出审批人；解析器把任务改投回发起人时不得生效
	node := &UserTaskNode{
		Config:         UserTaskNodeConfiguration{SelfApproval: "skip"},
		CurrentNodeDef: types.RuleNode{Id: "node-1"},
	}
	stub := &stubRedirectResolver{routes: map[string]string{"a": "starter"}}
	if err := RegisterAssigneeRedirectResolver(stub); err != nil {
		t.Fatalf("register: %v", err)
	}

	plan := node.resolveRedirectPlan(context.Background(), "t1", "starter", nil, []string{"a"})
	if plan != nil {
		t.Fatalf("改投回被自审排除的发起人应保持不改投, got %v", plan)
	}

	// none 策略不排除发起人：改投回发起人放行
	nodeNone := &UserTaskNode{Config: UserTaskNodeConfiguration{SelfApproval: "none"}, CurrentNodeDef: types.RuleNode{Id: "node-1"}}
	planNone := nodeNone.resolveRedirectPlan(context.Background(), "t1", "starter", nil, []string{"a"})
	if len(planNone) != 1 || planNone["a"] != "starter" {
		t.Fatalf("none 策略下改投回发起人应放行, got %v", planNone)
	}
}
