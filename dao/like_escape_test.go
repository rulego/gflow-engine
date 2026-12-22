package dao

import (
	"context"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

func TestEscapeLike(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"plain", "abc 123", "abc 123"},
		{"percent", "50%", "50!%"},
		{"underscore", "a_b", "a!_b"},
		{"bang", "a!b", "a!!b"},
		{"all specials", "%_!", "!%!_!!"},
		{"mixed keyword", "100%_off!sale", "100!%!_off!!sale"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := escapeLike(tt.in); got != tt.want {
				t.Errorf("escapeLike(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// 关键字里的 _ 按字面匹配（ESCAPE 子句显式声明，达梦上非法转义符字符的回归）：
// 含 _ 的关键字仍能命中，且不把 _ 当单字符通配符越界命中。
func TestProcessDAO_List_KeywordLiteralUnderscore(t *testing.T) {
	q := newTestQuery(t, ddlWfProcess)
	d := NewProcessDAOWithQuery(q)
	now := time.Now()
	for _, p := range []*model.WfProcess{
		{ID: "p1", ProcessKey: "k1", Name: "启用回归_prb", TenantID: "t1", Status: "active", DefinitionJSON: "{}", CreatedAt: now},
		{ID: "p2", ProcessKey: "k2", Name: "启用回归Xprb", TenantID: "t1", Status: "active", DefinitionJSON: "{}", CreatedAt: now},
	} {
		if err := d.Create(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}

	list, total, err := d.List(context.Background(), &dto.ProcessQueryRequest{PageRequest: dto.PageRequest{Page: 1, PageSize: 20, TenantID: "t1", Keyword: "回归_prb"}})
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(list) != 1 || list[0].ID != "p1" {
		t.Fatalf("keyword with underscore should hit literal row only, got total=%d list=%v", total, list)
	}

	// % 转义后不越界匹配
	if _, total, err = d.List(context.Background(), &dto.ProcessQueryRequest{PageRequest: dto.PageRequest{Page: 1, PageSize: 20, TenantID: "t1", Keyword: "%"}}); err != nil {
		t.Fatal(err)
	}
	if total != 0 {
		t.Fatalf("literal %% should not match any row, got total=%d", total)
	}
}
