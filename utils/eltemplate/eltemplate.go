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

// Package eltemplate 为 rulego EL 模板编译提供统一入口与能力开关。
//
// compat（默认）：直接透传 rulego 原有行为（include/fileExists 可用）；
// safe：禁用文件/远程包含等高危能力——按 EL AST 标识符判定 include/fileExists/env，
// 编译期直接返回 error（不静默降级），并注入空 include 实现兜底。
// 纯文本与字符串字面量不参与判定，避免误伤 URL/提示词等普通配置。
package eltemplate

import (
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
	"github.com/rulego/rulego/utils/el"
)

// Mode EL 能力模式。
type Mode string

const (
	// ModeCompat 默认：与现有行为一致（include/fileExists 可用）。
	ModeCompat Mode = "compat"
	// ModeSafe 收紧：拒绝 env./include/fileExists 等高危能力。
	ModeSafe Mode = "safe"
)

// Policy EL 模板能力策略。
type Policy struct {
	Mode Mode
}

var (
	currentMu sync.RWMutex
	current   = Policy{Mode: ModeCompat}
)

// NormalizeMode 解析配置字符串：空/compat/safe 合法，其他返回 error。
func NormalizeMode(mode string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", string(ModeCompat):
		return ModeCompat, nil
	case string(ModeSafe):
		return ModeSafe, nil
	default:
		return "", fmt.Errorf("invalid security.el_mode %q: must be %q or %q", mode, ModeCompat, ModeSafe)
	}
}

// SetCurrentPolicy 设置进程级当前 EL 策略（一进程一引擎约束下由引擎启动时应用）。
func SetCurrentPolicy(p Policy) {
	if p.Mode == "" {
		p.Mode = ModeCompat
	}
	currentMu.Lock()
	current = p
	currentMu.Unlock()
}

// CurrentPolicy 读取当前生效的 EL 策略。
func CurrentPolicy() Policy {
	currentMu.RLock()
	p := current
	currentMu.RUnlock()
	if p.Mode == "" {
		return Policy{Mode: ModeCompat}
	}
	return p
}

// safeBlockedIdentifiers 高危能力标识符（按 EL AST 标识符判定，避免纯文本/字符串字面量误伤）：
// include/fileExists 函数调用与环境变量前缀 env。
var safeBlockedIdentifiers = map[string]bool{
	"include":    true,
	"fileExists": true,
	"env":        true,
}

func noopIncludeFoo(string) string { return "" }

// extractELExpressions 提取混合模板中的 ${...} 表达式片段，与 rulego MixedTemplate
// 的解析口径一致（取最近一个右花括号）。
func extractELExpressions(tmpl string) []string {
	var out []string
	rest := tmpl
	for {
		idx := strings.Index(rest, "${")
		if idx < 0 {
			break
		}
		start := idx + 2
		end := strings.IndexByte(rest[start:], '}')
		if end < 0 {
			break
		}
		out = append(out, rest[start:start+end])
		rest = rest[start+end+1:]
	}
	return out
}

type safeIdentifierVisitor struct {
	forbidden string
}

func (v *safeIdentifierVisitor) Visit(node *ast.Node) {
	if v.forbidden != "" || node == nil || *node == nil {
		return
	}
	if id, ok := (*node).(*ast.IdentifierNode); ok && safeBlockedIdentifiers[id.Value] {
		v.forbidden = id.Value
	}
}

// checkExpressionELSafe 以 EL 语法树检查单个表达式；语法错误交给后续编译报错，
// 这里只做能力判定（字符串字面量里的同名字样不命中）。
func checkExpressionELSafe(expr string) error {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil
	}
	tree, err := parser.Parse(expr)
	if err != nil || tree == nil {
		return nil
	}
	return checkELTree(tree)
}

func checkELTree(tree *parser.Tree) error {
	if tree == nil {
		return nil
	}
	v := &safeIdentifierVisitor{}
	ast.Walk(&tree.Node, v)
	if v.forbidden != "" {
		return fmt.Errorf("EL template uses capability %q disabled in safe mode", v.forbidden)
	}
	return nil
}

var exprTemplateMarkerRe = regexp.MustCompile(`\$\{([^}]*)\}`)

// stripExprTemplateMarkers 与 rulego el.NewExprTemplateWithConfig 同一口径剥离
// 双引号外的 ${ ... } 标记：真正被编译的是剥掉标记后的整串表达式。
func stripExprTemplateMarkers(tmpl string) string {
	var sb strings.Builder
	inQuotes := false
	for i := 0; i < len(tmpl); i++ {
		switch tmpl[i] {
		case '"':
			inQuotes = !inQuotes
			sb.WriteByte(tmpl[i])
		case '\\':
			if i+1 < len(tmpl) {
				sb.WriteByte(tmpl[i])
				i++
				sb.WriteByte(tmpl[i])
			}
		default:
			if !inQuotes && i+1 < len(tmpl) && tmpl[i] == '$' && tmpl[i+1] == '{' {
				if loc := exprTemplateMarkerRe.FindStringIndex(tmpl[i:]); loc != nil {
					start, end := loc[0], loc[1]
					sb.WriteString(tmpl[i : i+start])
					sb.WriteString(tmpl[i+start+2 : i+end-1])
					i += end - 1
					continue
				}
			}
			sb.WriteByte(tmpl[i])
		}
	}
	return sb.String()
}

// checkTemplateString 检查混合模板中的 ${...} 表达式片段；纯文本（无 ${}）不检查，
// 避免 URL/提示词/普通字符串含 env./include( 被误拒。
func (p Policy) checkTemplateString(s string) error {
	if p.Mode != ModeSafe {
		return nil
	}
	for _, expr := range extractELExpressions(s) {
		if err := checkExpressionELSafe(expr); err != nil {
			return err
		}
	}
	return nil
}

// checkExpressionTemplate 检查单表达式模板：优先按原生 EL 表达式解析（字符串字面量
// 内的 ${env.X} 不误判）；仅当原生解析失败且含 ${...} 时，兼容外层误包的存量写法。
// rulego 的 ExprTemplate 会把 ${} 标记剥掉后按整串编译，因此必须对剥标记后的完整
// 表达式做能力检查，不能只看 ${...} 片段（片段外仍可拼接任意表达式）。
func (p Policy) checkExpressionTemplate(s string) error {
	if p.Mode != ModeSafe {
		return nil
	}
	trimmed := strings.TrimSpace(s)
	if trimmed != "" {
		if tree, err := parser.Parse(trimmed); err == nil && tree != nil {
			return checkELTree(tree)
		}
	}
	if strings.Contains(s, "${") {
		if err := checkExpressionELSafe(stripExprTemplateMarkers(s)); err != nil {
			return err
		}
		return p.checkTemplateString(s)
	}
	return nil
}

// CheckTemplateStringSafe 供节点配置全量扫描复用：按混合模板口径检查字符串值。
func CheckTemplateStringSafe(s string) error {
	return CurrentPolicy().checkTemplateString(s)
}

// CheckExpressionSafe 供已知原始表达式字段扫描复用：按单表达式口径检查。
func CheckExpressionSafe(s string) error {
	return CurrentPolicy().checkExpressionTemplate(s)
}

func (p Policy) options() []el.Option {
	if p.Mode == ModeSafe {
		return []el.Option{el.WithIncludeFunc(noopIncludeFoo)}
	}
	return nil
}

// NewTemplate 编译任意模板（替代直接调用 el.NewTemplate）。
func NewTemplate(tmpl any) (el.Template, error) {
	return NewTemplateWithPolicy(CurrentPolicy(), tmpl)
}

// NewTemplateWithPolicy 按指定策略编译任意模板。
func NewTemplateWithPolicy(p Policy, tmpl any) (el.Template, error) {
	if s, ok := tmpl.(string); ok {
		if err := p.checkTemplateString(s); err != nil {
			return nil, err
		}
	}
	return el.NewTemplate(tmpl, p.options()...)
}

// NewExprTemplate 编译单表达式模板（替代 el.NewExprTemplate）。
func NewExprTemplate(tmpl string) (*el.ExprTemplate, error) {
	return NewExprTemplateWithPolicy(CurrentPolicy(), tmpl)
}

// NewExprTemplateWithPolicy 按指定策略编译单表达式模板。
func NewExprTemplateWithPolicy(p Policy, tmpl string) (*el.ExprTemplate, error) {
	if err := p.checkExpressionTemplate(tmpl); err != nil {
		return nil, err
	}
	if p.Mode == ModeSafe {
		return el.NewExprTemplateWithConfig(tmpl, &el.TemplateConfig{IncludeFunc: noopIncludeFoo})
	}
	return el.NewExprTemplate(tmpl)
}

// NewMixedTemplate 编译混合模板（替代 el.NewMixedTemplate）。
func NewMixedTemplate(tmpl string) (*el.MixedTemplate, error) {
	return NewMixedTemplateWithPolicy(CurrentPolicy(), tmpl)
}

// NewMixedTemplateWithPolicy 按指定策略编译混合模板。
func NewMixedTemplateWithPolicy(p Policy, tmpl string) (*el.MixedTemplate, error) {
	if err := p.checkTemplateString(tmpl); err != nil {
		return nil, err
	}
	if p.Mode == ModeSafe {
		return el.NewMixedTemplateWithConfig(tmpl, &el.TemplateConfig{IncludeFunc: noopIncludeFoo})
	}
	return el.NewMixedTemplate(tmpl)
}
