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

// Package eltemplate 为 rulego EL 模板编译提供统一入口与能力开关（D17 安全边界）。
//
// compat（默认）：直接透传 rulego 原有行为（include/fileExists 可用）；
// safe：禁用文件/远程包含等高危能力——模板文本命中 include(/fileExists(/env.
// 等标识符时直接返回 error（不静默降级），并注入空 include 实现兜底。
package eltemplate

import (
	"fmt"
	"regexp"
	"strings"
	"sync"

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

// safeBlockedPattern 高危能力标识符：include( / fileExists( / env.。
var safeBlockedPattern = regexp.MustCompile(`(?i)\b(include\s*\(|fileExists\s*\(|env\s*[.\[])`)

func noopIncludeFoo(string) string { return "" }

func (p Policy) check(tmpl any) error {
	if p.Mode != ModeSafe {
		return nil
	}
	s, ok := tmpl.(string)
	if !ok {
		return nil
	}
	if m := safeBlockedPattern.FindString(s); m != "" {
		return fmt.Errorf("EL template uses capability %q disabled in safe mode", strings.TrimSpace(m))
	}
	return nil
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
	if err := p.check(tmpl); err != nil {
		return nil, err
	}
	return el.NewTemplate(tmpl, p.options()...)
}

// NewExprTemplate 编译单表达式模板（替代 el.NewExprTemplate）。
func NewExprTemplate(tmpl string) (*el.ExprTemplate, error) {
	return NewExprTemplateWithPolicy(CurrentPolicy(), tmpl)
}

// NewExprTemplateWithPolicy 按指定策略编译单表达式模板。
func NewExprTemplateWithPolicy(p Policy, tmpl string) (*el.ExprTemplate, error) {
	if err := p.check(tmpl); err != nil {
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
	if err := p.check(tmpl); err != nil {
		return nil, err
	}
	if p.Mode == ModeSafe {
		return el.NewMixedTemplateWithConfig(tmpl, &el.TemplateConfig{IncludeFunc: noopIncludeFoo})
	}
	return el.NewMixedTemplate(tmpl)
}
