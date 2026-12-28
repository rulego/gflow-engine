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

package service

import (
	"context"
	"fmt"
	"time"
)

// MessageCatalog 消息目录：按 locale + key 取文案，找不到时回落 defaultText。
type MessageCatalog interface {
	// Format 按 locale 取文案；找不到返回 defaultText（args 按 fmt.Sprintf 填充）。
	Format(locale, key, defaultText string, args ...any) string
}

// LocaleProvider 解析调用方语言环境；默认固定 "zh-CN"。
type LocaleProvider interface {
	Locale(ctx context.Context) string
}

// Clock 时钟与部署时区：Now 用于统计日切/周起点，Location 用于日期解析与展示。
// 不改变数据库时间列的存储时区语义。
type Clock interface {
	Now() time.Time
	Location(ctx context.Context) *time.Location
}

// DefaultMessageCatalog 默认消息目录：原样返回 defaultText（带参数时按 fmt.Sprintf 填充）。
type DefaultMessageCatalog struct{}

func (DefaultMessageCatalog) Format(locale, key, defaultText string, args ...any) string {
	if len(args) == 0 {
		return defaultText
	}
	return fmt.Sprintf(defaultText, args...)
}

// DefaultLocaleProvider 默认语言环境：固定简体中文。
type DefaultLocaleProvider struct{}

func (DefaultLocaleProvider) Locale(ctx context.Context) string { return defaultLocale }

// SystemClock 系统时钟：Now 返回配置时区下的当前时间，loc 为空回落进程本地时区。
type SystemClock struct {
	loc *time.Location
}

// NewSystemClock 创建系统时钟；loc 为 nil 时使用进程本地时区。
func NewSystemClock(loc *time.Location) Clock {
	if loc == nil {
		loc = time.Local
	}
	return &SystemClock{loc: loc}
}

func (c *SystemClock) Now() time.Time {
	return time.Now().In(c.location())
}

func (c *SystemClock) Location(ctx context.Context) *time.Location {
	return c.location()
}

func (c *SystemClock) location() *time.Location {
	if c != nil && c.loc != nil {
		return c.loc
	}
	return time.Local
}

const defaultLocale = "zh-CN"

var (
	defaultMessageCatalog MessageCatalog = DefaultMessageCatalog{}
	defaultLocaleProvider LocaleProvider = DefaultLocaleProvider{}
	defaultSystemClock    Clock          = &SystemClock{}
)

// 以下为可选 getter 接口：不直接扩展现有 WorkflowEngine 接口，避免破坏
// 宿主/测试自定义实现；未实现或返回 nil 时回落默认实现。
type messageCatalogProvider interface {
	GetMessageCatalog() MessageCatalog
}

type localeProviderGetter interface {
	GetLocaleProvider() LocaleProvider
}

type clockProvider interface {
	GetClock() Clock
}

// messageCatalogOf 取引擎消息目录，未注入/未实现时回落默认中文实现。
func messageCatalogOf(engine WorkflowEngine) MessageCatalog {
	if p, ok := engine.(messageCatalogProvider); ok {
		if c := p.GetMessageCatalog(); c != nil {
			return c
		}
	}
	return defaultMessageCatalog
}

// localeOf 取当前请求 locale，未注入/未实现时回落 "zh-CN"。
func localeOf(ctx context.Context, engine WorkflowEngine) string {
	if p, ok := engine.(localeProviderGetter); ok {
		if lp := p.GetLocaleProvider(); lp != nil {
			if loc := lp.Locale(ctx); loc != "" {
				return loc
			}
		}
	}
	return defaultLocale
}

// clockOf 取引擎时钟，未注入/未实现时回落系统时钟（进程本地时区）。
func clockOf(engine WorkflowEngine) Clock {
	if p, ok := engine.(clockProvider); ok {
		if c := p.GetClock(); c != nil {
			return c
		}
	}
	return defaultSystemClock
}
