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

package config

import (
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/types/constants"
)

// Config 应用配置。
// 引擎以库形态嵌入宿主应用：配置结构由宿主构造后经
// service.WorkflowEngineBuilder.SetConfig 注入；从文件/环境变量加载配置
// 属宿主职责，引擎不做：内置的配置加载对未绑定的环境变量会静默失效，
// 且失败时 panic，不适合库形态的引擎。

type Config struct {
	Database *DatabaseConfig `json:"database" yaml:"database"`
	Server   *ServerConfig   `json:"server" yaml:"server"`
	Logging  *LoggingConfig  `json:"logging" yaml:"logging"`
	// StrictTenantMembershipCheck 严格模式：宿主注入的 IdentityService 未实现
	// TenantMembershipChecker 可选接口时，转派目标/startProcess 发起人/ccTask 抄送人的
	// 跨租户归属校验整体跳过。默认 false 仅记启动告警；置 true 则引擎启动即失败。
	// 多租户部署建议开启；单租户部署保持默认。
	StrictTenantMembershipCheck bool `json:"strict_tenant_membership_check" yaml:"strict_tenant_membership_check"`
	// TimeZone 引擎时钟/展示时区（IANA 名称，如 Asia/Shanghai）；空=进程本地时区。
	// 只用于统计日切、周/月起点、表单日期解析与展示，不改变数据库时间列的存储口径。
	// 非法值在 Start 初始化服务时拒绝启动。
	TimeZone string `json:"time_zone" yaml:"time_zone"`
	// Limits 业务上限与默认值配置（可选）；nil 表示全部使用 DefaultLimits()。
	// 默认值与 1.6.0 前内置常量完全一致，不配置时行为不变。
	Limits *Limits `json:"limits" yaml:"limits"`
	// Security 安全边界配置（可选）；nil 等价于 compat 默认值（ELMode=compat、无节点白名单）。
	Security *SecurityConfig `json:"security" yaml:"security"`
}

// SecurityConfig 安全边界配置（D17/D29）。
type SecurityConfig struct {
	// ELMode EL 模板能力模式：""/compat（默认，保持现状）/ safe（拒绝 env./include/fileExists）。
	// 非法值在 Start 报错。
	ELMode string `json:"el_mode" yaml:"el_mode"`
	// AllowedNodeTypes 节点类型白名单；为空=全部注册节点类型允许（兼容）。
	// 非空时部署/更新定义与运行时装载均拒绝不在白名单的节点类型（返回 ErrValidation）。
	AllowedNodeTypes []string `json:"allowed_node_types" yaml:"allowed_node_types"`
}

// Limits 引擎业务上限与默认值。各字段 <=0 采用默认值，负数在 Validate 中拒绝。
// 默认值与内置常量一致（D8 配置外置，默认行为不变）。
type Limits struct {
	MaxRecallCountPerInstance    int           `json:"max_recall_count_per_instance" yaml:"max_recall_count_per_instance"`       // 默认 20
	NodeRetryMax                 int           `json:"node_retry_max" yaml:"node_retry_max"`                                     // 默认 5
	HTTPCallDefaultRetryCount    int           `json:"http_call_default_retry_count" yaml:"http_call_default_retry_count"`       // 默认 3
	ServiceTaskDefaultRetryCount int           `json:"service_task_default_retry_count" yaml:"service_task_default_retry_count"` // 默认 2
	NodeRetryBackoffUnit         time.Duration `json:"node_retry_backoff_unit" yaml:"node_retry_backoff_unit"`                   // 默认 1s
	MaxToStarterRestarts         int           `json:"max_to_starter_restarts" yaml:"max_to_starter_restarts"`                   // 默认 3
	MaxSubProcessDepth           int           `json:"max_sub_process_depth" yaml:"max_sub_process_depth"`                       // 默认 10
	StuckInstanceBatchLimit      int           `json:"stuck_instance_batch_limit" yaml:"stuck_instance_batch_limit"`             // 默认 500
	FormStatsMaxInstances        int64         `json:"form_stats_max_instances" yaml:"form_stats_max_instances"`                 // 默认 50000
	FormSnapshotMaxBytes         int           `json:"form_snapshot_max_bytes" yaml:"form_snapshot_max_bytes"`                   // 默认 256*1024
	MaxActionAttachments         int           `json:"max_action_attachments" yaml:"max_action_attachments"`                     // 默认 10
	MaxAttachmentBytes           int64         `json:"max_attachment_bytes" yaml:"max_attachment_bytes"`                         // 默认 50<<20
	HTTPCallDefaultTimeoutMs     int           `json:"http_call_default_timeout_ms" yaml:"http_call_default_timeout_ms"`         // 默认 10000
	AIAgentDefaultTimeoutSec     int           `json:"ai_agent_default_timeout_sec" yaml:"ai_agent_default_timeout_sec"`         // 默认 120
}

// DefaultLimits 返回与 1.6.0 前内置常量一致的默认上限配置。
func DefaultLimits() Limits {
	return Limits{
		MaxRecallCountPerInstance:    constants.MaxRecallCountPerInstance,
		NodeRetryMax:                 constants.NodeRetryMax,
		HTTPCallDefaultRetryCount:    constants.HttpCallDefaultRetryCount,
		ServiceTaskDefaultRetryCount: constants.ServiceTaskDefaultRetryCount,
		NodeRetryBackoffUnit:         time.Second,
		MaxToStarterRestarts:         3,
		MaxSubProcessDepth:           10,
		StuckInstanceBatchLimit:      500,
		FormStatsMaxInstances:        50000,
		FormSnapshotMaxBytes:         256 * 1024,
		MaxActionAttachments:         10,
		MaxAttachmentBytes:           int64(50) << 20,
		HTTPCallDefaultTimeoutMs:     10000,
		AIAgentDefaultTimeoutSec:     120,
	}
}

// WithDefaults 把 <=0 的字段回落为默认值（不修改接收者）。
func (l Limits) WithDefaults() Limits {
	d := DefaultLimits()
	if l.MaxRecallCountPerInstance <= 0 {
		l.MaxRecallCountPerInstance = d.MaxRecallCountPerInstance
	}
	if l.NodeRetryMax <= 0 {
		l.NodeRetryMax = d.NodeRetryMax
	}
	if l.HTTPCallDefaultRetryCount <= 0 {
		l.HTTPCallDefaultRetryCount = d.HTTPCallDefaultRetryCount
	}
	if l.ServiceTaskDefaultRetryCount <= 0 {
		l.ServiceTaskDefaultRetryCount = d.ServiceTaskDefaultRetryCount
	}
	if l.NodeRetryBackoffUnit <= 0 {
		l.NodeRetryBackoffUnit = d.NodeRetryBackoffUnit
	}
	if l.MaxToStarterRestarts <= 0 {
		l.MaxToStarterRestarts = d.MaxToStarterRestarts
	}
	if l.MaxSubProcessDepth <= 0 {
		l.MaxSubProcessDepth = d.MaxSubProcessDepth
	}
	if l.StuckInstanceBatchLimit <= 0 {
		l.StuckInstanceBatchLimit = d.StuckInstanceBatchLimit
	}
	if l.FormStatsMaxInstances <= 0 {
		l.FormStatsMaxInstances = d.FormStatsMaxInstances
	}
	if l.FormSnapshotMaxBytes <= 0 {
		l.FormSnapshotMaxBytes = d.FormSnapshotMaxBytes
	}
	if l.MaxActionAttachments <= 0 {
		l.MaxActionAttachments = d.MaxActionAttachments
	}
	if l.MaxAttachmentBytes <= 0 {
		l.MaxAttachmentBytes = d.MaxAttachmentBytes
	}
	if l.HTTPCallDefaultTimeoutMs <= 0 {
		l.HTTPCallDefaultTimeoutMs = d.HTTPCallDefaultTimeoutMs
	}
	if l.AIAgentDefaultTimeoutSec <= 0 {
		l.AIAgentDefaultTimeoutSec = d.AIAgentDefaultTimeoutSec
	}
	return l
}

// Validate 校验上限配置：任何字段为负数即拒绝。
func (l Limits) Validate() error {
	checks := []struct {
		name string
		val  int64
	}{
		{"max_recall_count_per_instance", int64(l.MaxRecallCountPerInstance)},
		{"node_retry_max", int64(l.NodeRetryMax)},
		{"http_call_default_retry_count", int64(l.HTTPCallDefaultRetryCount)},
		{"service_task_default_retry_count", int64(l.ServiceTaskDefaultRetryCount)},
		{"node_retry_backoff_unit", int64(l.NodeRetryBackoffUnit)},
		{"max_to_starter_restarts", int64(l.MaxToStarterRestarts)},
		{"max_sub_process_depth", int64(l.MaxSubProcessDepth)},
		{"stuck_instance_batch_limit", int64(l.StuckInstanceBatchLimit)},
		{"form_stats_max_instances", l.FormStatsMaxInstances},
		{"form_snapshot_max_bytes", int64(l.FormSnapshotMaxBytes)},
		{"max_action_attachments", int64(l.MaxActionAttachments)},
		{"max_attachment_bytes", l.MaxAttachmentBytes},
		{"http_call_default_timeout_ms", int64(l.HTTPCallDefaultTimeoutMs)},
		{"ai_agent_default_timeout_sec", int64(l.AIAgentDefaultTimeoutSec)},
	}
	for _, c := range checks {
		if c.val < 0 {
			return fmt.Errorf("limits.%s must be >= 0, got %d", c.name, c.val)
		}
	}
	return nil
}

// DatabaseConfig 数据库配置
type DatabaseConfig struct {
	Driver string `json:"driver" yaml:"driver"`
	Dsn    string `json:"dsn" yaml:"dsn"`
	// MaxOpenConns 最大打开连接数；<=0 时由引擎取驱动默认值
	MaxOpenConns int `json:"max_open_conns" yaml:"max_open_conns"`
	// MaxIdleConns 最大空闲连接数；<=0 时由引擎取驱动默认值
	MaxIdleConns int `json:"max_idle_conns" yaml:"max_idle_conns"`
	// ConnMaxLifetime 连接最长复用时长；0 表示不限制。云数据库/代理会在服务端
	// 静默掐断长连接，生产环境建议显式设置（如 30m）。
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime" yaml:"conn_max_lifetime"`
}

// ServerConfig 服务器配置（引擎本体不启 HTTP 服务；供宿主复用同一份配置文件）
type ServerConfig struct {
	Host         string        `json:"host" yaml:"host"`
	Port         int           `json:"port" yaml:"port"`
	ReadTimeout  time.Duration `json:"read_timeout" yaml:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout" yaml:"write_timeout"`
}

// LoggingConfig 日志配置（引擎仅消费 Level；其余字段供宿主日志设施使用）
type LoggingConfig struct {
	Level      string `json:"level" yaml:"level"`
	Format     string `json:"format" yaml:"format"`
	Output     string `json:"output" yaml:"output"`
	FilePath   string `json:"file_path" yaml:"file_path"`
	MaxSize    int    `json:"max_size" yaml:"max_size"`
	MaxBackups int    `json:"max_backups" yaml:"max_backups"`
	MaxAge     int    `json:"max_age" yaml:"max_age"`
	Compress   bool   `json:"compress" yaml:"compress"`
}

// DefaultConfig 返回一份可用的默认配置（本地 PostgreSQL）。
// 仅作开发起点：生产部署必须替换 DSN 并按需调整连接池参数。
func DefaultConfig() *Config {
	return &Config{
		Database: &DatabaseConfig{
			Driver:          "postgres",
			Dsn:             "host=127.0.0.1 user=postgres password=postgres dbname=gflow port=5432 sslmode=disable TimeZone=UTC",
			MaxOpenConns:    25,
			MaxIdleConns:    5,
			ConnMaxLifetime: 30 * time.Minute,
		},
		Server: &ServerConfig{
			Host:         "0.0.0.0",
			Port:         8080,
			ReadTimeout:  time.Second * 30,
			WriteTimeout: time.Second * 30,
		},
		Logging: &LoggingConfig{
			Level:      "info",
			Format:     "json",
			Output:     "stdout",
			FilePath:   "./logs/app.log",
			MaxSize:    100,
			MaxBackups: 3,
			MaxAge:     7,
			Compress:   true,
		},
	}
}

// Validate 验证配置：引擎启动的最小集合是数据库三要素。
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("config is nil")
	}
	if c.Database == nil {
		return fmt.Errorf("database config is required")
	}
	if c.Database.Driver == "" {
		return fmt.Errorf("database driver is required")
	}
	if c.Database.Dsn == "" {
		return fmt.Errorf("database dsn is required")
	}
	if c.Limits != nil {
		if err := c.Limits.Validate(); err != nil {
			return fmt.Errorf("limits: %w", err)
		}
	}
	return nil
}
