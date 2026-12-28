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

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/types/dto"
)

// FieldAccess 表单字段访问级别（对齐现有 formPermissions 取值）。
type FieldAccess string

const (
	FieldAccessRead   FieldAccess = "r"
	FieldAccessWrite  FieldAccess = "w"
	FieldAccessHidden FieldAccess = "h"
)

// FormPolicyInput 表单策略输入快照。NodeConfig/ProcessConfig 为 DSL 节点/流程
// additionalInfo 的只读快照（opaque，由调用方预拷贝）。
type FormPolicyInput struct {
	TenantID   string
	Actor      Actor
	ProcessID  string
	InstanceID string
	TaskID     string
	NodeID     string
	TaskType   string
	Action     string // start/approve/reject/complete/return/resubmit/detail/cc...
	FormKey    string
	// FormSchema 调用方预解析的表单 schema 快照（内联或宿主 resolver 取回；可 nil）
	FormSchema []byte
	// Variables 当前流程/任务变量快照
	Variables     map[string]any
	NodeConfig    map[string]any
	ProcessConfig map[string]any
}

// FieldChange 单个表单字段的变化记录（时间线修改标记）。
type FieldChange struct {
	Key      string
	OldValue any
	NewValue any
	Access   FieldAccess
}

// StartPolicyInput 流程级发起范围（starterScope 等）校验输入。
type StartPolicyInput struct {
	TenantID      string
	Actor         Actor
	ProcessID     string
	ProcessConfig map[string]any
	Variables     map[string]any
}

// FormPolicy 表单策略 SPI：compat 默认走旧内置逻辑，spi 由宿主策略接管。
//
// 调用约束：FilterVariables / AllowedActions / NormalizeStartVariables 会在业务入口
// 或实例行锁事务内被调用，实现必须为纯函数——不得访问数据库、外部接口或回调引擎；
// 所需数据由 FormPolicyInput（含预取 schema/配置快照）提供。
type FormPolicy interface {
	// FilterVariables 字段级可写过滤：返回过滤后的变量与只读权限表。
	// 注意：本方法在实例行锁事务内被调用（CompleteWithApproval / 变量接口），
	// 实现必须纯函数、不得访问数据库/外部接口/回调引擎；需要的数据从 FormPolicyInput 取。
	FilterVariables(ctx context.Context, in FormPolicyInput, vars map[string]any) (filtered map[string]any, readonly map[string]FieldAccess, err error)
	// NormalizeStartVariables 发起/重提前归一化；changed=false 时调用方保持原 JSON 不重写。
	// 注意：在实例行锁事务内被调用，实现必须纯函数、不得 IO。
	NormalizeStartVariables(ctx context.Context, in FormPolicyInput, vars map[string]any) (normalized map[string]any, changed bool)
	// AllowedActions 动作开关（节点/流程 actionPermissions、uploadAttachment 等）：
	// 服务端强校验与详情按钮共用。需同时支持事务外入口校验与事务内复核
	//（引擎传入已解析配置，不要求 SPI 再查库）。
	// 注意：在实例行锁事务内被调用，实现必须纯函数、不得 IO。
	AllowedActions(ctx context.Context, in FormPolicyInput) (map[string]bool, error)
	// ReadonlyFields 详情/抄送只读字段权限（展示侧，不含展示文案）。
	ReadonlyFields(ctx context.Context, in FormPolicyInput) (map[string]FieldAccess, error)
	// CheckStartAllowed 流程级发起范围（starterScope 等）：未注入时默认允许。
	CheckStartAllowed(ctx context.Context, in StartPolicyInput) error
	// DiffVariables 表单快照字段差异（时间线修改标记）；未注入时返回空。
	DiffVariables(ctx context.Context, in FormPolicyInput, prev, cur map[string]any) []FieldChange
}

// NoopFormPolicy 默认空实现：不限制、不过滤、不做差异比对。
// 注意：spi 模式下若注入 NoopFormPolicy 将放开全部字段权限，仅用于过渡/测试。
type NoopFormPolicy struct{}

func (NoopFormPolicy) FilterVariables(ctx context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
	return vars, nil, nil
}

func (NoopFormPolicy) NormalizeStartVariables(ctx context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	return vars, false
}

func (NoopFormPolicy) AllowedActions(ctx context.Context, in FormPolicyInput) (map[string]bool, error) {
	return map[string]bool{}, nil
}

func (NoopFormPolicy) ReadonlyFields(ctx context.Context, in FormPolicyInput) (map[string]FieldAccess, error) {
	return map[string]FieldAccess{}, nil
}

func (NoopFormPolicy) CheckStartAllowed(ctx context.Context, in StartPolicyInput) error { return nil }

func (NoopFormPolicy) DiffVariables(ctx context.Context, in FormPolicyInput, prev, cur map[string]any) []FieldChange {
	return nil
}

// AttachmentPolicy 附件策略 SPI：spi 模式由宿主策略接管。
type AttachmentPolicy interface {
	// ResolveFieldKey 返回表单变量中附件字段键，未注入默认 "attachments"。
	ResolveFieldKey(ctx context.Context, in FormPolicyInput) string
	// ValidateRefs 校验动作附件引用（数量/大小/路径归属），由宿主实现。
	ValidateRefs(ctx context.Context, in FormPolicyInput, refs []dto.ApprovalAttachment) error
}

// NoopAttachmentPolicy 默认附件策略：附件字段键保持既有约定 "attachments"，
// 引用校验复用默认规则（数量/大小/字段完整/path 租户前缀）。
type NoopAttachmentPolicy struct{}

func (NoopAttachmentPolicy) ResolveFieldKey(ctx context.Context, in FormPolicyInput) string {
	return "attachments"
}

func (NoopAttachmentPolicy) ValidateRefs(ctx context.Context, in FormPolicyInput, refs []dto.ApprovalAttachment) error {
	return validateDefaultAttachmentRefs(in.TenantID, refs, DefaultLimits())
}

// FormPolicyMode 表单策略模式取值。
const (
	// FormPolicyModeCompat 默认：沿用 1.x 内置旧逻辑（兼容期至 2.0）。
	FormPolicyModeCompat = "compat"
	// FormPolicyModeShadow 影子比对：业务始终执行 compat 旧逻辑并返回 compat 结果，
	// 同步调用注入策略并比较两侧结果（差异/错误/panic 只上报指标与日志，不阻断业务）。
	FormPolicyModeShadow = "shadow"
	// FormPolicyModeSPI 由宿主注入的 FormPolicy 接管；Builder 校验必须注入非 nil 策略。
	FormPolicyModeSPI = "spi"
)

// 可选 getter 接口：不直接扩展 WorkflowEngine 接口，未实现时回落 Noop/compat。
type formPolicyProvider interface {
	GetFormPolicy() FormPolicy
}

type attachmentPolicyProvider interface {
	GetAttachmentPolicy() AttachmentPolicy
}

type formPolicyModeProvider interface {
	GetFormPolicyMode() string
}

// formPolicyOf 取引擎表单策略，未注入/未实现时回落 NoopFormPolicy。
func formPolicyOf(engine WorkflowEngine) FormPolicy {
	if p, ok := engine.(formPolicyProvider); ok {
		if policy := p.GetFormPolicy(); policy != nil {
			return policy
		}
	}
	return NoopFormPolicy{}
}

// defaultAttachmentPolicy 未注入宿主附件策略时的默认实现：字段键保持既有约定，
// 引用校验按引擎实际 limits 执行（NoopAttachmentPolicy 写死 DefaultLimits，
// 在配置收窄过上限的部署里会失真）。
type defaultAttachmentPolicy struct {
	limits config.Limits
}

func (defaultAttachmentPolicy) ResolveFieldKey(ctx context.Context, in FormPolicyInput) string {
	return "attachments"
}

func (p defaultAttachmentPolicy) ValidateRefs(ctx context.Context, in FormPolicyInput, refs []dto.ApprovalAttachment) error {
	return validateDefaultAttachmentRefs(in.TenantID, refs, p.limits)
}

// isNoopAttachmentPolicy 识别未注入占位实现（值或指针形态）。
func isNoopAttachmentPolicy(policy AttachmentPolicy) bool {
	switch policy.(type) {
	case NoopAttachmentPolicy, *NoopAttachmentPolicy:
		return true
	}
	return false
}

// attachmentPolicyOf 取引擎附件策略；未注入或返回 Noop 时回落按引擎 limits
// 执行的默认策略。
func attachmentPolicyOf(engine WorkflowEngine) AttachmentPolicy {
	if p, ok := engine.(attachmentPolicyProvider); ok {
		if policy := p.GetAttachmentPolicy(); policy != nil && !isNoopAttachmentPolicy(policy) {
			return policy
		}
	}
	return defaultAttachmentPolicy{limits: limitsOf(engine)}
}

// hasInjectedAttachmentPolicy 是否注入了真实宿主附件策略：spi 模式漏注入时
// 走默认校验必须读 limitsOf(engine) 与任务租户，不能落入 NoopAttachmentPolicy
// 写死的 DefaultLimits（会忽略部署配置的附件上限）。引擎未注入时会返回非 nil
// 的 NoopAttachmentPolicy 占位，这里要把它识别为未注入。
func hasInjectedAttachmentPolicy(engine WorkflowEngine) bool {
	p, ok := engine.(attachmentPolicyProvider)
	if !ok {
		return false
	}
	policy := p.GetAttachmentPolicy()
	return policy != nil && !isNoopAttachmentPolicy(policy)
}

// formPolicyModeOf 取表单策略模式，未注入/未实现时回落 compat。
func formPolicyModeOf(engine WorkflowEngine) string {
	if p, ok := engine.(formPolicyModeProvider); ok {
		if mode := p.GetFormPolicyMode(); mode != "" {
			return mode
		}
	}
	return FormPolicyModeCompat
}
