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

package constants

import "strings"

// ReservedVarLayer 保留变量键所在层。
type ReservedVarLayer string

const (
	// ReservedLayerVariable 持久化在 instance/task variables 的引擎保留键
	ReservedLayerVariable ReservedVarLayer = "variable"
	// ReservedLayerMetadata RuleMsg metadata / 运行时上下文键
	ReservedLayerMetadata ReservedVarLayer = "metadata"
	// ReservedLayerDownstream 仅内部下传/单次运行，不落库
	ReservedLayerDownstream ReservedVarLayer = "downstream"
)

// ReservedVarSpec 单个保留变量键规格：Key 与 Prefix 二选一。
type ReservedVarSpec struct {
	Key      string // 精确键；前缀键为空
	Prefix   string // 前缀键；精确键为空
	Layer    ReservedVarLayer
	Writer   string // 写入方简述
	Stripped bool   // 是否在对外变量输出/合并时剥离
	// TaskMark 是否属于任务级引擎保留标记（isEngineReservedVarKey 口径）：
	// 审批提交/节点产出入口剥离、流转出口剥离、任务变量接口与实例变量接口禁写。
	// 其中 Stripped=true 的键在流转出口剥离；_starter 为 Stripped=false 的例外
	// （组织快照需下传沿用），只在入口剥离。
	TaskMark bool
	// InstanceReserved 是否禁止经实例变量接口（Set/RemoveProcessInstanceVariable）写入。
	InstanceReserved bool
	APIWritable      bool // 是否允许外部 API 写入（当前均 false）
}

// ReservedVars 引擎保留变量键全量注册表（单一真相源，键与 constants.go 常量一一对应）。
var ReservedVars = []ReservedVarSpec{
	// ---- 变量层：审批协议输入键 ----
	{Key: VarsApproved, Layer: ReservedLayerVariable, Writer: "CompleteWithApproval / CompleteTask 审批协议"},
	{Key: VarsComment, Layer: ReservedLayerVariable, Writer: "CompleteWithApproval / CompleteTask 审批协议"},

	// ---- 变量层：任务级引擎保留标记（随任务行归档，不下传） ----
	{Key: VarsProxyOperator, Layer: ReservedLayerVariable, Writer: "管理员代审出票", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsProxyTime, Layer: ReservedLayerVariable, Writer: "管理员代审出票", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsFallbackPolicy, Layer: ReservedLayerVariable, Writer: "审批人为空兜底", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsFallbackFrom, Layer: ReservedLayerVariable, Writer: "审批人为空兜底", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsFallbackReason, Layer: ReservedLayerVariable, Writer: "审批人为空兜底", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsFallbackTime, Layer: ReservedLayerVariable, Writer: "审批人为空兜底", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsSignAddedBy, Layer: ReservedLayerVariable, Writer: "加签子任务标记", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsTransferFrom, Layer: ReservedLayerVariable, Writer: "转办留痕", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsTransferReason, Layer: ReservedLayerVariable, Writer: "转办留痕", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsTransferTime, Layer: ReservedLayerVariable, Writer: "转办留痕", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsForwardBy, Layer: ReservedLayerVariable, Writer: "转办轨迹行", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsForwardTo, Layer: ReservedLayerVariable, Writer: "转办轨迹行", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsTraceOperator, Layer: ReservedLayerVariable, Writer: "协办/归还/改派轨迹行", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsTraceTarget, Layer: ReservedLayerVariable, Writer: "协办/归还/改派轨迹行", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Prefix: VarsReassignPrefix, Layer: ReservedLayerVariable, Writer: "改派留痕", Stripped: true, TaskMark: true, InstanceReserved: true},

	// ---- 变量层：实例级引擎保留键 ----
	{Key: VarsRecallCount, Layer: ReservedLayerVariable, Writer: "收回计数", Stripped: true, InstanceReserved: true},
	{Prefix: VarsAIRestartPrefix, Layer: ReservedLayerVariable, Writer: "AI 节点重走计数", Stripped: true, InstanceReserved: true},
	{Prefix: VarsAIOutputPrefix, Layer: ReservedLayerVariable, Writer: "AI 节点输出缓存", Stripped: true, InstanceReserved: true},
	{Key: VarsStarter, Layer: ReservedLayerVariable, Writer: "发起人组织快照", TaskMark: true, InstanceReserved: true},
	{Key: VarsStarterResubmit, Layer: ReservedLayerVariable, Writer: "退回发起人待修改标记", Stripped: true, TaskMark: true, InstanceReserved: true},
	{Key: VarsChildEndReason, Layer: ReservedLayerVariable, Writer: "子流程失败回传父实例", Stripped: true, InstanceReserved: true},
	{Key: VarsSubProcessParentNode, Layer: ReservedLayerVariable, Writer: "启动子流程时记录父节点", Stripped: true, InstanceReserved: true},
	{Key: VarsWaitTaskSignal, Layer: ReservedLayerVariable, Writer: "waitTask 建行时写入信号名", Stripped: true, TaskMark: true, InstanceReserved: true},

	// ---- metadata / 运行时层（来自 constants.go 的 Key* 常量） ----
	{Key: string(KeyCurrentUser), Layer: ReservedLayerMetadata, Writer: "请求上下文当前用户"},
	{Key: KeyTaskID, Layer: ReservedLayerMetadata, Writer: "任务创建/恢复写入 metadata"},
	{Key: KeyInstanceID, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyProcessID, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyProcessKey, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyBusinessKey, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyOwner, Layer: ReservedLayerMetadata, Writer: "流程驱动信封（发起人）"},
	{Key: KeyOperator, Layer: ReservedLayerMetadata, Writer: "API 驱动注入操作人"},
	{Key: KeyOnBehalfOf, Layer: ReservedLayerMetadata, Writer: "代审被代人下传"},
	{Key: KeyAssignee, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyTenantID, Layer: ReservedLayerMetadata, Writer: "流程驱动信封"},
	{Key: KeyDescription, Layer: ReservedLayerMetadata, Writer: "节点附加信息描述"},
	{Key: string(KeyCallingMode), Layer: ReservedLayerMetadata, Writer: "内部调用模式标记"},
	{Key: KeyDelayOffsetMs, Layer: ReservedLayerMetadata, Writer: "delay 节点恢复偏移"},
	{Key: KeySequentialAssignees, Layer: ReservedLayerMetadata, Writer: "顺序审批待创建审批人缓存"},
	{Key: KeyEndExecLock, Layer: ReservedLayerMetadata, Writer: "end 节点去重锁"},
	{Key: KeyForkResume, Layer: ReservedLayerMetadata, Writer: "分支恢复消息标记"},
	{Key: KeyForkResumeHop, Layer: ReservedLayerMetadata, Writer: "越过节点续流标记"},
}

// IsReservedVarKey 判断键是否为引擎保留键（精确键或前缀键族）。
func IsReservedVarKey(key string) bool {
	_, ok := ReservedVarSpecOf(key)
	return ok
}

// IsReservedVarKeyInLayer 判断键是否为指定层的保留键；layer 为空匹配所有层。
func IsReservedVarKeyInLayer(key string, layer ReservedVarLayer) bool {
	spec, ok := ReservedVarSpecOf(key)
	if !ok {
		return false
	}
	return layer == "" || spec.Layer == layer
}

// IsTaskMarkVarKey 判断键是否为任务级保留标记（isEngineReservedVarKey 口径）。
func IsTaskMarkVarKey(key string) bool {
	spec, ok := ReservedVarSpecOf(key)
	return ok && spec.TaskMark
}

// IsInstanceReservedVarKey 判断键是否禁止经实例变量接口写入。
func IsInstanceReservedVarKey(key string) bool {
	spec, ok := ReservedVarSpecOf(key)
	return ok && spec.InstanceReserved
}

// TaskMarkExactKeys 返回任务级保留标记的精确键（前缀族不展开）；includeStarter
// 为 false 时排除沿用下传的 _starter 组织快照。
func TaskMarkExactKeys(includeStarter bool) []string {
	keys := make([]string, 0, len(ReservedVars))
	for _, spec := range ReservedVars {
		if !spec.TaskMark || spec.Key == "" {
			continue
		}
		if !includeStarter && spec.Key == VarsStarter {
			continue
		}
		keys = append(keys, spec.Key)
	}
	return keys
}

// ReservedVarSpecOf 返回键命中的保留键规格；未命中返回 false。
func ReservedVarSpecOf(key string) (ReservedVarSpec, bool) {
	for _, spec := range ReservedVars {
		if spec.Key != "" && key == spec.Key {
			return spec, true
		}
		if spec.Prefix != "" && strings.HasPrefix(key, spec.Prefix) {
			return spec, true
		}
	}
	return ReservedVarSpec{}, false
}

// StripReservedVars 返回去除保留键的新 map（不修改输入）；layer 为空时匹配所有层。
// 只剥离 Spec.Stripped=true 的键（如 _starter 组织快照需保留沿用）。
func StripReservedVars(vars map[string]any, layer ReservedVarLayer) map[string]any {
	if vars == nil {
		return nil
	}
	out := make(map[string]any, len(vars))
	for k, v := range vars {
		spec, ok := ReservedVarSpecOf(k)
		if ok && spec.Stripped && (layer == "" || spec.Layer == layer) {
			continue
		}
		out[k] = v
	}
	return out
}
