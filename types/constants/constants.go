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

// ContextKey 类型化 context key：context 以 interface{} 为 key，
// 裸 string 键易与其他包冲突（staticcheck SA1029）
type ContextKey string

const (
	// KeyCurrentUser 当前用户（ctx 携带 *service.Actor；也作 metadata 键读取）
	KeyCurrentUser ContextKey = "current_user"
	// KeyTaskID 任务ID
	KeyTaskID = "task_id"
	// KeyInstanceID 实例ID
	KeyInstanceID = "instance_id"
	// KeyProcessID 流程ID
	KeyProcessID = "process_id"
	// KeyProcessKey 流程定义Key
	KeyProcessKey = "process_key"
	// KeyBusinessKey 业务Key
	KeyBusinessKey = "business_key"
	// KeyOwner 拥有者
	KeyOwner = "owner"
	// KeyOperator 链元数据里的实际操作人（用户ID）。OnMsg 不透传执行 ctx，
	// 操作人由 API 驱动在 executeNextLocked 注入，驳回等审批事件回读，
	// 操作审计才能落到真实操作人。
	KeyOperator = "operator"
	// KeyOnBehalfOf 链元数据里的代审被代人（用户ID）。代审的驳回/终止级联在
	// rulego 节点里派发，RuleContext 不携带调用链 ctx，被代人只能随链元数据
	// 下传回读（与 KeyOperator 同机制），代审通知才不会在驳回方向断链。
	KeyOnBehalfOf = "on_behalf_of"
	// KeyAssignee 受理人
	KeyAssignee = "assignee"
	// KeyTenantID 租户ID
	KeyTenantID = "tenant_id"
	// KeyDescription 描述
	KeyDescription = "description"
	// KeyCallingMode 调用模式标记（API / Internal），CompleteWithApproval
	// 据此决定是否强制 assignee 身份校验
	KeyCallingMode ContextKey = "calling_mode"
	// KeyDelayOffsetMs 延迟节点恢复偏移（毫秒）。delay 节点 OnMsg 读取此键
	// 跳过已等待的时间，避免恢复后从头重新计时。参照 rulego delay_node.go。
	KeyDelayOffsetMs = "_delayOffsetMs"
	// KeySequentialAssignees 顺序审批待创建审批人缓存键：userTask 节点把审批人
	// 列表写入任务变量，后续 OnMsg 按同一顺序创建下一个任务（多份缓存取最长一份）。
	KeySequentialAssignees = "_sequentialAssignees"
	// KeyEndExecLock end 节点去重锁值。并发审批（fork-join 恢复 / 或签）会让
	// end 节点被并发 OnMsg 多次；TaskCreator 用 TryLock 抢到锁的那次执行把
	// 锁值写入 metadata，After 据此识别"本次是首次执行"，其余重复执行跳过
	// 任务创建与 CompleteProcessInstance 等副作用。
	KeyEndExecLock = "end_exec_lock"
	// KeyForkResume 分支恢复消息标记：multi-node 恢复驱动里执行的节点跳过合流恢复
	// 判定——恢复就是合流判定的一次执行，重复触发只会再跑一遍恢复。
	KeyForkResume = "_forkResume"
	// KeyForkResumeHop 越过节点续流的标记，值为被越过的节点 ID。TaskCreator.After
	// 只对这个节点跳过任务完成：它的任务早已完成，借它的出边只是为了把消息
	// 送进 join。
	KeyForkResumeHop = "_forkResumeHop"
)

const (
	// VarsApproved 审批结果约定键：写入任务变量后由 Complete 消费——
	// true 按通过推进、false 按拒绝处理，完成时该键从流程变量中移除
	VarsApproved = "approved"
	// VarsComment 审批意见约定键：与 VarsApproved 一样在完成后被移除并落入审批记录
	VarsComment = "comment"
	// VarsProxyOperator 管理员代审出票时写入的任务变量，值为代审管理员 userId。
	// recall 守卫据此拦截被代审票的收回，时间线据此显示「由 X 代审」。
	// 任务级审计数据：只随任务行归档存续，不得作为流程变量下传——下游任务
	// 沾上会被误标代审、误拦收回（complete 通道出口有 stripReservedTaskVars 剥离）。
	VarsProxyOperator = "proxy_operator"
	// VarsProxyTime 代审时间（TimeFormatLayout 文本），与 VarsProxyOperator 同次写入
	VarsProxyTime = "proxy_time"
	// VarsFallbackPolicy/FallbackFrom/FallbackReason/FallbackTime 审批人为空兜底的
	// 留痕四件套（applyFallbackVars 写入）。与代审标记同属引擎保留键：只允许
	// 引擎写入，API 审批提交的同名变量在合并前剥除，防止伪造兜底标记把
	// "审批人恰为发起人"的常规任务骗进自动通过钩子。
	VarsFallbackPolicy = "fallback_policy"
	VarsFallbackFrom   = "fallback_from"
	VarsFallbackReason = "fallback_reason"
	// VarsFallbackTime 兜底时刻，TimeFormatLayout 文本（与 VarsTransferTime 同口径）
	VarsFallbackTime = "fallback_time"
	// VarsSignAddedBy 加签子任务记录的加签操作人：减签时据此限制带标记的子任务
	// 只能由加签人本人移除（流程配置的会签子任务无标记，不受此限）。引擎保留键，
	// 审批提交/变量 API 同名键一律剥离，防伪造标记转嫁加签归属
	VarsSignAddedBy = "sign_added_by"
	// VarsTransferFrom 转办前处理人（transferInternal 写入）：时间线据此渲染「由 X 转办」
	// VarsTransferReason 转办理由，随 Transfer 请求原文存入
	// VarsTransferTime 转办时间（TimeFormatLayout 文本），与上述两键同次写入。
	// 三者同属引擎保留键：只随任务行归档存续，不得作为流程变量下传，
	// 审批提交/变量 API 同名键一律剥离，防伪造转办痕迹
	VarsTransferFrom   = "transfer_from"
	VarsTransferReason = "transfer_reason"
	VarsTransferTime   = "transfer_time"
	// VarsForwardBy/To 转办轨迹行（task_type=forward）记录的转办操作人与接手人：
	// 时间线据此渲染「已转办」节点的处理人。只随归档行存续，不入活任务变量
	VarsForwardBy = "forward_by"
	VarsForwardTo = "forward_to"
	// VarsTraceOperator/VarsTraceTarget 协办/归还/改派轨迹行（task_type=
	// delegate/reassign）记录的操作人与目标人：协办行操作人=原审批人、目标人=协办人，
	// 收回行操作人=原审批人、目标人=被收回的协办人，归还行操作人=归还人，改派行
	// 操作人=改派发起人、目标人=新受理人；只随归档行存续，不入活任务变量
	VarsTraceOperator = "trace_operator"
	VarsTraceTarget   = "trace_target"
	// VarsReassignPrefix 改派（Reassign/交接改派）留痕键前缀：五件套由
	// applyReassign 写入任务变量，随行归档；与代审/兜底/转办留痕同属引擎保留键，
	// 审批提交与流转出口按前缀整体剥离
	VarsReassignPrefix   = "reassign_"
	VarsReassignOperator = VarsReassignPrefix + "operator"
	VarsReassignFrom     = VarsReassignPrefix + "from"
	VarsReassignTo       = VarsReassignPrefix + "to"
	VarsReassignReason   = VarsReassignPrefix + "reason"
	VarsReassignTime     = VarsReassignPrefix + "time"
	// VarsRecallCount 实例变量里的累计收回次数，达到 MaxRecallCountPerInstance
	// 后拒绝继续收回，防止收回→重投→再收回循环骚扰后续审批人
	VarsRecallCount = "_recallCount"
	// VarsAIRestartPrefix AI 拒绝退回发起人的重走计数键前缀：ai_restart_<nodeId>，
	// 值为该节点本轮重走已执行次数，达到上限后强制终止实例。引擎保留键——经实例
	// 变量 API 改写/清零会重置防循环闸或提前触发终止。
	VarsAIRestartPrefix = "ai_restart_"
	// VarsAIOutputPrefix AI 节点结果缓存键前缀：ai_out_<nodeId>，值为
	// {in:输入指纹,out:输出}。外部预埋同指纹缓存可绕过 LLM 直接取得裁决结果。
	VarsAIOutputPrefix = "ai_out_"
	// VarsStarter 发起人主部门路径快照，随实例变量持久化并在驱动时覆盖任务副本。
	VarsStarter = "_starter"
	// VarsStarterResubmit 发起人「待修改」任务的标记键：流程被退回发起人时建的任务行
	// 带此键，值为退回原因。重新提交、放弃两个写入口与详情、时间线据此识别这类任务；
	// 引擎保留键，审批提交不能写入，流转出口不下传。
	VarsStarterResubmit = "_starterResubmit"
	// VarsChildEndReason 子流程失败回传父实例的元数据保留键：值为子实例
	// end_reason 原文，父流程 Failure 分支据此区分审批拒绝/节点错误/撤回/终止。
	// 只在子实例终止恢复父流程前写入，成功子实例不产生此键
	VarsChildEndReason = "_childEndReason"
	// VarsSubProcessParentNode 子实例变量：启动它的父流程 subProcess 节点ID。
	// 子流程节点按 (父实例, 节点) 判定子实例归属，只按 parent_id 判定时，父流程后一个
	// 子流程节点会被前一个节点的归档子实例当成已完成。只在启动子实例时写入，变量接口
	// 禁写；子→父回传按 _ 前缀剥离，不进父实例。
	VarsSubProcessParentNode = "_subProcessParentNode"
	// VarsWaitTaskSignal 等待任务行变量里的信号名键，waitTask 建行时写入，
	// RuntimeService.Signal 按它匹配等待行。
	VarsWaitTaskSignal = "_waitSignal"
)

// 节点瞬时故障自动重试（httpCall/serviceTask）预算口径：
// 只重试连接超时/读超时/连接拒绝/连接重置/断管/5xx，4xx 业务失败与解析失败
// 不重试；退避 1s/4s/16s 指数封顶；预算耗尽才走 Failure 边。
const (
	// NodeRetryMax retryCount 配置上限，超出按此裁剪
	NodeRetryMax = 5
	// HttpCallDefaultRetryCount httpCall 未配置 retryCount 时的缺省重试次数
	HttpCallDefaultRetryCount = 3
	// ServiceTaskDefaultRetryCount serviceTask 未配置 retryCount 时的缺省重试次数
	ServiceTaskDefaultRetryCount = 2
)

// MaxRecallCountPerInstance 单实例累计收回次数上限
const MaxRecallCountPerInstance = 20
const (
	// EndReasonPrefixRejected 拒绝终止写入 end_reason 的前缀
	EndReasonPrefixRejected = "审批拒绝"
	// EndReasonPrefixWithdrawn 发起人撤回写入 end_reason 的前缀
	EndReasonPrefixWithdrawn = "申请人撤回"
	// EndReasonPrefixRecall 收回终止前沿任务写入 end_reason 的前缀
	EndReasonPrefixRecall = "审批人收回"
	// EndReasonPrefixReturnedVoid 流程退回/驳回重审时，被清理节点的遗留任务行
	// 写入 end_reason 的前缀；原 end_reason 跟在冒号后保留供审计追溯
	EndReasonPrefixReturnedVoid = "审批退回作废"
	// EndReasonPrefixForceCompleted 管理员强制完成实例时，在途任务归档前写入
	// end_reason 的前缀；原 end_reason 跟在冒号后保留供审计追溯
	EndReasonPrefixForceCompleted = "强制完成作废"
)
const (
	TaskTypeUserTask = "userTask"
	TaskTypeDelay    = "delay"
	TaskTypeCCTask   = "ccTask"
	// TaskTypeStartTask 发起人（开始）节点任务行：仅作流程起点标记，其变量
	// 快照冻结发起初版表单（后续审批修改不回写），是表单修改比对的链首
	TaskTypeStartTask = "startTask"
	// TaskTypeRecall 终态收回的轨迹记录行（落归档任务表，非真实任务）：
	// 时间轴与打印据此在两轮审批之间渲染收回节点，标注操作人与原因
	TaskTypeRecall = "recall"
	// TaskTypeForward 转办的轨迹记录行（落归档任务表，非真实任务）：任务本体
	// 原地换受理人，时间轴与打印据此把转办前处理人渲染成独立节点（对标主流
	// IM 审批的「已转审」形态）。无办理人、不进按办理人统计的已办/统计口径
	TaskTypeForward = "forward"
	// TaskTypeDelegate 协办/归还的轨迹记录行（非真实任务）：协办是临时移交，
	// 归还后任务回到原办理人；轨迹行记录每次协办与归还，时间轴渲染过程留痕
	TaskTypeDelegate = "delegate"
	// TaskTypeReassign 改派的轨迹记录行（非真实任务）：管理员改派/交接改投/
	// 代理改投原地换受理人，轨迹行记录操作人与去向，时间轴渲染改派留痕
	TaskTypeReassign = "reassign"
	// TaskTypeWaitTask 等待节点（waitTask）任务行：流程停在该节点等外部系统
	// 按信号名回调唤醒。行由节点自建，无办理人、初始即 active，信号名存行变量
	TaskTypeWaitTask = "waitTask"

	// ParkedCandidatePlaceholder 审批人为空走 park 兜底时的占位候选（审批人池
	// 无组实体、管理员解析也不可用时写入）：不对应任何真实用户，仅用于封住
	// "空池任务可被任意同租户用户认领"的口子。凡展开候选做收件人/通知的路径
	// 都须滤掉它（候选创建通知、逾期提醒等）。
	ParkedCandidatePlaceholder = "__parked__"
)

// IsTransitionTraceType 判断任务类型是否为流转动作轨迹行（转办/协办/归还/改派，
// recall 行为独立形态另判）：这类行不是节点实例，消费方按 assignee 统计、按
// taskDefKey 聚合节点状态时都须跳过。
func IsTransitionTraceType(taskType string) bool {
	return taskType == TaskTypeForward || taskType == TaskTypeDelegate || taskType == TaskTypeReassign
}

// DSL 节点类型（DefinitionJSON metadata.nodes[].type 取值，与 rulego 注册的
// 节点类型一致）。userTask/delay 与任务类型（TaskType*）同值，别名为单一来源。
const (
	NodeTypeEnd           = "end"
	NodeTypeSwitch        = "switch"
	NodeTypeJsSwitch      = "jsSwitch"
	NodeTypeMsgTypeSwitch = "msgTypeSwitch"
	NodeTypeInclusive     = "inclusive"
	NodeTypeFork          = "fork"
	NodeTypeJoin          = "join"
	NodeTypeStart         = "start"
	NodeTypeServiceTask   = "serviceTask"
	NodeTypeUserTask      = TaskTypeUserTask
	NodeTypeAIAgent       = "aiAgent"
	NodeTypeDelay         = TaskTypeDelay
	NodeTypeSubProcess    = "subProcess"
	NodeTypeWaitTask      = TaskTypeWaitTask
)

const (
	UserSystem = "system"
)

// 优先级：数值越大越优先（0~100，须通过 utils.ValidatePriority 校验）
const (
	PriorityLow    = 10
	PriorityNormal = 50
	PriorityHigh   = 80
	PriorityUrgent = 100
)

// TimeFormatLayout 内部存储布局：任务变量/落库的进程本地墙钟文本，不带时区。
// 对外 DTO 透出一律走 utils.FormatTime（RFC3339 带时区偏移），两者不可混用。
const TimeFormatLayout = "2006-01-02 15:04:05"
