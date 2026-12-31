package dto

import (
	"time"
)

// ProcessInstanceDTO 流程实例DTO
// 基于WfInstance模型，用于对外提供流程实例信息
type ProcessInstanceDTO struct {
	ID              string     `json:"id"`              // UUID 主键
	ProcessID       string     `json:"processId"`       // 流程定义ID
	BusinessKey     *string    `json:"businessKey"`     // 业务键,业务系统唯一编号
	Name            string     `json:"name"`            // 实例名称
	Status          string     `json:"status"`          // 生命周期状态：draft/active/completed/suspended/terminated/cancelled/failed（见 enums.InstanceStatus）
	Variables       *string    `json:"variables"`       // 流程变量
	CurrentActivity *string    `json:"currentActivity"` // 当前运行到的节点定义ID
	Priority        int32      `json:"priority"`        // 优先级（数值越大越优先）
	ParentID        *string    `json:"parentId"`        // 父流程实例ID（用于子流程）
	TenantID        string     `json:"tenantId"`        // 租户ID（SaaS 多租户）
	CreatedBy       string     `json:"createdBy"`       // 发起人用户ID
	CreatedAt       time.Time  `json:"createdAt"`       // 实例创建时间
	UpdatedBy       *string    `json:"updatedBy"`       // 最后更新人
	UpdatedAt       *time.Time `json:"updatedAt"`       // 最后更新时间
}

// StartProcessInstanceRequest 启动流程实例请求
// 用于启动新的流程实例
type StartProcessInstanceRequest struct {
	ProcessDefinitionID string                 `json:"processDefinitionId"` // 流程定义ID
	BusinessKey         *string                `json:"businessKey"`         // 业务键
	Name                string                 `json:"name"`                // 实例名称
	Variables           map[string]interface{} `json:"variables"`           // 流程变量
	TenantID            string                 `json:"tenantId"`            // 租户ID
	Priority            int32                  `json:"priority"`            // 优先级
	ParentID            string                 `json:"parentId"`            // 父流程实例ID
}

// ProcessInstanceResponse 流程实例响应结构
// Process instance response structure for API responses
type ProcessInstanceResponse struct {
	ID                  string                 `json:"id"`                  // 流程实例ID
	ProcessDefinitionID string                 `json:"processDefinitionId"` // 流程定义ID
	BusinessKey         *string                `json:"businessKey"`         // 业务键
	Name                string                 `json:"name"`                // 流程实例名称
	Status              string                 `json:"status"`              // 状态
	StartTime           time.Time              `json:"startTime"`           // 开始时间
	EndTime             *time.Time             `json:"endTime"`             // 结束时间
	TenantID            string                 `json:"tenantId"`            // 租户ID
	StartedBy           string                 `json:"startedBy"`           // 启动人ID
	Priority            int32                  `json:"priority"`            // 优先级
	ParentID            *string                `json:"parentId"`            // 父流程实例ID
	Variables           map[string]interface{} `json:"variables"`           // 流程变量
}

// ProcessInstanceQueryDTO 流程实例查询条件DTO
// 用于流程实例的查询操作
type ProcessInstanceQueryDTO struct {
	// 分页参数
	PageRequest
	// QueryHistory 是否查询历史实例：false（默认）查运行时表 wf_instance，
	// true 查归档表 wf_hi_instance
	QueryHistory bool   `json:"queryHistory" form:"queryHistory"`
	InstanceID   string `json:"processInstanceId" form:"processInstanceId"`       // 流程实例ID
	ProcessID    string `json:"processDefinitionId" form:"processDefinitionId"`   // 流程定义ID
	ProcessKey   string `json:"processDefinitionKey" form:"processDefinitionKey"` // 流程定义Key
	BusinessKey  string `json:"businessKey" form:"businessKey"`                   // 业务键
	// 发起人与创建时间窗：按发起人用户ID过滤、按实例创建时间过滤区间
	StartUserID   string     `json:"startUserId" form:"startUserId"`
	CreatedAfter  *time.Time `json:"createdAfter" form:"createdAfter"`
	CreatedBefore *time.Time `json:"createdBefore" form:"createdBefore"`
}

// ProcessInstanceOperationRequest 流程实例操作请求
// 用于流程实例的操作（挂起、激活、终止等）
type ProcessInstanceOperationRequest struct {
	ProcessInstanceID string                 `json:"processInstanceId"` // 流程实例ID
	Operation         string                 `json:"operation"`         // 操作类型
	Reason            string                 `json:"reason"`            // 操作原因
	Variables         map[string]interface{} `json:"variables"`         // 变量更新
}

// ProcessVariableDTO 流程变量DTO
// 用于流程变量的传输
type ProcessVariableDTO struct {
	Name              string      `json:"name"`              // 变量名
	Value             interface{} `json:"value"`             // 变量值
	Type              string      `json:"type"`              // 变量类型
	ProcessInstanceID string      `json:"processInstanceId"` // 流程实例ID
	TaskID            string      `json:"taskId"`            // 任务ID（可选）
	Scope             string      `json:"scope"`             // 作用域：global=全局，local=局部
}

type InstanceDetailResponse struct {
	InstanceID     string `json:"instanceId"`
	InstanceStatus string `json:"instanceStatus"`
	// EndReason 实例终态缘由（审批拒绝/申请人撤回前缀等）。前端据此把 terminated
	// 细化为已拒绝/已撤回——深链直达详情页没有列表行可带，缺失会把已拒绝实例
	// 显示成「已终止」
	EndReason string `json:"endReason,omitempty"`
	// EndReasonCode EndReason 派生机器码（只读，见 constants.EndReasonCodeOf）；
	// 未知或空值省略
	EndReasonCode string `json:"endReasonCode,omitempty"`
	// 实例基础信息：详情页头部展示申请人/发起时间/流程名，打印模板取申请编号与申请人
	Name        string    `json:"name"`        // 实例名称（申请标题）
	ProcessName string    `json:"processName"` // 流程定义名称
	StartUserID string    `json:"startUserId"` // 发起人用户ID（前端解析为姓名）
	StartTime   time.Time `json:"startTime"`   // 发起时间
	// DefinitionJSON 流程定义 DSL 原文（JSON 字符串）；FormSchemaJSON 表单 schema
	// （JSON 字符串）。两者均可能较大，由前端解析渲染。
	DefinitionJSON string `json:"definitionJson"`
	FormSchemaJSON string `json:"formSchemaJson"`
	// 已经执行和待执行任务（审批时间线，按节点分组；加签等场景下含 SubExecutions 子树）
	Executions []ExecutionInfo        `json:"executions"`
	Variables  map[string]interface{} `json:"variables"`

	// Upcoming 后续待执行审批节点预测（仅活态实例）：从活跃节点沿 Success 出边
	// 向前遍历定义解析出的审批人名单。预测非承诺——转办/加签/条件路由都可能
	// 改变实际走向；条件分支处截断，发起人自选节点不展开具体人员。
	Upcoming []UpcomingNode `json:"upcoming"`

	// CurrentUserActivityTask 当前操作人视角下的当前活动任务（无则为零值）
	CurrentUserActivityTask CurrentUserActivityTask `json:"currentUserActivityTask"`
	// DelegatedTaskID 当前用户发起协办、仍由协办人持有的在办任务：与
	// actionPermissions.resolve 同出，原审批人据此收回协办
	DelegatedTaskID string `json:"delegatedTaskId,omitempty"`
	// ActionPermissions 节点动作权限映射：key 为动作名（如 return/addSign），
	// value 为是否允许（false 表示设计器显式禁用该按钮）
	ActionPermissions map[string]interface{} `json:"actionPermissions"`
	// ReturnableNodes 当前办理人可回退的目标节点（仅 return 按钮可见时计算）：
	// 本实例中已有完成任务的 userTask 节点，按最近完成在前排序；已剔除当前节点
	// 自身与回退路径跨并行分支的节点，与服务端 Return 写路径校验同口径
	ReturnableNodes []ReturnableNode `json:"returnableNodes,omitempty"`
	// CCFormPermissions 抄送人视角的表单字段权限：当前用户无待办任务、
	// 仅以抄送身份查看时，按其所在抄送节点 additionalInfo.formPermissions
	// 下发（h 隐藏/r 只读，多节点取最严）；非抄送视角为空。
	CCFormPermissions map[string]string `json:"ccFormPermissions,omitempty"`
	// StarterFormPermissions 发起人视角的隐藏字段表（仅 h 项，键为字段 id）：
	// 当前用户是发起人且无在办审批任务时，按发起人节点 additionalInfo.formPermissions
	// 下发；引擎已同步从详情 variables（含待修改任务快照）与我发起的列表剔除这些
	// 键的值；非发起人视角与持审批任务的发起人为空。
	StarterFormPermissions map[string]string `json:"starterFormPermissions,omitempty"`
	// CurrentActivityDueDate 当前在办任务里最早的截止时间（仅 active 实例下发）：
	// 发起人、抄送人没有自己的任务，详情据此展示当前节点的限时与逾期去向
	CurrentActivityDueDate *time.Time `json:"currentActivityDueDate,omitempty"`
	// CurrentActivityTimeoutAction 对应节点配置的超时动作，节点未配置超时处理时为空
	CurrentActivityTimeoutAction string `json:"currentActivityTimeoutAction,omitempty"`
	// CurrentActivityTimeoutMinutes 对应节点配置的超时时长（分钟）
	CurrentActivityTimeoutMinutes int `json:"currentActivityTimeoutMinutes,omitempty"`
}

// ReturnableNode 可回退目标节点
type ReturnableNode struct {
	Key  string `json:"key"`  // 节点 ID（taskDefKey，Return 请求的 targetActivityId）
	Name string `json:"name"` // 节点名（取该节点最近一次任务的名称）
}

type CurrentUserActivityTask struct {
	TaskID     string `json:"currentUserTaskId"` // 任务ID（JSON 键与 Go 字段名不同，前端固定用 currentUserTaskId）
	TaskDefKey string `json:"taskDefKey"`
	TaskName   string `json:"taskName"`

	FormPermissions map[string]string `json:"formPermissions"` // 表单字段权限：字段键 → r(只读)/w(可写)/h(隐藏)；键以设计器侧字段 id 为主、存量数据键兼容，审批提交的变量由服务端按数据键对齐后过滤
	// Variables 任务创建时的变量快照（AI 兜底待办携带 _ai 原始输出，
	// 供审批详情面板高亮展示；普通审批任务与实例变量基本一致）。
	Variables map[string]interface{} `json:"variables,omitempty"`
	// ReturnReason 流程被退回发起人时记下的退回原因（审批人的驳回意见或智能体的
	// 拒绝理由）；当前任务是发起人的「待修改」任务时非空
	ReturnReason string `json:"returnReason,omitempty"`
	// DueDate 当前任务的截止时间；节点配置了超时处理时由引擎在创建任务时写入
	DueDate *time.Time `json:"dueDate,omitempty"`
	// TimeoutAction 当前任务所属节点配置的超时动作 remind/autoApprove/autoReject，
	// 节点未配置超时处理时为空
	TimeoutAction string `json:"timeoutAction,omitempty"`
	// TimeoutMinutes 节点配置的超时时长（分钟）
	TimeoutMinutes int `json:"timeoutMinutes,omitempty"`
	// Delegated 当前任务是协办票（Owner 在位）：提交意见后归还原审批人，不流转
	Delegated bool `json:"delegated,omitempty"`
}

// UpcomingNode 后续待执行审批节点预测
type UpcomingNode struct {
	NodeID   string `json:"nodeId"`
	NodeName string `json:"nodeName"`
	// ApproverType 审批人类型（approver.type 原值：user/role/dept/manager/
	// initiatorSelect/initiatorSelf/multiLevelManager）
	ApproverType string `json:"approverType"`
	// Assignees 解析出的审批人 userId 列表；不可解析时为空（原因见 Unresolved）
	Assignees []string `json:"assignees"`
	// Unresolved 不可解析原因：initiatorSelect（发起人自选，发起时才确定）/
	// identityUnavailable（身份服务未注入）/ noAssignee（解析结果为空）
	Unresolved string `json:"unresolved,omitempty"`
}

// ExecutionInfo represents the approval history of a task.
type ExecutionInfo struct {
	TaskID     string `json:"taskId"`
	TaskDefKey string `json:"taskDefKey"`
	TaskName   string `json:"taskName"`
	TaskType   string `json:"taskType"`
	Status     string `json:"status"`
	// 受托人
	Assignee *string `json:"assignee"`
	// EndedAt/ClaimedAt 时间字符串，RFC3339 带时区偏移（utils.FormatTime），调用方
	// 按偏移换算本地时间；未发生时为空串
	EndedAt   string `json:"endedAt"`
	ClaimedAt string `json:"claimedAt"`
	// EndReason 任务结束原因：approved 通过 / rejected 拒绝 / returned 退回 /
	// delegated 协办 / withdrawn 撤回 等；未结束时为 nil
	EndReason *string `json:"endReason"`
	// EndReasonCode EndReason 派生机器码（只读，见 constants.EndReasonCodeOf）；
	// 未知或空值省略
	EndReasonCode string `json:"endReasonCode,omitempty"`
	ApprovalType  string `json:"approvalType"`
	// ProxyBy 代审管理员 userId：该票由管理员代替 assignee 审出；空表示本人办理。
	// 时间线据此渲染「由 X 代审」，与 recall 守卫读同一份任务变量。
	ProxyBy string `json:"proxyBy,omitempty"`
	// SignAddedBy 加签操作人 userId：带标记的加签子任务仅加签人本人可减，前端
	// 减签候选与 ReduceSign 写路径校验同口径；流程配置的子任务无标记为空
	SignAddedBy string  `json:"signAddedBy,omitempty"`
	Comment     *string `json:"comment"`
	// Attachments 意见行伴生的附件引用（filename/path/size）：预览与下载走宿主
	// /files（path 即下载口参数）；无附件的行为 nil
	Attachments []ApprovalAttachment `json:"attachments,omitempty"`
	// TransferredFrom 转办前处理人 userId：任务被转办过（transfer_from 任务变量
	// 非空）时透出，时间线渲染「由 X 转办」；多次转办以最后一次为准（变量覆盖写）
	TransferredFrom string `json:"transferredFrom,omitempty"`
	// TransferredReason 转办理由，随 Transfer 请求原文透出
	TransferredReason string `json:"transferredReason,omitempty"`
	// TransferredAt 转办时间，RFC3339 带时区偏移；旧数据为无时区布局文本或
	// RFC3339 序列化文本，读取侧规整为该格式
	TransferredAt string `json:"transferredAt,omitempty"`
	// ForwardBy 转办操作人 userId：仅转办轨迹行（taskType=forward）携带，从
	// 行变量 forward_by 读出；时间线据此渲染转办节点处理人
	ForwardBy string `json:"forwardBy,omitempty"`
	// TraceOperator 流转动作轨迹行（taskType=delegate/reassign）的操作人：
	// 协办行与收回行=原审批人、归还行=归还人（协办人或管理员）、改派行=改派发起人；
	// 时间线据此渲染动作行处理人（转办行仍用 ForwardBy）
	TraceOperator string `json:"traceOperator,omitempty"`
	// TraceTarget 动作目标人：协办行与收回行=协办人、改派行=新受理人
	TraceTarget string `json:"traceTarget,omitempty"`
	// SubExecutions 子任务明细：加签（countersign 父子结构）场景下挂该任务的
	// 会签子任务，普通审批任务为空
	SubExecutions []ExecutionInfo `json:"subExecutions"`
	// IsCandidate 候选待认领任务（无 assignee + pending，等候选成员 claim）
	IsCandidate bool `json:"isCandidate"`
	// Delegated 协办中（Owner 在位）：V1 代审不支持该状态的任务
	Delegated bool `json:"delegated,omitempty"`
	// FormModified 该行提交时的表单快照与上一份快照存在字段差异（详情组装时
	// 由服务端对已完成任务的变量快照做相邻 diff 得出）：时间轴据此渲染
	// 「修改了表单」入口，未修改行不渲染，常驻按钮只会是噪音
	FormModified bool `json:"formModified,omitempty"`
	// FormChangedCount 变更字段数（FormModified=true 时大于 0），表单区顶部
	// 汇总提示按各行聚合
	FormChangedCount int `json:"formChangedCount,omitempty"`
	// FormPrevTaskID 上一份快照所在任务 ID（比对链中紧邻的前一行）：表单快照
	// 弹窗的修改痕迹（changes）以它为前份，由引擎统一定序下发，宿主不得
	// 自行重建比对链（排序并列时口径会漂移）；链首行为空
	FormPrevTaskID string `json:"formPrevTaskId,omitempty"`
	// StarterResubmit 该行是流程被退回发起人时建的「待修改」任务：不是审批票，
	// 办结状态为 已重新提交 或 已放弃；时间线据此渲染
	StarterResubmit bool `json:"starterResubmit,omitempty"`
	// ReturnReason 退回原因（审批人的驳回意见或智能体的拒绝理由），StarterResubmit 行携带
	ReturnReason string `json:"returnReason,omitempty"`
}
