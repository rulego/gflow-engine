package dto

import (
	"time"
)

// CompleteTaskRequest 完成任务请求
// 用于完成任务操作。
//
// 表达"通过/拒绝"的约定：把审批结果写入 Variables 的 constants.VarsApproved
// 键（bool，true=通过），意见写入 constants.VarsComment 键；这两个键由引擎
// 消费并在完成后从流程变量中移除。需要更完整的审批语义（如退回、委派归还）
// 请改用 TaskService.CompleteWithApproval + dto.ApprovalRequest。
type CompleteTaskRequest struct {
	TaskID    string                 `json:"taskId"`    // 任务ID
	Variables map[string]interface{} `json:"variables"` // 任务变量（可携带 VarsApproved/VarsComment 审批意图键）
	Comment   string                 `json:"comment"`   // 完成备注（为空时以 Variables 中的 VarsComment 为准）
}

// ApprovalAttachment 审批动作携带的附件引用。文件本体已先行落宿主文件存储
// （/files/upload），动作请求只带引用元数据，随审批意见同事务写入意见行；
// 下载走宿主 /files（引擎不做文件存在性校验，404 由下载口兜底）。
type ApprovalAttachment struct {
	Filename string `json:"filename"` // 展示名（含扩展名）
	Path     string `json:"path"`     // 存储路径，形如 {tenantID}/{category}/{date}/{filename}
	Size     int64  `json:"size"`     // 字节数
}

// DelegateTaskRequest 委托任务请求
// 用于委托任务操作
type DelegateTaskRequest struct {
	TaskID   string `json:"taskId"`   // 任务ID
	Assignee string `json:"assignee"` // 委托给的用户
	Reason   string `json:"reason"`   // 委托原因
}

// TaskQuery 任务查询条件
// 包含最常用的查询字段，用于 DAO 层查询
type TaskQuery struct {
	PageRequest
	//是否查询历史任务
	// form tag 必须显式声明：gin 的 ShouldBindQuery 只读 form tag，
	// 缺失时 ?instanceId= 等查询参数会被静默丢弃（过滤失效，跨实例数据混入）。
	QueryHistory bool `json:"queryHistory" form:"queryHistory"`
	// 基础查询条件
	TaskID         string   `json:"taskId" form:"taskId"`                 // 任务ID
	InstanceID     *string  `json:"instanceId" form:"instanceId"`         // 流程实例ID
	InstanceIDs    []string `json:"instanceIds" form:"instanceIds"`       // 流程实例ID列表（批量过滤）
	TaskDefKey     string   `json:"taskDefKey" form:"taskDefKey"`         // 节点定义Key
	Assignee       string   `json:"assignee" form:"assignee"`             // 办理人
	Owner          string   `json:"owner" form:"owner"`                   // 任务拥有者
	Name           string   `json:"name" form:"name"`                     // 任务名称
	Keyword        string   `json:"keyword" form:"keyword"`               // 关键字搜索（名称、描述等）
	TenantID       string   `json:"tenantId"`                             // 租户ID
	ParentIDIsNull bool     `json:"parentIdIsNull" form:"parentIdIsNull"` // 父任务ID为NULL
	ApprovalType   string   `json:"approvalType" form:"approvalType"`     // 任务审批类型
	// CandidateUser 候选用户：开启后查询匹配 assignee=Assignee 或（status 为 Pending 且该用户在候选人池）的任务。
	// 候选人池由 wf_task_assignee 维护（entity_type='person' AND entity_id=CandidateUser）。
	CandidateUser string `json:"candidateUser" form:"candidateUser"`
	// CandidateRoleIDs 候选角色：用户拥有的角色 ID 列表。
	// 配合 CandidateUser，扩展候选匹配到 entity_type='role' AND entity_id IN (CandidateRoleIDs)。
	// 为空时仅匹配 person 候选。
	CandidateRoleIDs []string `json:"candidateRoleIDs" form:"candidateRoleIDs"`
	// CandidateDeptIDs 候选部门：用户所属部门 ID 列表。
	// 配合 CandidateUser，扩展候选匹配到 entity_type='department' AND entity_id IN (CandidateDeptIDs)。
	// dept 候选任务落库的是部门实体，须按部门匹配才对成员可见。
	CandidateDeptIDs []string `json:"candidateDeptIDs" form:"candidateDeptIDs"`
	// TraceUser 轨迹行当事人过滤（实例联合列表专用）：非空时 assignee 匹配扩为
	// assignee=Assignee OR (task_type IN (forward,reassign) AND prev_assignee=TraceUser)。
	// 已办列表据此纳入"我转办/被改派接手前持有过"的实例——轨迹行不设 assignee
	// （防已办统计虚增），转办人与被改派的原受理人在 assignee 口径上不可达，
	// 须由本条件补进列表；委派/归还行刻意不进已办（存续窗口内详情可读即可）。
	// 仅已办列表与已办页签计数两处启用（两者必须同口径），其余统计不启用
	TraceUser string `json:"traceUser" form:"traceUser"`
	// TaskTypes 任务类型过滤（如 forward 轨迹行），运行/历史任务查询通用
	TaskTypes []string `json:"taskTypes" form:"taskTypes"`
	// OmitVariables 列投影开关：纯计数/派生类聚合（审批统计、超期计数等）只需
	// 状态/时间列，不需要 variables 大 JSON 列——开启后 DAO 查询剔除该列，
	// 省掉 V×N 的 DB 传输与解析（V 单行可至 15MB）。需要变量快照的路径
	// （详情装配、列表回显）不得开启。
	OmitVariables bool `json:"omitVariables"`
	// SkipCount 翻页扫描专用：调用方自己按页取到空页/短页即止时跳过每页 COUNT，
	// 避免流式巡检翻页产生与页数相当的额外 COUNT 查询。响应 total 返回 0，不可
	// 用于需要总数的分页展示。
	SkipCount bool `json:"-"`
	// CreatedBy 任务创建人过滤：转办轨迹行的 created_by 记录转办操作人
	CreatedBy string `json:"createdBy" form:"createdBy"`
	// PrevAssignee 前一任办理人过滤：历史表轨迹行专用（运行表无此列），
	// 宿主已办行的"被改派"标记查询用
	PrevAssignee string `json:"prevAssignee" form:"prevAssignee"`
	// StartUserIDs 发起人 ID 列表：与 Keyword 联动按申请人过滤。引擎不持有姓名，
	// 由宿主按姓名/用户名解析后传入。
	StartUserIDs []string `json:"startUserIDs" form:"startUserIDs"`
	// InstanceStatus 列表状态筛选桶：active/completed/rejected/withdrawn/suspended/terminated，空为不过滤
	InstanceStatus string `json:"instanceStatus" form:"instanceStatus"`
	// InstanceStatuses 实例状态过滤（i.status 层，区别于任务状态 Status），服务层内部设置
	InstanceStatuses []string `json:"instanceStatuses"`
	// EndReasonPrefix end_reason 前缀匹配，服务层内部设置（deprecated，保留兼容）
	EndReasonPrefix string `json:"endReasonPrefix"`
	// EndReasonNotPrefixes end_reason 排除前缀（NOT LIKE），「已终止」桶剔除拒绝/撤回用，服务层内部设置（deprecated，保留兼容）
	EndReasonNotPrefixes []string `json:"endReasonNotPrefixes"`
	// EndReasonCodes 机器码匹配：精确 code 或 "<code>:"/"<code>：" 前缀，并兼容旧中文前缀，服务层内部设置
	EndReasonCodes []string `json:"endReasonCodes,omitempty"`
	// EndReasonExcludeCodes 排除机器码（NULL 视为不命中排除），服务层内部设置
	EndReasonExcludeCodes []string `json:"endReasonExcludeCodes,omitempty"`

	// 时间范围查询条件
	CreatedAfter  *time.Time `json:"createdAfter" form:"createdAfter"`   // 创建时间起始
	CreatedBefore *time.Time `json:"createdBefore" form:"createdBefore"` // 创建时间截止
	EndedAfter    *time.Time `json:"endedAfter" form:"endedAfter"`       // 完成时间起始
	EndedBefore   *time.Time `json:"endedBefore" form:"endedBefore"`     // 完成时间截止
	DueDateBefore *time.Time `json:"dueDateBefore" form:"dueDateBefore"` // 到期时间早于（含 NULL 过滤；用于过期任务查询）
	// DueDateAfter 到期时间不早于（含 NULL 过滤）：到期前预警扫描排除已到期行，与 DueDateBefore 对称
	DueDateAfter *time.Time `json:"dueDateAfter" form:"dueDateAfter"`

	// SecondaryOrderByID 排序键相同的行再按 id 升序补齐：主排序键并列时 OFFSET 翻页
	// 会在页边界漏行。巡检类翻页取全的查询开启，不对 API 绑定开放。
	SecondaryOrderByID bool `json:"-" form:"-"`
}

// NodeApproverDTO 节点审批人信息
type NodeApproverDTO struct {
	EntityID      string  `json:"entityId"`      // 实体ID（用户ID/组ID等）
	EntityType    string  `json:"entityType"`    // 实体类型：person/department/role
	EntityName    string  `json:"entityName"`    // 实体名称
	CandidateType string  `json:"candidateType"` // candidate / cc
	Action        string  `json:"action"`        // 动作：assign/add/remove
	SortOrder     int32   `json:"sortOrder"`     // 会签顺序
	Status        string  `json:"status"`        // 状态：pending/approved/rejected
	ApprovalTime  *string `json:"approvalTime"`  // 审批时间，RFC3339 带时区偏移
	Comment       string  `json:"comment"`       // 审批意见
	CreatedAt     string  `json:"createdAt"`     // 创建时间，RFC3339 带时区偏移
}

// NodeApprovalStatusDTO 节点审批状态信息
type NodeApprovalStatusDTO struct {
	TaskID            string             `json:"taskId"`            // 任务ID
	TaskDefKey        string             `json:"taskDefKey"`        // 任务定义Key
	TaskName          string             `json:"taskName"`          // 任务名称
	ProcessInstanceID string             `json:"processInstanceId"` // 流程实例ID
	ApprovedList      []*NodeApproverDTO `json:"approvedList"`      // 已审批人员列表
	PendingList       []*NodeApproverDTO `json:"pendingList"`       // 待审批人员列表
	DSLContent        string             `json:"dslContent"`        // 流程定义内容
	FormContent       string             `json:"formContent"`       // 表单定义内容
	TotalCount        int                `json:"totalCount"`        // 总审批人数
	ApprovedCount     int                `json:"approvedCount"`     // 已审批人数
	PendingCount      int                `json:"pendingCount"`      // 待审批人数
	ApprovalRule      string             `json:"approvalRule"`      // 审批规则
	IsCompleted       bool               `json:"isCompleted"`       // 是否完成
}

// CountersignRule 会签规则结构
type CountersignRule struct {
	Type  string  `json:"type"`  // 规则类型：majority, percent, count
	Value float64 `json:"value"` // 规则值：用于percent和count类型
}
