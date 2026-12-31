package service

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
)

// startOptions 聚合 StartOption 的可选项（包内使用）。
type startOptions struct {
	asDraft          bool
	skipInitialDrive bool
	instanceID       string
}

// StartOption 启动流程实例的可变选项（functional options 模式），避免尾部裸 bool 参数的二义性。
type StartOption func(*startOptions)

// WithDraft 以草稿模式启动：实例置 Draft 状态且不触发引擎推进；
// 之后须调用 ActivateProcessInstance 激活并开始流转。
func WithDraft() StartOption {
	return func(o *startOptions) { o.asDraft = true }
}

// WithSkipInitialDrive 仅创建实例与首驱消息，不执行起点驱动；由调用方自行
// 从指定节点 ExecuteNext（重启到指定 activityID 的场景，避免起点与目标点各跑一遍）。
func WithSkipInitialDrive() StartOption {
	return func(o *startOptions) { o.skipInitialDrive = true }
}

// withInstanceID 预分配实例 ID（内部使用）：调用方可先在实例存活前拿到驱动门闩，
// 关闭「实例已建但首驱未发生」窗口被巡检抢先重驱的竞态。
func withInstanceID(id string) StartOption {
	return func(o *startOptions) { o.instanceID = id }
}

// applyStartOptions 归并启动选项。
func applyStartOptions(opts []StartOption) startOptions {
	var o startOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// InstanceBusinessKeyConflictError 活表（draft/active/suspended）已有同租户同
// businessKey 的实例占用唯一索引 uq_wf_instance_tenant_bizkey，或历史表存在
// 终态宽限窗口内同 businessKey 的已归档实例。ExistingID/ExistingProcess 为
// 占用者；消费方据此分流：同流程定义重试幂等返回既有实例，跨流程定义返回
// 409。ExistingTerminal 标记占用者是终态归档实例（宽限窗口命中：归档后同
// key 的重试仍幂等命中该实例，不会另开新单）。errors.Is 判定为 ErrConflict，
// 走既有冲突分类与文案映射。
type InstanceBusinessKeyConflictError struct {
	BusinessKey      string
	ExistingID       string
	ExistingProcess  string
	ExistingStatus   string
	ExistingTerminal bool
}

func (e *InstanceBusinessKeyConflictError) Error() string {
	return fmt.Sprintf("process instance with business key '%s' already exists", e.BusinessKey)
}

// businessKeyTerminalGraceNs businessKey 终态幂等宽限窗口（atomic 存 ns）。
var businessKeyTerminalGraceNs int64 = int64(24 * time.Hour)

// SetBusinessKeyTerminalGrace 设置 businessKey 终态幂等宽限窗口：实例终态
// 归档后该时长内，同租户同 businessKey 的再次发起仍按冲突处理（宿主对同
// 流程定义幂等返回既有终态实例）。<=0 关闭（终态即释放，可复用 key 开新单）。
// 进程启动期由宿主按配置调用一次，运行期并发读。
func SetBusinessKeyTerminalGrace(d time.Duration) {
	atomic.StoreInt64(&businessKeyTerminalGraceNs, int64(d))
}

// BusinessKeyTerminalGrace 读取当前宽限窗口。
func BusinessKeyTerminalGrace() time.Duration {
	return time.Duration(atomic.LoadInt64(&businessKeyTerminalGraceNs))
}

// Is 使 errors.Is(err, ErrConflict) 成立：消费方的 409 分类与哨兵+keyword
// 文案映射无需感知该类型。
func (e *InstanceBusinessKeyConflictError) Is(target error) bool {
	return target == ErrConflict
}

// RuntimeService 运行时服务接口
// 提供流程实例的启动、管理、查询等运行时功能
type RuntimeService interface {
	// StartProcessInstanceByKey 根据流程定义Key启动流程实例（取该租户下此 Key 的最新版本）
	//       processDefinitionKey - 流程定义Key, businessKey - 业务Key（可选；活表已有同
	//       businessKey 实例时返回 *InstanceBusinessKeyConflictError，识别为 ErrConflict）,
	//       variables - 启动变量（写入实例变量，驱动网关路由/表单回显）,
	//       opts - 可选启动选项（如 WithDraft() 草稿模式）
	StartProcessInstanceByKey(ctx context.Context, actor Actor, processDefinitionKey, businessKey string, variables map[string]interface{}, opts ...StartOption) (string, error)

	// StartProcessInstanceByID 根据流程定义ID启动流程实例（精确到版本）
	//       processDefinitionID - 流程定义ID, businessKey - 业务Key（可选；活表已有同
	//       businessKey 实例时返回 *InstanceBusinessKeyConflictError，识别为 ErrConflict）,
	//       variables - 启动变量（写入实例变量）, opts - 可选启动选项（如 WithDraft() 草稿模式）
	StartProcessInstanceByID(ctx context.Context, actor Actor, processDefinitionID, businessKey string, variables map[string]interface{}, opts ...StartOption) (string, error)

	// GetProcessInstance 根据ID获取流程实例
	GetProcessInstance(ctx context.Context, actor Actor, processInstanceID string) (*model.WfInstance, error)

	// GetProcessInstanceList 获取流程实例列表（前端API专用）
	GetProcessInstanceList(ctx context.Context, actor Actor, query *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error)

	// GetProcessInstanceUnionList 获取流程实例列表（管理端视图：合并运行时与历史归档表）
	GetProcessInstanceUnionList(ctx context.Context, actor Actor, query *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error)

	// UpdateInstanceCurrentActivity 更新 active 实例的当前节点（userTask 创建任务时由节点回调）
	UpdateInstanceCurrentActivity(ctx context.Context, processInstanceID, activityKey string) error

	// GetStuckProcessInstances 找出 active 但无未决任务的卡死实例（对账巡检/管理端救援）。
	// 仅管理员/系统身份可巡，租户取自操作人（系统空租户＝平台级全租户扫描）。
	GetStuckProcessInstances(ctx context.Context, actor Actor) ([]*model.WfInstance, error)

	// GetExpiredDelayTasks 找出超期未完成的 delay 任务（计时器丢失检测）。
	// 仅管理员/系统身份可巡，租户取自操作人（系统空租户＝平台级全租户扫描）。
	GetExpiredDelayTasks(ctx context.Context, actor Actor) ([]*model.WfTask, error)

	// RescueExpiredDelayTask 救援超期的 delay 任务：携带既有 task_id 与已等待
	// 偏移重入 delay 节点，完成后继续流转，不新建任务行。
	RescueExpiredDelayTask(ctx context.Context, actor Actor, taskID string) error

	// ReDriveProcessInstance 重驱动卡死实例：从当前节点补跑引擎推进
	ReDriveProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error

	// TerminateProcessInstance 终止流程实例
	TerminateProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error

	// DeleteProcessInstance 删除流程实例
	DeleteProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error

	// DeleteProcessInstances 批量删除流程实例
	DeleteProcessInstances(ctx context.Context, actor Actor, processInstanceIDs []string, reason string) error

	// SuspendProcessInstance 挂起流程实例
	SuspendProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error

	// ActivateProcessInstance 激活流程实例
	ActivateProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error

	// UpdateDraftVariables 更新草稿变量（仅 draft 态、仅创建者本人）。整体替换原草稿变量，
	// 准备口径与草稿创建一致（剥保留键、数值归一、剔除发起人不可填字段）。
	UpdateDraftVariables(ctx context.Context, actor Actor, processInstanceID string, variables map[string]interface{}) error

	// GetProcessInstanceVariables 获取流程实例变量
	GetProcessInstanceVariables(ctx context.Context, actor Actor, processInstanceID string) (map[string]interface{}, error)

	// GetProcessInstanceVariable 获取指定流程实例变量
	GetProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID, variableName string) (interface{}, error)

	// SetProcessInstanceVariables 设置流程实例变量
	SetProcessInstanceVariables(ctx context.Context, actor Actor, processInstanceID string, variables map[string]interface{}) error

	// SetProcessInstanceVariable 设置指定流程实例变量
	SetProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID, variableName string, value interface{}) error

	// RestoreProcessInstance 恢复流程实例（actor 租户非空时校验实例归属）。
	RestoreProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error

	// RestoreAllProcessInstances 恢复所有活跃的流程实例（跨租户全量扫描，
	// 仅限系统身份或 WorkflowAdmin：典型场景是宿主启动时的一致性恢复巡检）。
	RestoreAllProcessInstances(ctx context.Context, actor Actor) error

	// Signal 按信号名唤醒流程实例上等待中的 waitTask 任务：
	//   - 在实例行锁事务内匹配该实例上信号名一致且仍在等待（active/pending）的
	//     waitTask 任务行，把它置为完成并从该节点续跑（提交后驱动）；
	//   - vars 合并进实例变量，引擎保留键在合并前剥除；
	//   - 鉴权：实例发起人、工作流管理员或系统身份；内部调用模式（CallingModeInternal）
	//     豁免属主校验，服务账号代发起由宿主以内部模式或系统 Actor 表达；
	//   - 信号名没有匹配到任何等待任务行返回 ErrNotFound；匹配到的行已全部完成
	//     （重复唤醒）返回 ErrConflict；挂起实例先 Resume 再唤醒（ErrConflict）。
	Signal(ctx context.Context, actor Actor, processInstanceID, signal string, vars map[string]interface{}) error

	// RemoveProcessInstanceVariable 删除流程实例变量
	RemoveProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID string, variableName string) error

	// ForceResumeInstance 强制触发 multi-node 恢复，用于救"最后一个 approve 失败"
	// 导致的卡死实例（fork-join 拓扑下所有 task 已 completed 但实例仍在 active）。
	// 实例不在 fork-join 拓扑里时返回 ErrUnsupportedForkTopology。
	ForceResumeInstance(ctx context.Context, actor Actor, processInstanceID string) error

	// RestartProcessInstance 重启流程实例：原实例保持终态不动，在其基础上派生新实例并
	// 从 activityID 对应节点重新推进，返回新实例 ID。注意三点：
	//   1) 新实例的 businessKey 为原值追加 "-restart" 后缀；
	//   2) 原实例的运行时上下文（当前节点等）不会迁移到新实例；
	//   3) 不会重新校验业务键唯一性（StartProcessInstanceByID 会做），调用方需自行保证。
	RestartProcessInstance(ctx context.Context, actor Actor, processInstanceID, activityID string) (string, error)

	// CompleteProcessInstance 完成流程实例并自动归档到历史表
	CompleteProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error

	// ===== 实例分组（按任务条件） =====
	//
	// 下列四个"我的 XX"接口返回的是流程实例视图（[]*model.WfInstance），
	// 不是任务列表——同一实例命中多个任务时经 UNION 去重只出现一次。
	// orderBy 为排序字段名（合法格式 ^[a-zA-Z_][a-zA-Z0-9_.]*$，如 created_at），
	// 传空或不合法时回退 created_at；pageSize<=0 按 10 处理。

	// GetTodoProcessInstanceList 获取我的待办实例列表。
	// 含：① assignee 为本人的任务；② 待认领且本人在候选人池的任务（候选组模式，
	// 角色经 IdentityService 展开）。
	// keyword 命中实例标题/业务键/编号；startUserIDs 为按申请人过滤的发起人 ID
	//（宿主按姓名解析），与 keyword 任一命中。
	GetTodoProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool) ([]*model.WfInstance, int64, error)

	// GetDoneProcessInstanceList 获取我的已办实例列表。instanceStatus 按实例状态筛选，空为不过滤
	GetDoneProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool, instanceStatus string) ([]*model.WfInstance, int64, error)

	// GetCcProcessInstanceList 获取抄送给我的实例列表。
	GetCcProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool) ([]*model.WfInstance, int64, error)

	// GetMyApplicationsProcessInstanceList 获取我发起的申请实例列表
	// （按 start_user_id=发起人用户ID 过滤，与 token userId 同口径），instanceStatus 按实例状态筛选
	GetMyApplicationsProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword, orderBy string, orderDesc bool, instanceStatus string) ([]*model.WfInstance, int64, error)

	// CountMyApplications 统计我发起的申请数量（运行时+历史表，可按 created_at
	// 时间段过滤；from/to 任一可为 nil 表示不设该侧边界）。统计页日期筛选用。
	CountMyApplications(ctx context.Context, actor Actor, from, to *time.Time) (int64, error)

	// CountMyApplicationsByBuckets 我的申请页状态桶计数（与列表同口径：本人发起、排除已删除，含 keyword）。
	// 返回键为桶名（active/completed/rejected/withdrawn）加 total=未按状态过滤的全量。
	CountMyApplicationsByBuckets(ctx context.Context, actor Actor, keyword string) (map[string]int64, error)

	// CountDoneByBuckets 已办页状态桶计数（与已办列表同口径：我已办任务触达的实例，含 keyword 与申请人过滤）。
	CountDoneByBuckets(ctx context.Context, actor Actor, keyword string, startUserIDs []string) (map[string]int64, error)

	// GetProcessInstanceDetail 获取实例详情（审批进度列表 + 流程定义 + 表单等装配视图）。
	// 权限：actor.UserID 必须是 发起人 / 该实例任一任务 assignee（含已办）/ CC 抄送归属，
	// 否则返回 ErrPermissionDenied；Actor.WorkflowAdmin 放行。
	GetProcessInstanceDetail(ctx context.Context, actor Actor, processInstanceID string) (*dto.InstanceDetailResponse, error)
}
