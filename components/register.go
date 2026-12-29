package components

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"context"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/utils/maps"
	"github.com/sirupsen/logrus"
)

// registerNode 幂等注册节点。rulego.Registry 是进程级全局单例，
// 应用启动与集成测试都会重复调用注册，"already exists" 是预期跳过；
// 其余错误（非重复注册）如实上抛。
func registerNode(node types.Node) error {
	if err := rulego.Registry.Register(node); err != nil {
		if strings.Contains(err.Error(), "already exists") {
			logrus.WithError(err).Debugf("node %s already registered, skip (idempotent)", node.Type())
			return nil
		}
		return err
	}
	return nil
}

// ComponentDeps 工作流组件注册依赖。
// 字段按名填充，避免长位置参数（多个同类型接口）传错位。
type ComponentDeps struct {
	// TaskService 任务服务（必填；内部接口：组件推进流程时需要会签子任务管理/
	// 节点任务归档等引擎内部机制，经 engine.GetTaskServiceInternal() 获取）
	TaskService service.TaskServiceInternal
	// IdentityService 身份解析服务。生产必须注入对接真实用户/角色/部门数据的实现；
	// 内置 Mock 只用于测试，用 Builder.RequireIdentityService 可在构建期拦截。
	IdentityService service.IdentityService
	// RuntimeService 运行时服务（必填；内部接口：组件需要 ExecuteNext 续跑、
	// 子流程启动等引擎内部机制，经 engine.GetRuntimeServiceInternal() 获取）
	RuntimeService service.RuntimeServiceInternal
	// CCTaskCreatedListener 抄送任务创建事件监听器（可选）。nil 时 CCTaskNode
	// 仅写 wf_task，不发出任何事件。
	CCTaskCreatedListener service.CCTaskCreatedListener
	// TaskEventListener 任务生命周期事件监听器（分配/完成/拒绝等，可选）。
	// nil 时 UserTaskNode 的 fireTaskEvent / fireRejectedEvent 会早退。
	TaskEventListener service.TaskEventListener
	// AutomationExecutor AutomationCallNode 跨池调用自动化规则链的执行器（可选）。
	// nil 时节点仍注册但运行时 TellFailure（bridge 未启用场景）。
	AutomationExecutor service.RuleChainExecutor
	// AttachmentResolver 附件解析器（可选）。AIAgentNode 组装多模态输入时把
	// 附件解析成模型可用形态（图片绝对路径/文档文本）。nil 时附件保持
	// 纯文本行为（文件名+地址），完全向后兼容。
	AttachmentResolver service.AttachmentResolver
	// ServiceFuncs 服务任务函数（可选）。宿主业务函数随组件引导一并注册，
	// 等价于逐个调 Services.Register；统一入口是为了集成方一次调用完成装配。
	// 运行时 ServiceTaskNode 按 functionName 在注册表查找，未注册的函数在部署期即被拦截。
	ServiceFuncs []ServiceFunc
	// Limits 业务上限与默认值（可选）。零值字段回落默认；
	// RegisterFromEngine 自动从 engine.GetLimits() 装配。
	Limits config.Limits
	// AttachmentPolicy 附件策略（可选）。AIAgentNode 组装多模态输入时用
	// ResolveFieldKey 决定表单附件字段键（默认 "attachments"）。
	AttachmentPolicy service.AttachmentPolicy
	// ServiceFuncAuthorizer 服务函数运行时授权（可选）：按（租户, 函数名）校验，
	// 返回 error 时拒绝调用并 Fail-closed（nil=兼容放行）。
	ServiceFuncAuthorizer func(tenantID, funcName string) error
	// SecretProvider 接口密钥解析器（可选）：httpCall 解析 secret:// 引用。
	SecretProvider service.SecretProvider
	// MetricsListener 引擎指标监听器（可选）：组件层 SPI 调用上报 MetricKindSPICall。
	MetricsListener service.MetricsListener
	// Clock 引擎时钟（可选）：userTask/waitTask 的 due_date 写入与逾期巡检比较
	// 必须同一时钟，config.time_zone 与进程时区不一致时才不会错位。nil=进程本地时区。
	Clock service.Clock
}

// Register 引擎统一装配入口：注册全部 BPM 节点类型并注入依赖，
// 同时注册宿主提供的服务任务函数（deps.ServiceFuncs）。
// 宿主应用启动时调用一次；幂等，重复调用安全。
// 必填依赖（TaskService/IdentityService/RuntimeService）为 nil 时报错拒绝，
// 绝不把 nil 依赖注册进全局 Registry 占坑。
func Register(deps ComponentDeps) error {
	if err := validateDeps(deps); err != nil {
		return err
	}
	warnIfDepsMismatch(deps)

	taskService := deps.TaskService
	identityService := deps.IdentityService
	runtimeService := deps.RuntimeService
	ccTaskCreatedListener := deps.CCTaskCreatedListener
	taskEventListener := deps.TaskEventListener

	// 注入全局自动化执行器（AutomationCallNode.New 引用）
	SetAutomationExecutor(deps.AutomationExecutor)

	// 注入全局附件解析器（AIAgentNode 多模态输入引用；nil 合法）
	SetAttachmentResolver(deps.AttachmentResolver)

	// 注入业务上限（节点默认超时/重试/重走上限等；零值回落默认）
	SetLimits(deps.Limits)

	// 注入服务函数运行时授权（nil=兼容放行）
	Services.SetRuntimeAuthorizer(deps.ServiceFuncAuthorizer)

	// 注入组件层 SPI 调用指标监听（nil=不采集）
	SetMetricsListener(deps.MetricsListener)

	// 注入实例终态哨兵（httpCall/serviceTask 重试引用）：重试在节点 OnMsg 内同步
	// 进行，感知不到实例被并发终止/完成；每轮退避前经运行时服务查一次运行态，
	// 命中终态立即中止，不对已终态实例继续重试副作用。查询失败/实现未提供该
	// 能力（测试替身）视为可执行（放行），退化为仅按重试预算兜底。
	// 窄接口断言而非大接口直调：替身嵌入 RuntimeServiceInternal 但未实现
	// IsInstanceExecutable，直调会在运行期 panic。
	type instanceExecutableChecker interface {
		IsInstanceExecutable(ctx context.Context, instanceID string) (bool, error)
	}
	if checker, ok := runtimeService.(instanceExecutableChecker); ok {
		SetRetryAbortHook(func(msg types.RuleMsg) bool {
			instanceID := ""
			if msg.Metadata != nil {
				instanceID = msg.Metadata.GetValue(constants.KeyInstanceID)
			}
			if instanceID == "" {
				return false
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			exec, err := checker.IsInstanceExecutable(ctx, instanceID)
			if err != nil {
				return false // 查询失败放行：不因 DB 抖动误杀正常重试
			}
			return !exec
		})
	}

	// 注入 serviceTask 函数名校验器：注册表（components.Services）在本包，
	// service 层部署期校验经回调取用，避免 service→components 循环依赖。
	service.SetServiceFunctionChecker(func(name string) bool {
		_, ok := Services.Get(name)
		return ok
	})

	// 注入节点配置校验器：各节点配置结构在本包，部署期拦截非法配置。
	service.SetNodeConfigValidator(ValidateNodeConfiguration)

	// 注入审批人预览解析器：实例详情的"后续审批人"预测复用节点的审批人解析
	// 逻辑（角色/部门/多级上级展开、发起人自选表达式求值、自审过滤），保证
	// 预测名单与实际建任务名单同源。
	identity := deps.IdentityService
	service.SetApproverPreviewResolver(func(cfg map[string]interface{}, tenantID, owner string, variables map[string]interface{}) *service.ApproverPreview {
		var c UserTaskNodeConfiguration
		if err := maps.Map2Struct(cfg, &c); err != nil {
			return &service.ApproverPreview{Unresolved: "noAssignee"}
		}
		c.Normalize()
		preview := &service.ApproverPreview{ApproverType: c.Approver.Type}
		node := &UserTaskNode{IdentityService: identity, Config: c}
		if err := node.compileTemplates(); err != nil {
			preview.Unresolved = "noAssignee"
			return preview
		}
		assignees, err := node.resolveAssignees(context.Background(), tenantID, owner, variables)
		if err != nil || len(assignees) == 0 {
			switch {
			case identity == nil:
				preview.Unresolved = "identityUnavailable"
			case enums.CandidateType(c.Approver.Type) == enums.CandidateTypeInitiatorSelect:
				preview.Unresolved = "initiatorSelect"
			default:
				preview.Unresolved = "noAssignee"
			}
			return preview
		}
		preview.Assignees = assignees
		return preview
	})

	// 注册用户任务节点。
	// registry 保留首次注册的节点实例（绑定首次调用方的依赖），
	// 同一进程内所有引擎必须共享同一套依赖。
	userTaskNode := &UserTaskNode{
		TaskService:       taskService,
		IdentityService:   identityService,
		RuntimeService:    runtimeService,
		Clock:             deps.Clock,
		TaskEventListener: taskEventListener,
	}
	if err := registerNode(userTaskNode); err != nil {
		return err
	}

	// 注册抄送任务节点
	ccTaskNode := &CCTaskNode{
		TaskService:     taskService,
		TenantGuard:     service.NewTenantMembershipGuard(identityService),
		OnCCTaskCreated: ccTaskCreatedListener,
	}
	if err := registerNode(ccTaskNode); err != nil {
		return err
	}

	// 注册 automation 节点（跨池调用 rulego-server 自动化规则链）
	if err := registerNode(&AutomationCallNode{}); err != nil {
		return err
	}

	// 注册 subProcess 节点（子流程：call activity，启动独立子 BPM 实例，嵌套审批闭环）
	subProcessNode := &SubProcessNode{RuntimeService: runtimeService}
	if err := registerNode(subProcessNode); err != nil {
		return err
	}

	// 注册 AI 智能体节点（调用智能体规则链，组装上下文 + 路由输出）
	aiAgentNode := &AIAgentNode{
		RuntimeService:    runtimeService,
		TaskService:       taskService,
		TaskEventListener: taskEventListener,
		AttachmentPolicy:  deps.AttachmentPolicy,
	}
	if err := registerNode(aiAgentNode); err != nil {
		return err
	}

	// 注册 HTTP 调用节点（httpCall）。同步发起 HTTP 请求，
	// 响应按 outputMappings / 默认全平铺合并进 msg.Data（保留表单字段）。
	if err := registerNode(&HttpCallNode{SecretProvider: deps.SecretProvider}); err != nil {
		return err
	}

	// 注册服务任务节点（serviceTask）。函数实现经 components.Services.Register
	// 注册（委托 action.Functions），运行时由 embed 的 FunctionsNode.OnMsg 查找调用。
	// type="serviceTask" 可能已由其它 init() 注册过，重复注册是预期（幂等）。
	if err := registerNode(&ServiceTaskNode{}); err != nil {
		return err
	}

	// 注册发起审批节点（startProcess）。规则链内以指定发起人启动 BPM 流程实例，
	// 定时链经此实现"定时自动发起审批"。BPM 设计器面板不含此节点（硬编码清单），
	// 仅经全局 Registry 出现在规则链编辑器组件面板。
	if err := registerNode(&StartProcessNode{RuntimeService: runtimeService, TenantGuard: service.NewTenantMembershipGuard(identityService)}); err != nil {
		return err
	}

	// 注册发起人（开始）节点（startTask）。节点仅作流程起点标记，无依赖。
	if err := registerNode(&StartTaskNode{}); err != nil {
		return err
	}

	// 注册等待节点（waitTask）；挂起节点类型在 wait_task_node.go 的 init() 登记。
	if err := registerNode(&WaitTaskNode{TaskService: taskService, RuntimeService: runtimeService, Clock: deps.Clock}); err != nil {
		return err
	}

	// 注册宿主提供的服务任务函数（元数据进设计器目录，实现进运行时注册表）。
	RegisterServiceFuncs(deps.ServiceFuncs)

	return nil
}

// RegisterServiceFuncs 批量注册服务任务函数：Fn 为 nil 的条目跳过
// （元数据先行、实现后补的场景），其余注册进设计器目录与运行时注册表。
// 供 Register 统一调用，也可在组件引导之外单独使用。
func RegisterServiceFuncs(funcs []ServiceFunc) {
	for _, sf := range funcs {
		if sf.Fn == nil {
			continue
		}
		Services.Register(sf.Def, sf.Fn)
	}
}

// ---- 装配防御：必填校验 + 首次依赖记录/不一致告警 ----

// validateDeps 校验必填依赖非 nil。节点按值捕获依赖后注册进全局 Registry，
// nil 依赖一旦占坑，后续正确依赖的注册会被幂等跳过，故障静默且不可恢复——
// 必须在注册前拦下。
func validateDeps(deps ComponentDeps) error {
	if deps.TaskService == nil {
		return errors.New("components: TaskService is required (engine.GetTaskServiceInternal() returned nil? start the engine first)")
	}
	if deps.IdentityService == nil {
		return errors.New("components: IdentityService is required (engine.GetIdentityService() returned nil?)")
	}
	if deps.RuntimeService == nil {
		return errors.New("components: RuntimeService is required (engine.GetRuntimeServiceInternal() returned nil? start the engine first)")
	}
	return nil
}

var (
	recordedDepsMu  sync.Mutex
	recordedDeps    ComponentDeps
	hasRecordedDeps bool
)

// warnIfDepsMismatch 记录首次注册依赖；后续注册依赖与首次不一致时大声告警。
// rulego.Registry 保留首次注册的节点实例（绑定首次调用方的依赖），
// 同一进程内所有引擎必须共享同一套依赖——不一致说明调用方传错了依赖或
// 在错误时机调用了 Register，新依赖不会生效，必须留痕。
func warnIfDepsMismatch(deps ComponentDeps) {
	recordedDepsMu.Lock()
	defer recordedDepsMu.Unlock()
	if !hasRecordedDeps {
		recordedDeps = deps
		hasRecordedDeps = true
		return
	}
	if changed := depsChanged(recordedDeps, deps); len(changed) > 0 {
		logrus.WithField("changedDeps", strings.Join(changed, ",")).
			Warn("components.Register: deps differ from first registration; rulego Registry keeps the first-bound node instances, new deps are ignored")
	}
}

// depsChanged 返回两次依赖中身份不同的字段名列表。
func depsChanged(prev, next ComponentDeps) []string {
	var changed []string
	track := func(field string, a, b any) {
		if depKey(a) != depKey(b) {
			changed = append(changed, field)
		}
	}
	track("TaskService", prev.TaskService, next.TaskService)
	track("IdentityService", prev.IdentityService, next.IdentityService)
	track("RuntimeService", prev.RuntimeService, next.RuntimeService)
	track("CCTaskCreatedListener", prev.CCTaskCreatedListener, next.CCTaskCreatedListener)
	track("TaskEventListener", prev.TaskEventListener, next.TaskEventListener)
	track("AutomationExecutor", prev.AutomationExecutor, next.AutomationExecutor)
	track("AttachmentResolver", prev.AttachmentResolver, next.AttachmentResolver)
	track("Limits", prev.Limits, next.Limits)
	track("AttachmentPolicy", prev.AttachmentPolicy, next.AttachmentPolicy)
	track("ServiceFuncAuthorizer", prev.ServiceFuncAuthorizer, next.ServiceFuncAuthorizer)
	track("SecretProvider", prev.SecretProvider, next.SecretProvider)
	track("MetricsListener", prev.MetricsListener, next.MetricsListener)
	track("Clock", prev.Clock, next.Clock)
	return changed
}

// depKey 生成依赖的身份键：指针类实现用 类型@地址，可比较值类型用值本身；
// 不可比较值类型退化为仅类型名（身份判定宁漏报不误报）。
func depKey(v any) string {
	if v == nil {
		return "<nil>"
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map, reflect.Func:
		return fmt.Sprintf("%s@%x", rv.Type(), rv.Pointer())
	default:
		if rv.Comparable() {
			return fmt.Sprintf("%s|%v", rv.Type(), v)
		}
		return fmt.Sprintf("%s@<uncomparable>", rv.Type())
	}
}
