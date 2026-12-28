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
	"errors"
	"fmt"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/utils/lock"
)

// WorkflowEngineBuilder 工作流引擎构建器接口
// 用于配置和构建工作流引擎实例
type WorkflowEngineBuilder interface {
	// SetName 设置引擎名称
	SetName(name string) WorkflowEngineBuilder

	// SetConfig 设置配置
	SetConfig(config *config.Config) WorkflowEngineBuilder

	// SetLimits 设置业务上限与默认值（可选）。显式设置优先于 Config.Limits；
	// 零值字段回落默认值，负数在 Build 时拒绝。
	SetLimits(limits config.Limits) WorkflowEngineBuilder

	// SetTaskService 设置任务服务实现
	SetTaskService(service TaskService) WorkflowEngineBuilder

	// SetProcessService 设置流程服务实现
	SetProcessService(service ProcessService) WorkflowEngineBuilder

	// SetRuntimeService 设置运行时服务实现
	SetRuntimeService(service RuntimeService) WorkflowEngineBuilder

	// SetHistoryService 设置历史服务实现
	SetHistoryService(service HistoryService) WorkflowEngineBuilder

	// SetIdentityService 设置身份服务实现
	//
	// 上层应用（如 gflow）必须通过此方法注入生产级的 IdentityService 实现。
	// 如果不注入，引擎启动时会使用内置的 Mock 实现（基于内存的测试数据），
	// 导致 UserTaskNode 中按角色/部门/主管解析审批人等功能无法获取真实数据。
	SetIdentityService(service IdentityService) WorkflowEngineBuilder

	// SetRoutingContextProvider 设置发起人组织快照提供者（可选）。
	SetRoutingContextProvider(provider RoutingContextProvider) WorkflowEngineBuilder

	// SetFormSchemaResolver 设置表单模板 schema 解析器（可选）：流程定义以 formKey
	// 引用表单模板、DSL 未内联 schema 时，引擎权限校验/详情按需取模板 schema。
	SetFormSchemaResolver(resolver FormSchemaResolver) WorkflowEngineBuilder

	// SetDialectProvider 设置自定义方言提供者
	SetDialectProvider(provider DialectProvider) WorkflowEngineBuilder

	// SetIDGenerator 设置ID生成器实现
	SetIDGenerator(generator IDGenerator) WorkflowEngineBuilder

	// SetLocker 设置分布式锁实现
	SetLocker(locker lock.Locker) WorkflowEngineBuilder

	// SetStores 注入存储实现（可选）：未给出的项回落内置 DAO。
	// 自定义实现须满足 service/store.go 的窄接口。
	SetStores(stores *Stores) WorkflowEngineBuilder

	// SetRuleChainExecutor 设置规则链执行器（可选）
	// 用于审批流程完成后触发规则链执行
	SetRuleChainExecutor(executor RuleChainExecutor) WorkflowEngineBuilder

	// SetCCTaskCreatedListener 注册 CC 抄送任务创建事件监听器（可选）。
	// 引擎在 ccTask 节点每次成功创建一条抄送任务后调用 listener。
	// 不设置（nil）时引擎仅写 wf_task，不发出任何事件。
	// 上层应用（如 gflow）通常在此回调里写 notifications 表。
	SetCCTaskCreatedListener(listener CCTaskCreatedListener) WorkflowEngineBuilder

	// AddCCTaskCreatedListener 追加一个 CC 事件监听器（可多次调用）。
	// 与 SetCCTaskCreatedListener 共存：Set 的先执行，追加的按注册顺序随后。
	AddCCTaskCreatedListener(listener CCTaskCreatedListener) WorkflowEngineBuilder

	// SetTaskEventListener 注册任务事件监听器（可选）。
	// 引擎在 userTask 创建、转办、驳回、终止、完成等关键节点调用 listener。
	// 不设置（nil）时引擎仅写 wf_task，不发出任何事件。
	// 上层应用（如 gflow）通常在此回调里写 notifications 表 + 推 WebSocket。
	SetTaskEventListener(listener TaskEventListener) WorkflowEngineBuilder

	// AddTaskEventListener 追加一个任务事件监听器（可多次调用）。
	// 与 SetTaskEventListener 共存：Set 的先执行，追加的按注册顺序随后。
	// 适用场景：通知、审计、WebSocket 推送分属不同模块，各自注册互不覆盖。
	AddTaskEventListener(listener TaskEventListener) WorkflowEngineBuilder

	// AddActionInterceptor 追加一个任务动作拦截器（可多次调用，按注册顺序执行），
	// 语义见 ActionInterceptor。不注册时引擎行为不变。
	AddActionInterceptor(interceptor ActionInterceptor) WorkflowEngineBuilder

	// AddTransactionalTaskEventListener 追加一个事务内任务事件监听器（可多次调用，
	// 按注册顺序执行），语义见 TransactionalTaskEventListener。不注册时事件派发
	// 行为不变。
	AddTransactionalTaskEventListener(listener TransactionalTaskEventListener) WorkflowEngineBuilder

	// SetMetricsListener 注册引擎内部运行指标监听器（可选）。
	// 同步接收实例行锁事务、驱动门闩等待、流程定义池装载/重载与链驱动失败样本，
	// 语义见 MetricsListener / MetricEvent。不注册时引擎零采集、行为不变。
	SetMetricsListener(listener MetricsListener) WorkflowEngineBuilder

	// SetMessageCatalog 设置消息目录（可选）；不设置时使用默认中文实现。
	SetMessageCatalog(catalog MessageCatalog) WorkflowEngineBuilder

	// SetLocaleProvider 设置语言环境提供者（可选）；不设置时默认 "zh-CN"。
	SetLocaleProvider(provider LocaleProvider) WorkflowEngineBuilder

	// SetClock 设置统计日切/日期解析时钟（可选）；显式注入优先于 Config.TimeZone。
	SetClock(clock Clock) WorkflowEngineBuilder

	// SetSecretProvider 设置接口密钥解析器（可选）：httpCall 等节点解析
	// secret://<name> 引用；未注入时遇到 secret:// 引用按 ErrValidation 拒绝。
	SetSecretProvider(provider SecretProvider) WorkflowEngineBuilder

	// SetFormPolicy 设置表单策略（可选）。compat 模式下仅存储不调用；
	// shadow/spi 模式下必须注入：shadow 只做影子比对（仍返回 compat 结果），
	// spi 由策略接管字段权限/动作开关/发起范围/强制 diff。
	SetFormPolicy(policy FormPolicy) WorkflowEngineBuilder

	// SetAttachmentPolicy 设置附件策略（可选）。spi 模式下由策略接管附件校验；
	// shadow 模式下额外做影子比对。
	SetAttachmentPolicy(policy AttachmentPolicy) WorkflowEngineBuilder

	// SetFormPolicyMode 设置表单策略模式：compat（默认，旧内置逻辑）/
	// shadow（影子比对，行为不变）/ spi（宿主策略接管）。
	// 非法值或 shadow/spi 未注入 FormPolicy 在 Build 时返回错误。
	SetFormPolicyMode(mode string) WorkflowEngineBuilder

	// SetLogger 设置引擎日志器（可选）；未设置时使用 logrus.StandardLogger()。
	// 仅影响引擎新增的结构化日志路径，不替换工程内既有全局日志调用。
	SetLogger(logger *logrus.Logger) WorkflowEngineBuilder

	// RequireIdentityService makes Build fail if no IdentityService was set
	// or if the one set is the engine's built-in mock. Production entrypoints
	// should call this; tests and examples should not.
	//
	// Rationale: the built-in test mock (and service/identitytest) returns synthetic users for
	// ANY input, so deployments that forget to inject a real one silently
	// route approvals to fake user001-user005. This switch turns that footgun
	// into a hard error at startup.
	RequireIdentityService() WorkflowEngineBuilder

	// Build 构建工作流引擎实例。
	// 注意：Build 返回的引擎尚未启动——数据库连接在 Start 内才建立，
	// 启动前调用 GetDB()/各服务查询会得到空数据或未定义行为。
	// 标准时序：NewWorkflowEngineBuilder → Set* 配置 → Build() → engine.Start(ctx)。
	Build() (WorkflowEngine, error)
}

// WorkflowEngineBuilderImpl 工作流引擎构建器实现类
// 用于配置和构建工作流引擎实例
type WorkflowEngineBuilderImpl struct {
	name                   string
	config                 *config.Config
	limits                 *config.Limits
	taskService            TaskService
	processService         ProcessService
	runtimeService         RuntimeService
	historyService         HistoryService
	identityService        IdentityService
	routingContextProvider RoutingContextProvider
	formSchemaResolver     FormSchemaResolver
	dialectProviders       []DialectProvider
	idGenerator            IDGenerator
	locker                 lock.Locker
	stores                 *Stores
	ruleChainExecutor      RuleChainExecutor
	ccTaskCreatedListener  CCTaskCreatedListener
	taskEventListener      TaskEventListener
	metricsListener        MetricsListener
	messageCatalog         MessageCatalog
	localeProvider         LocaleProvider
	clock                  Clock
	formPolicy             FormPolicy
	attachmentPolicy       AttachmentPolicy
	formPolicyMode         string
	secretProvider         SecretProvider
	logger                 *logrus.Logger
	// Add* 追加的额外监听器，Build 时排在 Set 注册的之后
	extraCCListeners   []CCTaskCreatedListener
	extraTaskListeners []TaskEventListener
	// AddActionInterceptor 追加的动作拦截器，按注册顺序执行
	actionInterceptors []ActionInterceptor
	// AddTransactionalTaskEventListener 追加的事务内事件监听器，按注册顺序执行
	transactionalListeners []TransactionalTaskEventListener
	// requireRealIdentity, when true, makes Build reject nil or mock IdentityService.
	// Set via RequireIdentityService(); production entrypoints should opt in.
	requireRealIdentity bool
}

// NewWorkflowEngineBuilder 创建工作流引擎构建器
func NewWorkflowEngineBuilder() WorkflowEngineBuilder {
	return &WorkflowEngineBuilderImpl{
		name: "DefaultWorkflowEngine",
	}
}

// SetName 设置引擎名称
func (b *WorkflowEngineBuilderImpl) SetName(name string) WorkflowEngineBuilder {
	b.name = name
	return b
}

// SetConfig 设置数据库配置
func (b *WorkflowEngineBuilderImpl) SetConfig(c *config.Config) WorkflowEngineBuilder {
	b.config = c
	return b
}

// SetLimits 设置业务上限与默认值（可选）。
func (b *WorkflowEngineBuilderImpl) SetLimits(limits config.Limits) WorkflowEngineBuilder {
	l := limits
	b.limits = &l
	return b
}

// SetTaskService 设置任务服务实现
func (b *WorkflowEngineBuilderImpl) SetTaskService(service TaskService) WorkflowEngineBuilder {
	b.taskService = service
	return b
}

// SetProcessService 设置流程服务实现
func (b *WorkflowEngineBuilderImpl) SetProcessService(service ProcessService) WorkflowEngineBuilder {
	b.processService = service
	return b
}

// SetRuntimeService 设置运行时服务实现
func (b *WorkflowEngineBuilderImpl) SetRuntimeService(service RuntimeService) WorkflowEngineBuilder {
	b.runtimeService = service
	return b
}

// SetHistoryService 设置历史服务实现
func (b *WorkflowEngineBuilderImpl) SetHistoryService(service HistoryService) WorkflowEngineBuilder {
	b.historyService = service
	return b
}

// SetIdentityService 设置身份服务实现
func (b *WorkflowEngineBuilderImpl) SetIdentityService(service IdentityService) WorkflowEngineBuilder {
	b.identityService = service
	return b
}

// SetRoutingContextProvider 设置发起人组织快照提供者（可选）。
func (b *WorkflowEngineBuilderImpl) SetRoutingContextProvider(provider RoutingContextProvider) WorkflowEngineBuilder {
	b.routingContextProvider = provider
	return b
}

// SetFormSchemaResolver 设置表单模板 schema 解析器（可选）。
func (b *WorkflowEngineBuilderImpl) SetFormSchemaResolver(resolver FormSchemaResolver) WorkflowEngineBuilder {
	b.formSchemaResolver = resolver
	return b
}

// SetDialectProvider 设置自定义方言提供者
func (b *WorkflowEngineBuilderImpl) SetDialectProvider(provider DialectProvider) WorkflowEngineBuilder {
	if provider != nil {
		b.dialectProviders = append(b.dialectProviders, provider)
	}
	return b
}

// SetIDGenerator 设置ID生成器实现（作用于本引擎实例的实体 ID）。
// 注意：不再隐式改写进程级 DefaultIDGenerator——多引擎实例共存时互不污染；
// 若希望事件派发（EventID）也使用自定义生成器，请显式调用 SetDefaultIDGenerator。
func (b *WorkflowEngineBuilderImpl) SetIDGenerator(generator IDGenerator) WorkflowEngineBuilder {
	b.idGenerator = generator
	return b
}

// SetLocker 设置分布式锁实现
func (b *WorkflowEngineBuilderImpl) SetLocker(locker lock.Locker) WorkflowEngineBuilder {
	b.locker = locker
	return b
}

// SetStores 设置存储实现注入
func (b *WorkflowEngineBuilderImpl) SetStores(stores *Stores) WorkflowEngineBuilder {
	b.stores = stores
	return b
}

// SetRuleChainExecutor 设置规则链执行器（可选）
// 用于审批流程完成后触发规则链执行
func (b *WorkflowEngineBuilderImpl) SetRuleChainExecutor(executor RuleChainExecutor) WorkflowEngineBuilder {
	b.ruleChainExecutor = executor
	return b
}

// SetCCTaskCreatedListener 注册 CC 抄送任务创建事件监听器（可选）。
func (b *WorkflowEngineBuilderImpl) SetCCTaskCreatedListener(listener CCTaskCreatedListener) WorkflowEngineBuilder {
	b.ccTaskCreatedListener = listener
	return b
}

// AddCCTaskCreatedListener 追加 CC 事件监听器（可多次调用）。
func (b *WorkflowEngineBuilderImpl) AddCCTaskCreatedListener(listener CCTaskCreatedListener) WorkflowEngineBuilder {
	if listener != nil {
		b.extraCCListeners = append(b.extraCCListeners, listener)
	}
	return b
}

// SetTaskEventListener 设置任务事件监听器
func (b *WorkflowEngineBuilderImpl) SetTaskEventListener(listener TaskEventListener) WorkflowEngineBuilder {
	b.taskEventListener = listener
	return b
}

// AddTaskEventListener 追加任务事件监听器（可多次调用）。
func (b *WorkflowEngineBuilderImpl) AddTaskEventListener(listener TaskEventListener) WorkflowEngineBuilder {
	if listener != nil {
		b.extraTaskListeners = append(b.extraTaskListeners, listener)
	}
	return b
}

// AddActionInterceptor 追加动作拦截器，nil 忽略。
func (b *WorkflowEngineBuilderImpl) AddActionInterceptor(interceptor ActionInterceptor) WorkflowEngineBuilder {
	if interceptor != nil {
		b.actionInterceptors = append(b.actionInterceptors, interceptor)
	}
	return b
}

// AddTransactionalTaskEventListener 追加事务内事件监听器，nil 忽略。
func (b *WorkflowEngineBuilderImpl) AddTransactionalTaskEventListener(listener TransactionalTaskEventListener) WorkflowEngineBuilder {
	if listener != nil {
		b.transactionalListeners = append(b.transactionalListeners, listener)
	}
	return b
}

// SetMetricsListener 注册引擎内部运行指标监听器（可选），nil 忽略。
func (b *WorkflowEngineBuilderImpl) SetMetricsListener(listener MetricsListener) WorkflowEngineBuilder {
	b.metricsListener = listener
	return b
}

// SetMessageCatalog 设置消息目录（可选）。
func (b *WorkflowEngineBuilderImpl) SetMessageCatalog(catalog MessageCatalog) WorkflowEngineBuilder {
	b.messageCatalog = catalog
	return b
}

// SetLocaleProvider 设置语言环境提供者（可选）。
func (b *WorkflowEngineBuilderImpl) SetLocaleProvider(provider LocaleProvider) WorkflowEngineBuilder {
	b.localeProvider = provider
	return b
}

// SetClock 设置时钟（可选），显式注入优先于 Config.TimeZone。
func (b *WorkflowEngineBuilderImpl) SetClock(clock Clock) WorkflowEngineBuilder {
	b.clock = clock
	return b
}

// SetSecretProvider 设置接口密钥解析器（可选）。
func (b *WorkflowEngineBuilderImpl) SetSecretProvider(provider SecretProvider) WorkflowEngineBuilder {
	b.secretProvider = provider
	return b
}

// SetFormPolicy 设置表单策略（可选）。
func (b *WorkflowEngineBuilderImpl) SetFormPolicy(policy FormPolicy) WorkflowEngineBuilder {
	b.formPolicy = policy
	return b
}

// SetAttachmentPolicy 设置附件策略（可选）。
func (b *WorkflowEngineBuilderImpl) SetAttachmentPolicy(policy AttachmentPolicy) WorkflowEngineBuilder {
	b.attachmentPolicy = policy
	return b
}

// SetFormPolicyMode 设置表单策略模式（compat 默认 / shadow 影子比对 / spi 宿主策略接管）。
func (b *WorkflowEngineBuilderImpl) SetFormPolicyMode(mode string) WorkflowEngineBuilder {
	b.formPolicyMode = mode
	return b
}

// SetLogger 设置引擎日志器（可选）。
func (b *WorkflowEngineBuilderImpl) SetLogger(logger *logrus.Logger) WorkflowEngineBuilder {
	b.logger = logger
	return b
}

// RequireIdentityService makes Build fail if no IdentityService was set or if
// the one set is the engine's built-in mock. Production entrypoints should
// call this; tests and examples should not.
//
// Rationale: the built-in mock returns synthetic users for ANY input, so
// deployments that forget to inject a real one silently route approvals to
// fake user001-user005. Flipping this switch turns the footgun into a hard
// startup error.
func (b *WorkflowEngineBuilderImpl) RequireIdentityService() WorkflowEngineBuilder {
	b.requireRealIdentity = true
	return b
}

// Build 构建工作流引擎实例
func (b *WorkflowEngineBuilderImpl) Build() (WorkflowEngine, error) {
	// 验证必要的配置
	if b.name == "" {
		return nil, fmt.Errorf("engine name cannot be empty")
	}
	// 表单策略模式校验：只接受 ""/compat/shadow/spi；shadow/spi 必须注入非 nil
	// FormPolicy，否则 Build 拒绝（避免“配置了 shadow/spi 但漏注入”静默失效）。
	switch b.formPolicyMode {
	case "", FormPolicyModeCompat, FormPolicyModeShadow, FormPolicyModeSPI:
	default:
		return nil, fmt.Errorf("invalid form policy mode %q: must be %q, %q or %q",
			b.formPolicyMode, FormPolicyModeCompat, FormPolicyModeShadow, FormPolicyModeSPI)
	}
	if (b.formPolicyMode == FormPolicyModeSPI || b.formPolicyMode == FormPolicyModeShadow) && b.formPolicy == nil {
		return nil, fmt.Errorf("invalid form policy mode %q: FormPolicy must be injected via SetFormPolicy", b.formPolicyMode)
	}
	// spi 模式未注入附件策略不拦启动（附件校验回落引擎内置默认规则），但必须
	// 告警：宿主打算接管附件校验却漏调 SetAttachmentPolicy 时会静默沿用默认口径。
	if b.formPolicyMode == FormPolicyModeSPI && b.attachmentPolicy == nil {
		logger := b.logger
		if logger == nil {
			logger = logrus.StandardLogger()
		}
		logger.WithField("formPolicyMode", string(FormPolicyModeSPI)).
			Warn("form policy mode is spi but no AttachmentPolicy injected: attachment validation stays on engine built-in defaults; inject via SetAttachmentPolicy to take over")
	}

	// 注册自定义方言提供者（重复注册静默跳过，其余错误上抛）
	for _, provider := range b.dialectProviders {
		if err := RegisterDialectProvider(provider); err != nil &&
			!errors.Is(err, ErrDialectAlreadyRegistered) {
			return nil, fmt.Errorf("register dialect provider: %w", err)
		}
	}

	engine := &WorkflowEngineImpl{
		name:    b.name,
		version: Version,
		running: false,
	}

	if b.config != nil {
		engine.setConfig(b.config)
	}

	// 设置各个服务
	if b.taskService != nil {
		engine.setTaskService(b.taskService)
	}

	if b.processService != nil {
		engine.setProcessService(b.processService)
	}

	if b.runtimeService != nil {
		engine.setRuntimeService(b.runtimeService)
	}

	if b.historyService != nil {
		engine.setHistoryService(b.historyService)
	}

	if b.identityService != nil {
		engine.setIdentityService(b.identityService)
	}

	if b.routingContextProvider != nil {
		engine.setRoutingContextProvider(b.routingContextProvider)
	}
	if b.formSchemaResolver != nil {
		engine.setFormSchemaResolver(b.formSchemaResolver)
	}

	// Production guard: if RequireIdentityService was called, reject nil or
	// mock wiring. The fallback to the package mock happens later
	// inside WorkflowEngineImpl.initServices(); checking here catches both
	// "forgot to call SetIdentityService" and "set the mock explicitly" before
	// the engine reaches Start().
	if b.requireRealIdentity {
		if b.identityService == nil || isMockIdentity(b.identityService) {
			return nil, fmt.Errorf("real IdentityService required (Builder.RequireIdentityService was called) but mock or nil was provided")
		}
	}

	if b.idGenerator != nil {
		engine.setIDGenerator(b.idGenerator)
	} else {
		// 未显式设置时兜底独立实例：发起流程生成实例 ID 前就会用到，nil 在
		// 首次 GenerateInstanceID 上 panic。不回写进程级 DefaultIDGenerator，
		// 多引擎共存互不污染（与 SetIDGenerator 的契约一致）。
		engine.setIDGenerator(NewIDGenerator())
	}
	if b.locker != nil {
		engine.setLocker(b.locker)
	}
	engine.setStores(b.stores)
	if b.ruleChainExecutor != nil {
		engine.setRuleChainExecutor(b.ruleChainExecutor)
	}
	engine.setCCTaskCreatedListener(b.ccTaskCreatedListener)
	engine.setTaskEventListener(b.taskEventListener)
	for _, l := range b.extraCCListeners {
		engine.addCCTaskCreatedListener(l)
	}
	for _, l := range b.extraTaskListeners {
		engine.addTaskEventListener(l)
	}
	for _, i := range b.actionInterceptors {
		engine.addActionInterceptor(i)
	}
	for _, l := range b.transactionalListeners {
		engine.addTransactionalTaskEventListener(l)
	}
	engine.setMetricsListener(b.metricsListener)
	if b.messageCatalog != nil {
		engine.setMessageCatalog(b.messageCatalog)
	}
	if b.localeProvider != nil {
		engine.setLocaleProvider(b.localeProvider)
	}
	if b.clock != nil {
		engine.setClock(b.clock)
	}
	if b.formPolicy != nil {
		engine.setFormPolicy(b.formPolicy)
	}
	if b.attachmentPolicy != nil {
		engine.setAttachmentPolicy(b.attachmentPolicy)
	}
	if b.formPolicyMode != "" {
		engine.setFormPolicyMode(b.formPolicyMode)
	}
	if b.secretProvider != nil {
		engine.setSecretProvider(b.secretProvider)
	}
	if b.logger != nil {
		engine.setLogger(b.logger)
	}
	// 业务上限：Builder.SetLimits 优先于 Config.Limits；均未设置用默认值。
	limits := config.DefaultLimits()
	if b.config != nil && b.config.Limits != nil {
		if err := b.config.Limits.Validate(); err != nil {
			return nil, fmt.Errorf("invalid limits config: %w", err)
		}
		limits = b.config.Limits.WithDefaults()
	}
	if b.limits != nil {
		if err := b.limits.Validate(); err != nil {
			return nil, fmt.Errorf("invalid limits config: %w", err)
		}
		limits = b.limits.WithDefaults()
	}
	engine.setLimits(limits)
	return engine, nil
}
