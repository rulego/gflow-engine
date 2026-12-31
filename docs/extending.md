# GFlow Engine 二次开发指南（扩展点）

GFlow Engine 是纯 Go 库，引擎自身不带用户体系、组织架构、通知与存储策略；宿主应用经本文列出的扩展点把自有能力接进来。每节固定三段：**解决什么**、**怎么接**、**注意什么**。接口签名以源码为准，可运行的完整示例见 [examples/custom_extension](../../examples/custom_extension)。

| 扩展点 | 接口 / 入口 | 作用 |
|---|---|---|
| 审批人类型 | `components.ApproverResolver` + `RegisterApproverResolver` | 新增 `approver.type` 选人方式 |
| 指派期改投 | `components.AssigneeRedirectResolver` + `RegisterAssigneeRedirectResolver` | 建任务那一刻替换办理人（离岗代理等） |
| 服务函数 | `components.Services.Register` | `serviceTask` 节点按名调用 Go 函数 |
| 节点监听器 | DSL `userTask.additionalInfo.listeners` + `components.Services.Register` | 节点进入/离开时触发宿主函数 |
| 动作拦截器 | `Builder.AddActionInterceptor` | 审批等动作进入事务前否决或改写入参 |
| 超时动作 | `TaskService.RunOverdueActions` + `RegisterTimeoutActionHandler` | 节点超时的催办/自动办理/自定义处理 |
| 可靠事件 | `Builder.AddTransactionalTaskEventListener` | 事件与状态变更同事务落 outbox，不丢 |
| 存储实现 | `Builder.SetStores` + `service.Stores` | 在内置 DAO 之上装饰 7 张工作流表的读写（同一数据源） |
| 服务函数可见性 | `components.Services.SetVisibilityProvider` | 按租户控制设计器目录里的函数列表 |
| 挂起节点类型 | `service.RegisterSuspendNodeType` | 自定义暂停型节点参与恢复/巡检口径 |
| 身份服务 | `service.IdentityService` | 按角色/部门/组/负责人/直属上级解析审批人 |
| 数据库方言 | `service.DialectProvider` | 接入 PostgreSQL/MySQL 之外的数据库 |
| 分布式锁 | `lock.Locker` | 多实例部署的行锁互斥 |
| 消息/语言/时钟 | `service.MessageCatalog` / `LocaleProvider` / `Clock` | 文案本地化、请求 locale、统计日切与日期解析时区（Builder 注入，默认中文/本地时区） |
| 表单/附件策略 | `service.FormPolicy` / `AttachmentPolicy` | 1.6.0 已接线；`spi` 模式由宿主策略接管字段权限/动作开关/发起范围/详情只读/快照差异与附件校验 |
| 其余 | `IDGenerator` / `FormSchemaResolver` / `AttachmentResolver` / `RuleChainExecutor` | 见文末一句话索引 |

### 扩展点分层（稳定 / 高级 / 预览）

- **稳定核心**：IdentityService、Stores、Locker、DialectProvider、IDGenerator、RuleChainExecutor、任务事件监听、ActionInterceptor、MetricsListener、MessageCatalog/LocaleProvider/Clock、FormPolicy / AttachmentPolicy（1.6.0 已接线，`FormPolicyMode=compat|spi`）。签名只做增量扩展。
- **高级扩展**：ApproverResolver、AssigneeRedirectResolver、TimeoutActionHandler、SuspendNodeType、ServiceFunc 可见性、AttachmentResolver、FormSchemaResolver（deprecated，建议改用 FormPolicy）。包级注册函数（`RegisterApproverResolver` / `RegisterAssigneeRedirectResolver` / `RegisterSuspendNodeType` / `RegisterTimeoutActionHandler`）已标注 Deprecated：单进程单引擎（D26 A）下可用，后续版本迁移实例级注册。

### SPI 调用点矩阵（位置 / IO / 错误语义 / 契约测试）

| SPI / 方法 | 调用位置 | IO / 阻塞约束 | 超时与 context | panic 处理 | 失败语义 | 契约套件 |
|---|---|---|---|---|---|---|
| `FormPolicy.FilterVariables` | 审批/重提/变量接口写路径：**实例行锁事务内**；发起入口事务外 | **纯函数**：禁止 DB/HTTP/回调引擎，数据全由 `FormPolicyInput` 快照提供 | ctx 透传；引擎不设硬超时，要求快速返回 | `shadow` 模式恢复并记 mismatch；`spi` 模式按实现异常处理（宿主应保证不 panic） | `spi` error 透传（保留哨兵，fail-closed）；`shadow` 只观测不阻断 | `spitest.RunFormPolicy` |
| `FormPolicy.NormalizeStartVariables` | 发起/草稿激活/重提/续流归一：事务内或入口事务外 | 纯函数 | 同上 | 同上 | `changed=false` 时调用方保持原 JSON 不重写；`spi` panic/error fail-closed | `spitest.RunFormPolicy` |
| `FormPolicy.AllowedActions` | 审批动作前置校验（transfer/return/addSign/…/uploadAttachment）与详情按钮装配 | 纯函数（引擎传入已解析节点/流程配置） | 同上 | 同上 | `spi` 解析失败 fail-closed（`ErrPermissionDenied`）；`shadow` 只观测 | `spitest.RunFormPolicy` |
| `FormPolicy.ReadonlyFields` | 实例详情（`detail`/`detail-resubmit`/`cc` 只读字段权限） | 纯函数 | 同上 | 同上 | `spi` error 透传详情失败（fail-closed） | `spitest.RunFormPolicy` |
| `FormPolicy.CheckStartAllowed` | 发起入口/草稿激活事务外 | 仅 `starterScope=role` 时允许经宿主持久层/Identity 查询角色；其余纯函数 | 同上 | 同上 | 拒绝返回 `ErrPermissionDenied`/`ErrValidation`；`shadow` 只比较允许/拒绝 | `spitest.RunFormPolicy` |
| `FormPolicy.DiffVariables` | 详情时间线行级修改标记（读路径） | 纯函数 | 同上 | 同上 | 无 error 通道；`shadow` 比较计数并上报 | `spitest.RunFormPolicy` |
| `AttachmentPolicy.ResolveFieldKey` / `ValidateRefs` | 审批/退回附件提交（**实例行锁事务内**）、AI 节点附件组装 | 纯函数（字段键/引用校验） | ctx 透传 | `shadow` 恢复并记 mismatch；`spi` 宿主保证不 panic | `spi` 拒绝 error 透传（`ErrValidation`）；`shadow` 只观测 | `spitest.RunAttachmentPolicy` |
| `IdentityService`（含可选接口 `TenantMembershipChecker`/`TenantMembershipBatchChecker`/`ActiveUserChecker`/`TenantAdminResolver`/`*ManagerProvider`） | 审批人解析节点协程；startProcess/ccTask/转派/委派/改派/发起校验入口；统计与待办候选查询 | 允许读宿主数据源；应快速返回 | ctx 透传；无引擎强制超时 | 调用方（节点/服务）panic 兜底策略；实现不应 panic | 查询失败按调用方 fail-closed（不静默走空审批人/放行）；跨租户返回空集合 | `spitest.RunIdentity` / `spitest.RunTenantMembership` |
| `ApproverResolver.Resolve/Validate/PoolCandidates` | 建任务节点执行协程（解析审批人）；部署期 `Validate`；候选池 `PoolCandidates` | 应快速、无阻塞；不得回调引擎 | 无强制超时（`Resolve` 在节点 goroutine 内同步） | `UserTaskNode` 节点级 panic 兜底转 Failure；`Resolve` 返回值会做错误处理 | `Resolve` 返回 error 按节点失败（fail-closed）；`(nil,nil)` 落空审批人策略 | `spitest.RunApproverResolver` |
| `AssigneeRedirectResolver.ResolveRedirect` | 建任务前对每个办理人询问（节点协程） | 快速返回；无重 IO | 无强制超时 | 单次调用 recover，panic 转 error 并按不改投处理 | 返回 error 按不改投处理（不阻断建任务） | 见 `spitest` 约定/组件测试 |
| `FormSchemaResolver.GetFormSchemaJSON` | 权限/详情/统计等定义解析（事务内或外均可能调用） | 宿主应加缓存/快速返回；禁止回调引擎 | ctx 透传；无硬超时 | 无额外恢复（调用方路径） | 返回 `false` 按无 schema 降级（既有行为）；实现应自行容错 | 既有解析器单测 |
| `ActionInterceptor.Intercept` | 公共动作入口、进入状态机事务**之前** | 不得依赖引擎未提交状态；external IO 由宿主自控 | ctx 透传；无硬超时 | 单次调用 recover → `ErrInterceptorFailed` | 返回带业务哨兵 error=否决（4xx）；裸 error/panic=执行故障（5xx），fail-closed | 既有拦截器测试 |
| `RuleChainExecutor.Execute/ExecuteAsync/ExecuteAndCollect` | AI/automation 节点协程、流程完成后触发（`TaskCreator.triggerOnCompleted`） | 同步调用、宿主自保超时/并发安全；不得阻塞驱动线程 | AI 同步调用将 `TimeoutSec` 传入 `ExecuteAndCollect`；其余 ctx 透传 | 节点级 panic 兜底 | 返回 error 节点失败/记录告警；失败不回调引擎状态写接口 | 既有节点测试 |
| `ServiceFunc`（`serviceTask` 函数） | 节点执行协程（同步） | 宿主自保超时/幂等/并发安全 | ctx 透传 | `ServiceTaskNode` recover → Failure | 未注册函数部署期拦截；运行时失败走 Failure 边 | 既有节点测试 |
| `TaskEventListener` / `TransactionalTaskEventListener` | 提交后异步/同事务事件派发 | 事务内监听不得重 IO/回调引擎；后者须幂等 | ctx 透传 | 引擎逐监听 recover 并记日志 | 事务内监听失败按既定语义处理（见事件文档）；不再反向写状态 | — |
| `SecretProvider.ResolveSecret` | `httpCall` 节点协程：渲染后对整值 `secret://<name>` 解析 | 允许读取密钥服务；禁止把明文写日志/返回错误 | ctx 透传；无硬超时 | 节点级 panic 兜底 | 未注入/解析失败 `ErrValidation`（fail-closed，不发送字面量）；错误与日志脱敏 | 既有 httpCall 密钥测试 |
| `SchemaVerifier.Verify` | 宿主启动前/巡检显式调用（引擎不自动调用） | 只读探测（information_schema/列精度），不改库 | ctx 透传 | 调用方处理 | 精度不足返回 error；表/列缺失与探测失败 advisory 告警 | — |
| `DiagnosticsProvider.GetInstanceDiagnostics` | 宿主诊断/管理入口（只读） | 单次 DB 查询（实例+运行任务计数） | ctx 透传 | 调用方处理 | 跨租户按 `ErrInstanceNotFound` 伪装；不返回变量内容 | 既有诊断测试 |
| `Locker` / `DialectProvider` / `IDGenerator` / `Stores` | 基础设施注入 | 见各接口文档 | — | — | 启动期/运行期错误按各路径透传 | 既有基础设施测试 |

通用约定：SPI 实现不得回调引擎修改当前状态；未注入时引擎回落 Noop/默认实现，行为与未引入扩展一致。`FormPolicyMode=compat` 不调用策略；`shadow` 保留 compat 结果并同步调用策略做影子比对（纯函数、事务内允许调用；异常/差异只记 `MetricKindFormPolicy` 与结构化日志，不阻断业务）；`spi` 由策略接管且失败 fail-closed。

## 1. 审批人类型（ApproverResolver）

**解决什么**：DSL 里 `approver.type` 内置 9 种取值（`user`/`role`/`dept`/`manager`/`directManager`/`multiLevelManager`/`multiLevelDirectManager`/`initiatorSelect`/`initiatorSelf`，见 [dsl-reference.md](dsl-reference.md)）。宿主要用岗位、外部通讯录、动态规则等自己的选人方式时，注册新类型即可在设计器与 DSL 里直接使用。

**怎么接**：实现 `components.ApproverResolver` 接口的三个方法——`Resolve`（运行期解析成员用户 ID）、`Validate`（部署期校验该类型的必填配置）、`PoolCandidates`（组池候选，非组池类型返回 nil）——然后在启动期注册：

```go
// 类型名即 DSL 里的 approver.type 取值
if err := components.RegisterApproverResolver(enums.CandidateType("position"), myResolver); err != nil {
    log.Fatalf("注册审批人类型失败: %v", err)
}
```

**注意什么**：同类型已注册（含内置类型）时返回 `components.ErrApproverResolverAlreadyRegistered`，先注册者生效——只能加新类型，不能复用内置类型名覆盖内置策略。`Resolve` 返回 error 按节点失败处理，返回 `(nil, nil)` 表示该节点无审批人、落空审批人策略，两者语义不同；`Validate` 返回的问题列表会在部署期校验中拒绝非法配置。

## 2. 服务函数（ServiceFunc）

**解决什么**：`serviceTask` 节点按 `functionName` 调用 Go 函数，宿主的发通知、写入业务系统等能力经此暴露给流程编排。

**怎么接**：逐个注册：

```go
components.Services.Register(components.ServiceFuncDef{
    Name:     "NotificationService.sendApprovalNotification",
    Label:    "发送审批结果通知",
    Desc:     "审批流程结束时向发起人发送结果通知",
    Category: "通知",
}, func(ctx types.RuleContext, msg types.RuleMsg) {
    // 宿主业务逻辑；处理完成后必须 TellSuccess / TellFailure 收尾
    ctx.TellSuccess(msg)
})
```

或经 `components.RegisterFromEngine(engine, components.WithServiceFuncs(serviceFuncs))` 随组件引导一次性注册，两条路径等价。元数据进设计器目录（`Services.ListForTenant`），实现进运行时注册表（rulego 的 `action.Functions`）。

**注意什么**：`serviceTask` 节点引用未注册的函数名会在部署期被拦截（报 "function is not registered"），所以函数注册要先于流程部署。勿绕过入口直调 rulego 的 `action.Functions.Register`——那样运行时能跑但设计器目录看不到元数据。同名重复注册会覆盖（打 Warn 留痕），支持宿主启动期幂等重注册。

## 3. 动作拦截器（ActionInterceptor）

**解决什么**：审批、驳回、转办等任务动作在进入状态机事务之前，宿主要做风控、合规校验，或改写审批入参（补充变量、规范审批意见、附带附件）。

**怎么接**：经 Builder 注册，可多次调用，按注册顺序依次执行：

```go
builder.AddActionInterceptor(service.ActionInterceptorFunc(func(ctx context.Context, in *service.ActionInput) error {
	if in.Action != service.TaskActionApprove {
		return nil
	}
	// 否决：已带业务哨兵的错误保留类别（这里宿主映射 403）
	if !riskService.Allowed(ctx, in.Actor.UserID, in.Task.ProcessInstanceID) {
		return fmt.Errorf("risk control: %w", service.ErrPermissionDenied)
	}
	// 改写：Variables 为 nil 时先赋一个新 map
	if in.Variables == nil {
		in.Variables = map[string]interface{}{}
	}
	in.Variables["approvedByRisk"] = true
	return nil
}))
```

**注意什么**：

- **执行时机先于引擎鉴权**：拦截器在公共入口取到任务后、进入状态机事务前同步执行；引擎自身的办理人校验与状态校验在其后。所以拦截器执行时调用方未必有权执行该动作——涉及外部调用或敏感数据前，先比对 `in.Task` 的受理人与 `in.Actor`。任务不存在时引擎返回 not found，存在则返回拦截器的错误，两者可区分——未通过鉴权的调用方能借此探测任务 ID 是否存在；拦截器里的外部调用（风控、审计写）对注定因无权或状态不符而失败的请求也会执行一次。
- **`Task` 是只读的入口快照**：后续写路径以事务内重读的任务为准，拦截器不得依赖它做最终判定，也不应修改它。
- **可改写范围**：`approve`/`reject`/`complete` 三个动作可改写 `Variables`、`Comment`、`Attachments`，引擎按改写后的值执行；其余动作（转办、协办、加减签等）的入参只读。改写的变量仍要过表单字段权限与引擎保留键过滤，带保留键的整包会被变量校验拒绝。
- **错误类别**：返回的错误分两类。带引擎业务哨兵（`ErrActionBlocked` / `ErrValidation` / `ErrPermissionDenied` / `ErrConflict` / `ErrNotFound`，经 `errors.Is` 识别）的按**否决**处理，保留原类别透出，宿主按业务错误映射 4xx；不带业务哨兵的错误与 panic 都按**执行故障**处理，包装为 `service.ErrInterceptorFailed` 透出，宿主映射 5xx，动作没有执行、调用方可重试。要把拒绝表达为否决，必须带业务哨兵返回——把故障写成裸 `error` 返回会被当成故障而不是否决，数据库或风控服务挂了不该被记成业务拒绝。
- **不执行拦截器的调用**：内部调用模式且操作人为系统身份的调用——节点自动推进、超时巡检、事件后的自动改投。拦截器只看得到用户发起的动作。
- 可运行的完整示例见 [examples/custom_extension](../../examples/custom_extension) 的 main.go。

## 4. 超时动作与自定义动作

**解决什么**：userTask 与 waitTask 节点配置 `timeout: {dueInMinutes, action}` 后（见 [dsl-reference.md](dsl-reference.md)），任务到期要有动作：催办提醒、自动通过/拒绝，或宿主自定义动作（升级、改派、回调外部系统）。引擎不自带定时器。

**怎么接**：宿主负责定时调用巡检，多副本部署时由宿主做主副本门控（同一时刻只有一个副本在跑）：

```go
stats, err := engine.GetTaskService().RunOverdueActions(ctx, 100)
// stats 含 Reminded / AutoHandled / Custom / Failed 四个计数
```

引擎按节点配置分发动作：`remind`（缺省）派发 `overdue` 任务事件（目录见 [events.md](events.md)）；`autoApprove` / `autoReject` 以系统身份办理任务；其余动作名交给同名注册的自定义处理器，没有注册处理器的动作按提醒处理：

```go
service.RegisterTimeoutActionHandler("escalate", service.TimeoutActionHandlerFunc(
	func(ctx context.Context, task *model.WfTask) error {
		// 超时升级：改派给部门负责人，由宿主自己的组织架构服务决定人选
		manager := orgService.DepartmentManager(ctx, task.TenantID, *task.Assignee)
		_, err := engine.GetTaskService().Reassign(ctx, service.SystemActor(), task.ID, manager, "超时升级")
		return err
	}))
```

**注意什么**：

- 自定义动作名要在流程部署之前注册。部署期校验只放行内置动作名与已注册的动作名；内置动作名、空名、重复注册一律拒绝（`ErrTimeoutActionAlreadyRegistered`）。
- 单个任务处理失败只计入 `Failed`，不中断整轮，留待下一轮重试，处理器要幂等。
- `overdue` 事件每轮巡检对仍未处理的任务重复派发，去重由监听器负责（如按 `TaskID` 加到期时间判重）。没有注册任务事件监听器时 `remind` 什么也不做，`Reminded` 也不计数。
- `limit` 是一轮的扫描窗口，按到期时间从早到晚取。`remind` 不改变任务状态，提醒过的任务下一轮仍在窗口里；逾期任务超过 `limit` 条时，排在后面的轮不到。按规模取值，别照抄示例里的 100。
- `remind` 提醒办理人；待认领的任务提醒展开后的全部候选人，事件带 `AwaitingClaim`；等待节点的行没有办理人，到期提醒发给实例发起人。
- 等待节点的 `timeout` 只经本接口生效。宿主不调用 `RunOverdueActions`，等待节点上配的超时动作就不会执行。
- 已有自己逾期巡检的宿主接入时，要删掉原来的动作解析与自动办理，避免两边都处理；原来的提醒去重逻辑要保留，或者不再订阅 `overdue` 事件。

可运行示例见 [examples/custom_extension](../../examples/custom_extension)。

## 5. 可靠事件（outbox）

**解决什么**：异步事件监听器是提交后的进程内回调，进程在提交与回调之间崩溃会丢事件；对接外部系统（webhook、消息队列、数据同步）需要"状态变更与事件同生共死"。

**怎么接**：宿主自建 outbox 表（引擎不建表），注册事务内事件监听器，在状态变更的同一事务里写入；提交后由宿主的投递器轮询外发：

```go
builder.AddTransactionalTaskEventListener(func(ctx context.Context, evt service.TaskEvent, tx *gorm.DB) error {
	if !evt.InTx {
		return nil // 提交后的事件不走 outbox，按需自行处理
	}
	row := OutboxRow{EventID: evt.EventID, Type: string(evt.Type), InstanceID: evt.InstanceID,
		TenantID: evt.TenantID, Payload: marshal(evt), CreatedAt: time.Now()}
	return tx.Create(&row).Error
})
```

**注意什么**：监听器只做一次同库写入，不跨库；投递到外部系统是宿主的事，按 `EventID` 幂等，达到至少一次。哪些事件是事务内的查 [events.md](events.md) 的"派发时机"列。只注册事务内监听器也能收到全部事件，提交后送达的事件句柄同样可写（`evt.InTx` 为 false，`tx` 是独立短事务）。监听器不要调外部接口、不要回调引擎任务接口，失败或 panic 会让整个事务回滚。

## 6. 存储实现（Stores）

**解决什么**：给引擎 7 张工作流表（任务/历史任务/实例/历史实例/流程定义/任务候选人/任务意见）的读写加一层宿主逻辑（审计、缓存、读过滤、测试替身），实现在内置 DAO 之上装饰，而不是让引擎直连物理表。

**怎么接**：实现 `service/store.go` 里的窄接口（`TaskStore` / `HiTaskStore` / `InstanceStore` / `HiInstanceStore` / `ProcessStore` / `TaskAssigneeStore` / `TaskCommentStore`），经 Builder 注入；未给出的项回落内置 DAO：

```go
builder.SetStores(&service.Stores{
    Tasks:     myTaskStore,
    Instances: myInstanceStore,
})
```

**注意什么**：

- **只装饰，不换库**：行锁事务（`WithInstanceTx`）内部一律走内置 DAO，审批、驳回、信号唤醒等写路径上的读写看不到注入实现；分库分表、读写分离要在 gorm 的 DB/驱动层做，不在这个扩展点。
- **必须同源**：各实现经 `Underlying()` 返回的 `*query.Query` 必须是同一个物理库，否则锁开在一处、数据写在另一处，互斥与原子性静默失效。
- `Build()` 不校验同源，注入时自己保证。

## 7. 服务函数可见性（VisibilityProvider）

**解决什么**：多租户部署下，不同租户在设计器目录里能看到、能选的服务函数集合不同，需要按宿主自己的权限系统控制。

**怎么接**：实现 `components.VisibilityProvider` 接口（`Visible(tenantID, funcName string) bool`）并注入：

```go
components.Services.SetVisibilityProvider(myVisibility)
```

传 nil 恢复默认 `AllowAllVisibility`（任何租户可见任何函数）。线程安全，可在运行期切换。

**注意什么**：注入后 `ServiceFuncDef.Visible` 白名单字段被忽略（provider 优先）。这是弱隔离：只控制设计器目录按租户的展示（`Services.ListForTenant`），不是函数调用的硬性鉴权——安全要求高的函数要在实现内部自行校验调用方。

## 8. 指派期改投（AssigneeRedirectResolver）

**解决什么**：任务指派给某人时，宿主要按自己的规则把任务改投给别人——离岗代理（审批人休假，任务直达代理人）、账号停用兜底、按单据属性换人。引擎建任务那一刻对每个解析出的办理人问一次宿主，命中即换手；离岗代理经本扩展点在引擎内完成，宿主无需在 assigned 事件后自行调用 Reassign 补偿。

**怎么接**：实现 `components.AssigneeRedirectResolver` 接口并在启动期注册：

```go
if err := components.RegisterAssigneeRedirectResolver(components.AssigneeRedirectResolverFunc(
	func(in components.AssigneeRedirectInput) (string, error) {
		// in.Assignee 为自审处理后的生效办理人；返回替换目标，
		// 返回空串或与 in.Assignee 相同表示不改投
		agent := orgService.StandInFor(in.Ctx, in.TenantID, in.Assignee)
		return agent, nil
	})); err != nil {
	log.Fatalf("注册改投策略失败: %v", err)
}
```

**注意什么**：

- **接入范围**：单人、或签、顺序审批（每一环在各自的建任务时刻询问）、会签与票签子任务名单都过改投。候选池认领型任务不过改投，包括 role/dept 组池、以及组池命中自审后落成的具体人候选池，这些任务没有人可替换。审批人为空的兜底任务（`emptyApproverPolicy`）、收回后重建的任务、加签产生的子任务也不过改投。
- **链式改投**：解析器返回的替换人会被继续询问（a→b→c 一直跟随到不改投为止），跳数上限 8，成环停在最后一环；链在内存内折叠，落库只做一次换手。返回值去首尾空白，空白目标等同于不改投。
- **改投目标不能是被排除的发起人**：节点的自审策略为 `skip`、`delegateToManager`、`delegateToDeptManager` 时，发起人已被移出审批人名单，解析器若把任务改投给发起人，这次改投被丢弃并记一条 Warn，任务留在原办理人名下。
- **留痕**：换手复用管理员改派（Reassign）的落库：任务变量 `reassign_*`、历史表改派轨迹行（`prev_assignee` 记原办理人）、系统评论、`forwarded` 事件。与宿主自己调 Reassign 的产物同形，原办理人在时间轴上看到"某某 代 某某 审"，前端渲染无需改动。
- **事件归属**：`assigned` 事件仍发给原办理人，新办理人收到的是 `forwarded` 事件。只订阅 `assigned` 发待办通知的宿主，会给并没有持有过任务的原办理人发一条通知。
- **失败不阻断**：解析器返回 error、panic，或换手落库失败时只记日志，任务保留在原办理人名下，建任务照常完成。
- **解析器要快**：解析器在建任务的节点锁内同步调用，没有超时。做慢 IO 的解析器会拖慢同一节点上的建任务。
- **零缺省**：不注册解析器时建任务行为与未引入本扩展点时完全一致。
- 系统发起的换手不受动作拦截器与设计器改派开关约束（与超时自动办理同口径），宿主拦截器看不到这类调用。

## 9. 节点监听器（additionalInfo.listeners）

**解决什么**：流程编排里"进入这个审批节点时调一次我的函数（发待办通知、同步业务单据状态）、离开时再调一次（回写节点结果）"。与 serviceTask 节点不同，监听器挂在 userTask 节点上，失败绝不阻断流转。

**怎么接**：函数先按服务函数的路径注册（`components.Services.Register`，见第 2 节），再在 DSL 的 userTask 节点上配置（DSL 细节见 [dsl-reference.md](dsl-reference.md) 的"节点监听器"小节）：

```json
{
  "id": "node_manager_approval",
  "type": "userTask",
  "additionalInfo": {
    "listeners": [
      {"event": "enter", "function": "NotificationService.onTaskCreated"},
      {"event": "leave", "function": "NotificationService.onNodeCompleted"}
    ]
  }
}
```

`enter` 在该节点任务创建后触发，`leave` 在该节点全部任务完成后、通过/驳回路由决定前触发。

**注意什么**：

- **失败只记日志**：函数 panic、内部路由调用、函数名未注册（运行期兜底）都只记日志，流程照常推进。
- **碰不到主流程**：监听函数拿到的 `RuleContext` 经过护栏，所有会驱动或改写主流程的调用（`Tell*`、`DoOnEnd`、`Set*` 等）都被拦下并记一条 Warn，缓存只能读不能写。按 serviceTask 的习惯在函数末尾调 `ctx.TellSuccess(msg)` 是安全的，但也没有必要。
- **必须同步返回**：监听函数在驱动流程的协程里同步调用，没有超时。函数不返回，流程就停在这里。
- **leave 至少触发一次**：`leave` 与后续路由之间没有事务保护，进程在两者之间崩溃后恢复重驱会再触发一次。监听器做外部回写时要自己保证幂等。
- **部署期拦截**：`function` 引用未注册的函数名、事件取值不是 `enter`/`leave`、函数名为空，部署/更新时直接拒绝（与 serviceTask 的函数名校验同一回调）。
- **触发范围**：范围先限 userTask。顺序审批的后续环节建任务不重复触发 `enter`。未走完全部任务的出口不触发 `leave`，如顺序审批提前驳回、会签一票否决；票签达到阈值提前定局算节点完成，会触发 `leave`。
- **消息是副本**：引擎传给监听函数的 `msg` 是副本，改写它不影响主流程；实例 ID、节点 ID 等上下文从消息元数据里读。

## 10. 其余扩展点

以下扩展点已在 README「扩展点」小节与对应示例中说明，这里只列接口名：

- **身份服务**：`service.IdentityService`，经 `SetIdentityService` 注入；生产必填（`RequireIdentityService` 强制）。按角色/部门/组/部门负责人/直属上级及连续多级解析审批人，接入方式见 README「IdentityService」小节。测试/示例可用 `service/identitytest`（`identitytest.New()` / `WithSeedData()`）显式注入；`IdentityServiceImpl` / `NewIdentityService*` 已 deprecated。
- **数据库方言**：`service.DialectProvider`，经 `SetDialectProvider` 注册；内置 postgres/mysql，达梦、人大金仓示例见 [examples/custom_dialect](../../examples/custom_dialect)。
- **分布式锁**：`lock.Locker`，经 `WorkflowEngineBuilder.SetLocker` 注入；引擎内置本地内存锁（`lock.NewLocalLock`），多实例部署需自行实现。
- **ID 生成器**：`service.IDGenerator`，经 `SetIDGenerator` 注入；为流程/实例/任务生成主键。
- **表单 schema 解析**：`service.FormSchemaResolver`，经 `SetFormSchemaResolver` 注入；流程定义只存 `formKey` 时按租户取模板 schema。
- **附件解析**：`service.AttachmentResolver`，经 `components.RegisterFromEngine` 的 `WithAttachmentResolver` 选项注入；aiAgent 节点组装多模态输入时把附件解析成模型可用形态。
- **规则链执行器**：`service.RuleChainExecutor`，经 `SetRuleChainExecutor` 注入；automation / aiAgent 节点触发宿主侧规则链。

## 11. 自定义挂起节点（RegisterSuspendNodeType）

**解决什么**：内置暂停型节点有四类（userTask / aiAgent / delay / subProcess），引擎的并行合流恢复与重启恢复以一张进程级注册表判定"哪些节点类型会让流程暂停、等外部触发"。二开方经 rulego `Registry.Register` 加了自己的暂停型节点（类似 waitTask 的等待回调节点）后，要把类型名登记进这张表，否则恢复逻辑不会按挂起语义对待它：合流恢复可能选错入口，重启恢复可能把实例当成无可恢复任务。

**怎么接**：注册自定义节点组件时（或组件所在包的 `init()` 里）同步登记：

```go
// Redrivable 描述节点重入是否产生副作用：true = 重入不产生副作用，
// 节点名下任务已全部完成时只 TellSuccess 续流（引擎合流恢复据此选择
// 重入节点本体还是越过节点）；false = 只能越过节点续流，重入语义由
// 节点自身在 OnMsg 里自查。
service.RegisterSuspendNodeType("myWaitNode", service.SuspendNodeOptions{Redrivable: false})
```

登记后引擎按挂起语义对待该类型的节点：重启恢复按任务行重入节点（见 `RestoreProcessInstance`）、合流恢复按 `Redrivable` 选恢复入口。节点停住时只要名下有 active/pending 的任务行，卡死巡检（`GetStuckProcessInstances`）就不会命中，这一条不依赖注册表。内置类型的登记见 `service/suspend_node_registry.go`；引擎自带的等待节点 `waitTask`（配合 `RuntimeService.Signal` 使用）即按此扩展点登记的范例，机制说明见 [components.md](components.md#waittask)。

**注意什么**：登记是进程级的，重复登记按新选项覆盖——装配期修正选项合法，运行期反复改写会与恢复判定并发竞争。`Redrivable` 只该按节点的重入语义取值，不是调参开关：副作用节点（重入会重复计时、重复调用外部系统）登记为 true 会被合流恢复重入造成重复副作用，纯同步节点登记为 false 则合流恢复走不必要的越过路径。节点本体要在 `OnMsg` 里自己处理"重入见任务已完成"的续流判定（参照 `components/wait_task_node.go`）。

## 12. 运行指标监听（MetricsListener）

**解决什么**：业务动作已有 `ActionInterceptor` / 事件监听可挂，但实例行锁事务、驱动门闩等待、流程定义池装载/重载、链驱动失败这些引擎内部路径只能翻日志。`MetricsListener` 把这些路径的样本统一暴露给宿主（接 Prometheus 等由宿主完成），引擎本身不依赖任何监控库。

**怎么接**：经 `Builder.SetMetricsListener` 注册（可选，不注册表示不采集）：

```go
builder.SetMetricsListener(func(ctx context.Context, evt service.MetricEvent) {
    result := "ok"
    if evt.Err != nil {
        result = "error"
    }
    switch evt.Kind {
    case service.MetricKindInstanceTx:
        txDuration.WithLabelValues(result).Observe(evt.Duration.Seconds())
        txLockWait.Observe(evt.Wait.Seconds())
    case service.MetricKindExecGateWait:
        gateWait.WithLabelValues(evt.Name).Observe(evt.Wait.Seconds())
        if evt.Err != nil {
            gateFailures.WithLabelValues(evt.Name).Inc()
        }
    case service.MetricKindEnginePool:
        poolOps.WithLabelValues(evt.Name, result).Inc()
        if evt.Duration > 0 {
            poolDuration.WithLabelValues(evt.Name).Observe(evt.Duration.Seconds())
        }
    case service.MetricKindDriveError:
        driveErrors.WithLabelValues(evt.Name, evt.Relation).Inc()
    }
})
```

样本类型（`service.MetricKind`）：

| Kind | 触发点 | 关键字段 |
|---|---|---|
| `instance_tx` | 每次实例行锁事务（`WithInstanceTx`）结束 | `InstanceID`、`TenantID`、`Duration`（总耗时，含死锁重试与提交后钩子）、`Wait`（取得实例行锁耗时，含重试退避）、`Err` |
| `exec_gate_wait` | 每次获取实例驱动门闩结束 | `InstanceID`、`Name`（`normal` / `strict` / `reentrant`）、`Wait`、`Err` |
| `engine_pool` | 流程定义链装载/对账 | `ProcessID`、`TenantID`（仅 load）、`Name`（`load` / `reload` / `evict`）、`Duration`、`Err` |
| `drive_error` | 链驱动失败终态（join 分支等待超时除外） | `InstanceID`、`Name`（驱动入口，如 `execute-next` / `start`）、`Relation`、`Err` |
| `form_policy` | FormPolicy 调用/影子比对（`spi` 每次策略调用；`shadow` 每次比对；`compat` 不产生） | `Method`（filter_variables / normalize_start / allowed_actions / readonly_fields / check_start / diff_variables / validate_attachment_refs）、`Mode`（spi/shadow）、`Mismatch`、`TenantID`、`InstanceID`、`TaskID`、`NodeID`、`Duration`、`Err` |
| `spi_call` | 宿主 SPI 调用（ActionInterceptor、RuleChainExecutor、ApproverResolver、AssigneeRedirectResolver、AttachmentPolicy 等） | `Name`（SPI 名）、`Method`、`TenantID`、`InstanceID`、`TaskID`、`NodeID`、`Duration`、`Err` |

**注意什么**：监听器在产生样本的调用方 goroutine 上**同步**调用，可能并发触发：实现必须快速返回并自行保证并发安全，不得阻塞、不得回调引擎接口；listener panic 会被引擎 recover 并记日志，不影响主流程。未注册时这些点位零采集、行为不变。

## 13. 表单与附件策略（FormPolicy / AttachmentPolicy，预览）

**状态**：1.6.0 已接线。`FormPolicyMode` 支持 `compat`（引擎 Builder 未设置时的默认，沿用旧内置逻辑，行为不变，可随时回退）/ `shadow`（影子比对：始终返回 compat 结果，同步调用策略比较并上报 `MetricKindFormPolicy{Mismatch}` 与结构化日志，差异/错误/panic 不阻断业务）/ `spi`（由宿主注入的策略接管）；宿主 gflow 1.6.0 配置默认使用 `spi`（`workflow.form_policy_mode: compat` 可回退）。`compat` 计划保留至 2.0。三模式切换只需改配置重启，无数据影响。契约测试统一走 `service/spitest.RunFormPolicy` / `RunAttachmentPolicy`。

**解决什么**：把表单字段权限、可写过滤、发起归一、动作开关、发起范围与快照差异等策略从引擎核心移交给宿主；引擎只保留通用机制。附件字段键（默认 `attachments`）与引用校验由 `AttachmentPolicy` 承担。

**接口**：`service.FormPolicy` 包含 `FilterVariables` / `NormalizeStartVariables` / `AllowedActions` / `ReadonlyFields` / `CheckStartAllowed` / `DiffVariables`；`service.AttachmentPolicy` 包含 `ResolveFieldKey` / `ValidateRefs`。输入 `FormPolicyInput` 携带 `TenantID`、`Actor`、`ProcessID`、`InstanceID`、`TaskID`、`NodeID`、`TaskType`、`Action`、`FormKey`、`FormSchema`、`Variables` 以及深拷贝后的 DSL 配置快照 `NodeConfig` / `ProcessConfig`。

**怎么接**：`builder.SetFormPolicy(p).SetAttachmentPolicy(a).SetFormPolicyMode(service.FormPolicyModeSPI)`。`Build()` 校验模式合法值（空/`compat`/`shadow`/`spi`），`spi`/`shadow` 模式未注入 `FormPolicy` 时直接报错；`compat` 模式只存储不调用。`AttachmentPolicy` 未注入时回落 `NoopAttachmentPolicy`（字段键 `attachments`，`ValidateRefs` 复用默认数量/大小/path 租户前缀校验）。

**返回口径**：
- `FilterVariables` 返回过滤后的变量（被阻止键移除）与 `readonly`（被阻止键的数据键口径权限位）；`Action` 取 `start`/`resubmit`/`approve`/`reject`/`complete`/`variable-write`/`instance-variable` 等。发起 / 重提按发起人节点（startTask）`additionalInfo.formPermissions` 的 `r`/`h` 剔值，未列出的键不剔（与 compat 口径一致）；变量接口写校验（`variable-write` / resubmit 探针）以 `filtered` 缺键**或** `readonly` 标只读为准：resubmit 阶段子表受限列只剥离列而保留子表键，`readonly` 会标记该子表键以阻止整表改写；
- `NormalizeStartVariables` 的 `changed=false` 时调用方保持原 JSON 不重写；数值归一的 schema 口径与 compat 一致，只消费内联 `form` schema，不解析模板 `formKey`（引擎传入的 `FormSchema` 为空，宿主回落 `ProcessConfig["form"]`）；
- `AllowedActions` 返回原始显式配置（action→bool，缺失表示未配置），由引擎按 `designerDisabled` / `designerEnabled` 语义消费，不补默认值；键存在但非对象（含 `null`）返回 error；详情接口从原始 `ProcessConfig`/`NodeConfig` 补回非 bool 配置（`recallWindowDays`、legacy `rejectStrategy`/`rejectTargetNode`），写路径严格校验仍 fail-closed；
- `ReadonlyFields` 返回详情展示口径（键为字段 id，值 `r`/`w`/`h`）；`Action=detail-starter` 返回发起人视角隐藏表（值为 `h` 的键，引擎从详情与「我发起」列表的 variables 中剔值并随 `starterFormPermissions` 下发）；
- `CheckStartAllowed` 返回 error：`ErrPermissionDenied`/`ErrValidation` 等哨兵保留，裸 error 由引擎包成 `ErrPermissionDenied`；
- `DiffVariables` 与 compat `countFormSnapshotChange` 同口径（schema 存在时仅比当前份表单键，无 schema 全键含删除）。

**注意什么**：`FilterVariables` / `AllowedActions` / `NormalizeStartVariables` / `ReadonlyFields` 在业务入口或实例行锁事务内被调用，实现必须为纯函数——不得访问数据库、外部接口或回调引擎；数据由输入快照提供（`FormSchema` 在需要 schema 的方法中由引擎预解析好内联/模板 schema；`AllowedActions`/附件校验等不需要 schema 的路径不解析，详情复用同一份预计算 schema）。`spi` 模式下策略报错一律 fail-closed（错误透传保留哨兵，不降级放行；详情展示侧 `AllowedActions` 报错回退原始 `actionPermissions`（畸形原始配置回退空权限表），与 compat 展示行为一致）。

## 14. 消息目录、语言环境与时钟

**解决什么**：新增用户可见文案与地区化逻辑经统一入口切换，不改业务代码；统计日切/周起点/表单日期解析按可注入时钟与部署时区计算（不改变数据库时间列存储时区语义）。

**怎么接**：

```go
builder.
	SetMessageCatalog(myCatalog). // 默认 DefaultMessageCatalog：原样返回中文 defaultText
	SetLocaleProvider(myLocale).  // 默认 "zh-CN"；Locale(ctx) 由宿主从请求上下文解析
	SetClock(service.NewSystemClock(shanghai))
// 未显式 SetClock 时按 Config.TimeZone 构造（空=进程本地时区；非法值 Start 拒绝启动）
```

**注意什么**：`Clock` 只用于统计日切、周/月起点、表单日期解析与展示，不得改变数据库时间列写入方式（1.x 保持单部署区本地墙钟存储）。`MessageCatalog.Format(locale, key, defaultText, args...)` 找不到 key 时返回 defaultText。

## 15. 日志注入与结构化诊断

**解决什么**：允许宿主注入独立 `*logrus.Logger` 并让引擎新增/改动路径输出带上下文的结构化日志，避免全局日志配置污染与敏感数据外泄。

**怎么接**：`builder.SetLogger(logger)`（可选，默认 `logrus.StandardLogger()`）；`engine.GetLogger()` / 包内 `loggerOf(engine)` 取当前 logger。已接入路径包括 FormPolicy 影子比对（`form_policy_runtime.go` 的 `logFormPolicyShadowMismatch`）、驱动失败日志、流程定义对账失败日志、动作权限解析失败日志等；新增日志统一带 `tenantId`/`instanceId`/`taskId`/`nodeId`/`method` 等字段。

**注意什么**：日志只记录键名、计数、耗时、租户/实例/任务/节点标识与错误哨兵，**禁止打印变量值、附件内容、密钥明文**；存量日志迁移到注入 logger 是渐进过程，未迁移的既有 `logrus` 全局调用行为不变。指标扩展（`MetricKindFormPolicy` / `MetricKindSPICall`）见第 12 节。

## 16. 实例诊断快照（DiagnosticsProvider）

**解决什么**：管理端/巡检需要单实例诊断信息（状态、在途任务计数、是否卡死、变量体积、终态机器码）而不暴露变量内容。

**怎么接**：对 `engine.GetRuntimeService()` 做可选接口断言：

```go
if p, ok := engine.GetRuntimeService().(service.DiagnosticsProvider); ok {
    diag, err := p.GetInstanceDiagnostics(ctx, actor, instanceID)
}
```

**注意什么**：只读接口，租户校验与详情同源（跨租户按 `ErrInstanceNotFound` 伪装）；`Stuck` 口径与 `GetStuckProcessInstances` 一致（active 且无 active/pending/suspended 任务）；只返回 `VariablesBytes` 体积，不返回变量内容。

## 17. SPI 契约测试套件（service/spitest）

**解决什么**：宿主实现可选 SPI 时容易漏掉空输入、租户隔离、纯函数不改入参、错误哨兵等通用契约，`service/spitest` 提供开箱即用的契约套件。

**怎么接**：

```go
import "github.com/rulego/gflow-engine/service/spitest"

spitest.RunIdentity(t, func() service.IdentityService { return myIdentity }, fixture)
spitest.RunTenantMembership(t, myIdentity, membershipFixture)
spitest.RunFormPolicy(t, func() service.FormPolicy { return myPolicy }, cases)
spitest.RunAttachmentPolicy(t, myPolicy, cases)
spitest.RunApproverResolver(t, myResolver, cases)
```

**注意什么**：`T` 只要求 `Helper/Errorf/Fatalf`，不绑定测试框架；测试替身（如 `identitytest`）对未知用户的默认放行属文档化例外，通过 fixture 的 `AllowUnknownTenantMembership` / `AllowUnknownUser` 开关显式声明，生产实现应保持未知用户拒绝。

## 运行示例

动手前建议先跑 [examples/leave_approval](../../examples/leave_approval)（基础审批流）与 [examples/custom_extension](../../examples/custom_extension)（动作拦截器 + 自定义超时动作，本文第 3、4 节的完整版）。
