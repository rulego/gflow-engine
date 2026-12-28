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
| 其余 | `IDGenerator` / `FormSchemaResolver` / `AttachmentResolver` / `RuleChainExecutor` | 见文末一句话索引 |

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

**注意什么**：监听器在产生样本的调用方 goroutine 上**同步**调用，可能并发触发：实现必须快速返回并自行保证并发安全，不得阻塞、不得回调引擎接口；listener panic 会被引擎 recover 并记日志，不影响主流程。未注册时这些点位零采集、行为不变。

## 运行示例

动手前建议先跑 [examples/leave_approval](../../examples/leave_approval)（基础审批流）与 [examples/custom_extension](../../examples/custom_extension)（动作拦截器 + 自定义超时动作，本文第 3、4 节的完整版）。
