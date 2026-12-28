# GFlow Engine 流程节点（组件）文档

`components` 包在 RuleGo 节点体系上扩展出一组 BPM 风格流程节点。流程定义即 RuleGo 规则链：`nodes` 描述步骤，`connections` 描述流转，审批语义由各节点 `configuration` 驱动。

## 节点总览

| 节点类型 | 职责 | 阻塞性 |
|---|---|---|
| `startTask` | 流程起点标记，不做鉴权（归发起层） | 非阻塞 |
| `userTask` | 人工审批：单人/或签/顺序/会签/投票 | 阻塞，等审批完成 |
| `ccTask` | 抄送知会，创建即完成 | 非阻塞 |
| `waitTask` | 等待外部系统按信号名回调（`RuntimeService.Signal`），可配超时动作 | 阻塞，等 Signal/超时 |
| `serviceTask` | 调用 Go 函数（`action.Functions` 注册） | 同步 |
| `automation` | fire-and-forget 触发自动化规则链 | 非阻塞 |
| `subProcess` | Call Activity：启动子流程实例，父流程挂起等回调 | 阻塞 |
| `aiAgent` | 调用智能体规则链并按输出路由 | 同步/异步 |
| `httpCall` | 同步 HTTP 调用，响应合并进流程变量 | 同步 |
| `startProcess` | **规则链专用**：链内发起 BPM 流程实例（定时自动发起审批） | 同步 |

RuleGo 原生节点（`switch` 条件分支、`fork`/`inclusive`/`join` 并行汇聚等）可直接混用，见 [RuleGo 标准组件](https://rulego.cc/pages/standard-components/)。

## 注册方式与共享约定

### 注册

推荐入口（引擎启动后一行完成装配，依赖自取）：

```go
err := components.RegisterFromEngine(engine,
    components.WithServiceFuncs(serviceFuncs),          // 可选：宿主服务任务函数，见下文
    components.WithAutomationExecutor(executor),        // 可选：默认取引擎的 GetRuleChainExecutor
)
```

前置：`engine.Start(ctx)` 已成功返回——内部服务在 Start 时才装配完成；未启动引擎会在注册前报错拦截，避免 nil 依赖占坑全局注册表。注册是幂等的：重复注册会跳过并打 Debug 日志（rulego registry 首注册占坑），后续注册依赖与首次不一致时会打 Warn（新依赖不会生效）。TaskService/IdentityService/RuntimeService 从引擎自取，必填校验在 `Register` 内做；`components.Register(components.ComponentDeps{...})` 仍作为底层原语保留，供需要手工装配的高级场景使用。**注意**：监听器经 Builder 注入引擎后由 `RegisterFromEngine` 自动带到节点侧，两侧天然同一实例（若用底层 `Register` 手工装配则需自行传同一实例，详见 [events.md](events.md)）。

### 装配顺序与分层（为什么注册不在 Build 里）

引擎分两层：`service`（引擎核心：Builder/Build/Start、任务与运行时服务，**不认识任何 BPM 节点**）与 `components`（BPM 节点插件层，依赖 core）。`RegisterFromEngine` 属于插件层，标准启动顺序固定为：

```go
engine, _ := service.NewWorkflowEngineBuilder()./*...*/.Build()
_ = engine.Start(ctx) // 内部服务此时才初始化完成
_ = components.RegisterFromEngine(engine) // 依赖由引擎自取
```

`RegisterFromEngine` 不能折叠进 `Build`：Builder 在 `service` 包，注册组件需要反向依赖 `components` 包，构成循环依赖（Go 编译器强制）；且节点原型绑定的是启动后才存在的具体服务实例。只想要核心引擎、不要 BPM 节点的集成方，跑到 `Start` 为止即可。

### 生命周期

每个节点实现 RuleGo `types.Node` 三段式：

- `New()`：从注册的原型拷贝，保留注入的 TaskService/IdentityService 等依赖；
- `Init()`：`maps.Map2Struct` 解析配置、预编译 EL 模板、校验必填项，失败则节点初始化报错；
- `OnMsg()`：执行业务，以 `TellSuccess` / `TellFailure` / `DoOnEnd`（空 relation 直达结束）收尾。

### 元数据 key

| Key | 含义 |
|---|---|
| `constants.KeyInstanceID` | 流程实例 ID |
| `constants.KeyProcessID` | 流程定义 ID |
| `constants.KeyTenantID` | 租户 ID |
| `constants.KeyOwner` | 发起人 |

### 出边语义

- 业务**驳回**走自定义关系 `RelationReject`（`"Reject"`），与系统错误 `types.Failure` 分离，便于 DSL 分别连线；
- 系统级错误（配置非法、HTTP 失败等）走 `Failure`。

---

## startTask

流程起点。`OnMsg` 直接 `TellSuccess`，不设置 `roleIds` 鉴权（发起权限校验归宿主应用）。

## userTask

核心审批节点。每次到达时按审批模式创建任务，并在每次 `OnMsg`（任务完成、认领等）时检查完成度、推进顺序审批、触发驳回策略。

### 审批模式（approveMode）

| 模式 | 语义 |
|---|---|
| `single` | 单人审批，完成即过 |
| `any` | 或签：任一人通过即过 |
| `sequential` | 顺序审批：按解析出的审批人名单依次逐个审批（任一步拒绝即触发驳回策略） |
| `all` | 会签：全员通过（一票否决） |
| `vote` | 票签：按 `voteRule` 阈值（majority/percent/count）通过或驳回 |

### 审批人解析（approver.type）

共 9 种取值（`types/enums.CandidateType`）：

- `user`：`approver.userIds` 直达（设为候选执行人）；
- `role`：`approver.roleIds` 指定角色，候选落库为"待认领"任务（候选组写入 `wf_task_assignee`），认领后展开为执行人；
- `dept`：`approver.deptIds` 指定部门，同 `role` 产生待认领任务；
- `manager`：部门负责人（经 IdentityService 按 `scope` 解析）。`scope` 缺省/`primary`：从发起人主部门沿部门树向上取第一个非本人且启用的负责人，`levels` 取第 N 级（缺省 1，仅 `primary` 生效）；`firstLevel`：主部门所在一级（顶层）部门负责人；`specified`：`approver.deptIds` 各部门负责人去重；
- `directManager`：直属上级，按人员资料中的直属上级链（`users.manager_id`）取第 `levels` 级（缺省 1）；不存在/停用/为本人时上溯；
- `multiLevelManager`：连续多级部门负责人，沿部门负责人链展开（`levels`>0 取第 1~N 级全部参与审批，`levels`<0 直到最上层）；
- `multiLevelDirectManager`：连续多级直属上级，沿人员直属上级链展开，`levels` 语义同 `multiLevelManager`；
- `initiatorSelect`：`approver.expression` 表达式模板按流程变量求值得到审批人 ID 列表；
- `initiatorSelf`：发起人本人。

解析依赖 IdentityService 的类型（`role` / `dept` / `manager` / `directManager` / `multiLevelManager` / `multiLevelDirectManager`）
在 IdentityService 未注入或解析失败时**返回错误，节点走 `Failure`**，不会静默丢失审批人；解析结果为空集合（含组织顶端无上级、负责人缺失/停用/为本人）时按节点 `emptyApproverPolicy` 兜底。`directManager` / `multiLevelDirectManager` 依赖可选扩展接口 `UserDirectManagerProvider`（`GetUserDirectManagerID`，未实现时回退 `GetUserManagerID`）；`manager` 的 `firstLevel` 依赖 `FirstLevelDepartmentManagerProvider`（未实现时运行期报错）。

### 配置字段

| 字段 | 说明 |
|---|---|
| `taskName` / `taskDescription` | 任务标题/描述，覆盖节点名 |
| `formKey` | 关联表单，落库 `wf_task.form_key` |
| `approver` | `{type, userIds, roleIds, deptIds, levels, scope, expression}`，按 `type` 取用（`scope` 仅 `manager` 消费） |
| `approveMode` | 见上表 |
| `voteRule` | 票签阈值（`{type: majority|percent|count, value}`，仅 vote 消费，缺省过半） |
| `selfApproval` | 自审策略：`none`(默认) / `skip` / `autoApprove` / `delegateToManager` / `delegateToDeptManager` |
| `timeout` | `{dueInMinutes, action}` 加可选提醒调度 `{remindLeadMinutes, remindDailyAt, remindRepeat}`：到期时间相对**每个任务创建时刻**；`action`（remind/autoApprove/autoReject，或经 `RegisterTimeoutActionHandler` 注册的自定义动作）由 `TaskService.RunOverdueActions` 执行，宿主负责定时调用；提前预警/每日定点由 `TaskService.RunDueReminders` 派发 `due_soon` 事件（提前量与每日定点互斥） |
| `reject` | `{strategy, target}`：`terminate`(默认) / `toStarter` / `toPrev` / `toNode` |
| additionalInfo | `description`、`formPermissions`、`actionPermissions` |

配置合法性在部署/更新时校验，非法取值或缺失必填项直接拒绝部署（见 [dsl-reference.md](dsl-reference.md) 2.1.2）。

### 驳回策略（reject.strategy）

`terminate` 终止实例（默认）；`toStarter` 回开始节点；`toPrev` 回上一个 userTask；`toNode` 回 `reject.target` 指定节点。`aiAgent` 的 `decision.rejectStrategy` 共用 `terminate`/`toStarter`。`

### 后续审批人预测（upcoming）

实例详情响应携带 `upcoming`：从活跃节点沿 Success 出边向前遍历定义解析出的依次待执行审批节点（nodeId/nodeName/approverType/assignees/unresolved）。复用节点审批人解析逻辑（支持部门负责人各 `scope`、直属上级、连续多级等全部类型）；条件分支无法按当前变量确定性求值时截断；`initiatorSelect` 在变量未落定时 `unresolved="initiatorSelect"`，解析不到可用审批人时 `unresolved="noAssignee"`。预测非承诺，转办/加签/条件路由都可能改变实际走向。

## ccTask

抄送知会。按 `ccUserIds` 创建即完成的任务（endReason=`cc`），经 `CCTaskCreatedListener` 通知宿主。`ccUserIds` 支持静态 userId 与 `${msg.xxx}` 模板项（求值结果为数组自动摊平，发起人自选抄送即写 `${msg.ccUserIds}`）。不阻塞流程。

## waitTask

等待外部系统回调的暂停型节点。`OnMsg` 创建一条 `task_type=waitTask`、`status=active`、无办理人的任务行（信号名存行变量、`timeout.dueInMinutes` 落 `due_date`）后结束本轮驱动；`RuntimeService.Signal(instanceID, signal, vars)` 按信号名在实例行锁事务内完成等待行并从该节点续跑，`vars` 剥引擎保留键后并入实例变量。怎么连线、回调怎么接见 [dsl-reference.md](dsl-reference.md) 2.1.15。

### 机制说明

- **任务行自建**：与 userTask/ccTask 同形态，TaskCreator 切面不介入。切面的 Before 会在 Signal 续跑重入时重复建行，After 会在续流时把等待行误标完成，所以这个节点的任务行完全由节点自己负责。
- **恢复**：等待状态就是那条 active 任务行，不在进程内存里。节点类型在 `service.RegisterSuspendNodeType` 登记为挂起型（不可重入），重启恢复按任务行重入节点，等待行仍在途就继续等，不重复建行；并行分支合流恢复越过节点按 Success 续流。挂起实例时等待行冻结，激活后恢复 active。
- **重走**：驳回、退回重走经过等待节点时，重执行区域清理会把上一轮的等待行作废归档，节点重新建行等新信号。
- **列表口径**：等待行无办理人、无候选池，待办/已办列表不出现；签收按系统行拒绝（`isUserTaskRow` 守卫）。实例停在等待节点时，详情接口的变量取等待行快照，匹配信号用的内部键（`_waitSignal`）不外露。
- **超时动作**：`timeout` 与 userTask 同一词表。`remind`（缺省）到期提醒实例发起人，因为等待行没有办理人；`autoApprove` 到期放行，完成等待行并续跑，与 Signal 走同一条收尾路径，只是 `end_reason` 为 `timeout_auto_approved`；`autoReject` 到期终止实例。由 `TaskService.RunOverdueActions` 执行，宿主不调用则不生效。到期放行只放到期的那一行，别的节点上配了同名信号的等待行照常等它的唤醒。
- **同名信号**：一个信号名可以配在多个等待节点上，典型是并行块的多条分支。`Signal` 一次放行全部匹配的等待行，流程只续跑一次：并行块内各分支同时了结，由合流恢复一并重入。
- **只等一次**：唤醒后流程若经条件分支又流转回同一个等待节点，节点看到已完成的等待行会直接放行，不再等待、也不建新行。要再等一次用另一个等待节点，或者经驳回/退回重走（重走会清掉上一轮的行）。
- **并行分支**：等待分支停住不影响兄弟分支推进；全部分支了结后按合流恢复放行 join。
- **Signal 鉴权**：实例发起人、工作流管理员、系统身份；引擎内部调用模式豁免属主校验，API-Key 服务账号能否代发起由宿主决定。重复唤醒返回 `ErrConflict`，信号名无匹配返回 `ErrNotFound`，均为业务错误。信号只唤醒**已在等待**的行，不做缓冲：实例还没走到等待节点时打来的信号返回 `ErrNotFound` 并被丢弃，之后到达的等待行不会补收。回调可能早于流程到达时，调用方要持久化该事件并稍后重试，直到成功或实例终结。

配置字段与连线说明见 [dsl-reference.md](dsl-reference.md) 2.1.15。

### 使用场景

等待节点管的是"结果什么时候回来不由我们决定"的事：

| 场景 | 发起 | 等待什么 | 回调怎么接 |
|---|---|---|---|
| 等支付结果 | `httpCall` 调支付下单接口，对方只回"已受理" | 支付渠道的支付结果通知 | 回调接口按订单号查实例，`Signal(instanceID, "payment_done", vars)` |
| 等外部审批系统 | `httpCall` 把单据推到对方的审批系统 | 对方审批完成的通知 | 同上，`vars` 带对方结论，后续条件分支据此走 |
| 等线下动作 | 没有 HTTP 调用，前一个审批节点通过即进入等待 | 到货验收、盖章回寄等人工确认 | 经办人在业务系统里点"已确认"，业务系统调 `Signal` |

两种情况不需要等待节点：

- 对方接口同步就返回结果：`httpCall` 后面直接接条件分支。
- 只是等一段时间：用延迟节点 `delay`。

回调入口由宿主提供，引擎不监听任何外部请求。上线前宿主要有三样东西：接收回调的接口、业务单号到实例 ID 的映射、回调接口的幂等（重复唤醒返回 `ErrConflict`，不会重复推进）。

## serviceTask

嵌入 rulego `action.FunctionsNode`，仅覆盖 `Type()`/`New()`。函数元数据由 `service_registry.go` 的 `Services` 注册表管理，支持按租户过滤（`VisibilityProvider`）。

### 服务任务函数注册（集成方指南）

服务任务的函数实现属于**宿主应用**（查订单、算评分等业务逻辑），引擎只提供注册表与运行时调度。两种注册路径等价，任选其一：

**路径 A（推荐）：随组件引导一次性注册**——`WithServiceFuncs`：

```go
err := components.RegisterFromEngine(engine, components.WithServiceFuncs([]components.ServiceFunc{
    {
        Def: components.ServiceFuncDef{
            Name:     "crm:checkCredit",       // 全局唯一 = 节点 functionName
            Label:    "查征信",
            Desc:     "按用户ID查询征信评分",
            Category: "风控",                   // 设计器分组名
            Fields: []components.ServiceFuncField{ // 参数 schema → 设计器动态表单
                {Name: "userId", Label: "用户ID", Type: "string", Required: true},
                {Name: "level", Label: "等级", Type: "string",
                    Component: map[string]any{"type": "select", "options": []map[string]any{
                        {"value": "A", "label": "A 级"},
                    }}},
            },
            // Visible: []string{"tenant-1"}, // 可选：租户白名单，空=全部租户可见
        },
        Fn: func(ctx types.RuleContext, msg types.RuleMsg) {
            var args struct {
                UserID string `json:"userId"`
            }
            if err := json.Unmarshal([]byte(msg.GetData()), &args); err != nil {
                ctx.TellFailure(msg, err) // 失败 → 流程走 Failure 出边
                return
            }
            // ...业务逻辑，结果以 JSON 写回 msg.Data 供下游 msg.xxx 读取...
            ctx.TellSuccess(msg) // 必须终结路由
        },
    },
}))
```

**路径 B：逐个注册**——`components.Services.Register(def, fn)`，时机在流程执行前即可（运行时才查找函数，设计器目录实时读 catalog）。

**参数如何到达函数**：设计器保存的参数 JSON 序列化进 DSL 的 `param` 模板 → 运行时先做 `${msg.字段}`/`${metadata.key}` 变量渲染 → 渲染后的整个字符串经 `msg.GetData()` 进入函数，函数自行 `json.Unmarshal`。即参数值里的 `${msg.amount}` 在流程运行时被表单值替换。

**纪律**：

- 必须经 `Services.Register`（或 `ServiceFuncs`），**勿直调** rulego 的 `action.Functions.Register`——绕过入口会导致设计器目录看不到元数据；
- 同名重复注册会覆盖并打 Warn（支持幂等重注册，但撞名需留意）；
- 函数内必须 `TellSuccess` 或 `TellFailure` 终结路由；失败走 `Failure` 出边，链上无 Failure 出边时实例终止；
- `Fn: nil` 的条目被跳过（元数据先行、实现后补场景）；
- 测试可用 `Services.Unregister(name)` 清理（同步清 catalog 与运行时实现）。

**租户可见性**（二选一）：`ServiceFuncDef.Visible` 白名单（空 = 全租户可见）；或 `Services.SetVisibilityProvider(p)` 注入自有权限系统实现（注入后忽略 Visible 字段）。

## automation

通过注入的 `RuleChainExecutor` 跨规则链池触发目标链（`targetId`），fire-and-forget：触发成功即 `TellSuccess`，无执行结果回流主流程，失败不重试。**触发失败走 `TellFailure`**——链上没有 Failure 出边时整个流程实例失败终止，把自动化当"顺带发通知"用的流程需确保目标链稳定可用。执行日志含 nodeType/nodeId/instanceId/durationMs 便于排障。

## subProcess

Call Activity。按 `targetId` 启动独立的子流程实例，父流程实例挂起；子流程结束后经回调恢复父流程继续推进。

## aiAgent

组装上下文（表单/附件/流程信息/前序审批意见/发起人）调用智能体规则链（`agentId`），按输出末尾的裁决标记 `AI_DECISION: PASS|REJECT` 路由——判定协议由引擎注入到消息末尾并从输出提取，不依赖输出是 JSON。无法得出明确判定或调用失败时按未决策略兜底（默认转人工）。完整输出始终写入 `msg._ai`。

### 配置字段

| 字段 | 说明 |
|---|---|
| `agentId` | 目标智能体规则链 |
| `async` | 异步触发（输出、裁决与失败均不反馈主流程） |
| `timeoutSec` | 调用超时 |
| `inputAssembly` | `{customPrompt, contextSources{formData,attachments,processInfo,prevComments,initiator}}`，按勾选拼装 user 消息 |
| `decision.rejectStrategy` | 判定为拒绝时的处理：`terminate` / `backToInitiator` |
| `decision.unresolved` | 未裁决兜底：`human`（默认，给兜底负责人建人工待办）/ `pass`（放行并标记）/ `reject`（按拒绝策略处理） |
| `failureHandler` | 调用失败 + 未裁决转人工共用的兜底负责人（用户 ID 列表） |
| `flattenOutput` | 输出模式（`*bool`，**缺省=平铺(true)**）：`true`=平铺，顶层字段并入流程变量（同名覆盖表单）；`false`=隔离，完整输出只在 `_ai`。**与 `httpCall` 节点语义与默认值已统一**（历史版本本节点为值类型、缺省 false=隔离，升级时注意行为变化） |
| `outputMappings` | `[{from,to}]`，永远最后执行（优先级最高），两种输出模式下都生效 |

人工兜底闭环：兜底待办完成（同意/拒绝）后引擎重入本节点直接路由人工结论，**不会再次调用 AI**。用户视角详见 gflow 用户文档《智能体（AI 审批）》。

> ⚠️ `customPrompt` 走完整 EL 引擎，模板可读文件/环境变量，仅应视为流程设计者可信输入，不要把终端用户输入拼进该字段。

## httpCall

同步 HTTP 调用。流程：渲染 `url`/`headers`/`body`（rulego EL 模板，支持 `${msg.xxx}`/`${metadata.xxx}`）→ 发请求 → 状态码 ≥400 走 `Failure` → 响应按 **MergeAgentOutput 三规则**合并进 `msg.Data`（与 `aiAgent` 同一套模型；保留表单字段是相对 rulego 原生 `restApiCall` 的核心差异：原生节点成功后 `SetData` 整体覆盖会冲掉流程表单变量）。规则：① 完整响应始终写入 `msg._http`（对象存对象，纯文本/数组存原文）；② `flattenOutput=true`（默认）时对象顶层字段平铺进 `msg.Data`；③ `outputMappings` 永远最后执行（优先级最高）。

### 配置字段

| 字段 | 默认 | 说明 |
|---|---|---|
| `url` | 必填 | 支持 EL 变量 |
| `method` | `GET` | |
| `headers` | | value 支持 EL 变量 |
| `body` | | 模板；空则不发 body |
| `timeoutMs` | `10000` | |
| `flattenOutput` | `false` | 输出模式（`*bool`，**缺省=隔离(false)**）：`false`=完整响应只在 `_http`，不碰表单；`true`=平铺（响应顶层字段并入 `msg.Data`，同名覆盖表单）。与 `aiAgent` 节点语义与默认值一致 |
| `outputMappings` | 空 | 按 `{from,to}` 显式映射，在输出模式之后最后执行；目标写 `metadata.k` 进消息元数据 |
| `reservedKey` | `_http` | 完整响应的存放 key；存量 DSL 可自定义，设计器不暴露 |
| `allowedHosts` | 空 | SSRF 主机白名单，支持 `host` / `host:port`，重定向逐跳校验 |
| `insecureSkipVerify` | `false` | 跳过 TLS 校验（危险项，设计器不暴露 UI） |
| `proxyUrl` | | http/https 代理 |

### SSRF 防护（为什么有 IP 安全检查）

`url` 支持 `${msg.xxx}` 动态渲染，即 URL 可能由流程变量（最终来自终端用户输入）控制，存在经典 SSRF 风险：借流程发起打云元数据（169.254.169.254）、回环服务、内网端口，或经 `file://`/`gopher://` 等协议读文件。因此节点内置分层防护：

1. **scheme 白名单**：仅允许 `http`/`https`；
2. **主机白名单**：配置 `allowedHosts` 后主机必须命中。按【字面 IP/host:port】信任时视为显式指定地址，完全放行（内网/回环回调可用）；按【域名】信任时拨号期仍保留回环/链路本地/元数据段的兜底拦截（防 DNS 劫持到云元数据）；
3. **动态主机拦截**：仅当 URL 模板的**主机部分**含 `${...}` 时（`urlHostIsDynamic` 判定，路径含变量不算），对渲染结果做 DNS 解析并逐 IP 校验——回环（127/8、::1）、链路本地/云元数据（169.254/16、fe80::/10）、未指定、组播地址**始终拦截**；无白名单时 RFC1918 私有段一并拦截；配置了 `allowedHosts` 后私有段放行（内网回调经白名单显式信任）；解析失败按拒绝处理；
4. **重定向逐跳校验**：`CheckRedirect` 对每个 30x 目标重复上述校验，防跳转绕过；
5. **响应体上限 10MB**（`maxHTTPResponseBytes`），防超大响应打爆内存。

DNS rebinding 防护：动态主机与按域名信任的白名单主机在【拨号时】二次解析并 pin 首个放行 IP 直连（校验与连接用同一地址，两次解析的翻转窗口被封死）；按字面 IP 白名单与纯静态 URL 不安装拨号守卫（DSL 作者显式写死的目标视为完全可信）。

---

## startProcess（规则链专用）

在规则链（自动化）内以指定发起人启动一条 BPM 流程实例，经注入的
`RuntimeService.StartProcessInstanceByKey` 同步发起。典型场景：**定时链自动发起审批**
（`endpoint/schedule` 触发 → jsTransform 算动态变量 → startProcess），gflow 前端
「定时发起审批」纯配置模式生成的 DSL 即为该链路。

### 租户约定

节点从消息 metadata 的 `tenant_id` 解析租户（与 `aiAgent` 同款约定）：

- BPM→链 调用（`automation`/`aiAgent` 节点）由 AutomationExecutor 自动携带；
- 定时触发的链由 gflow 触发配置把 `tenant_id` 写进 schedule 端点的静态 metadata（params[2]）；
- 编辑器手动测试需在调试 metadata 里补 `tenant_id`。

### 配置字段

| 字段 | 必填 | 说明 |
|---|---|---|
| `processKey` | ✓ | 流程定义 Key（该租户最新版本），支持 `${msg.xxx}` |
| `initiator` | ✓ | 发起人用户ID（实例 start_user_id），支持 `${msg.xxx}` |
| `businessKey` | | 业务键；同定义下已有同 businessKey 活跃实例时冲突走 `Failure` |
| `variables` | | 启动变量 JSON，值支持 `${msg.xxx}` 占位；留空则把当前消息数据作为表单变量 |

出边语义：成功 `Success`（实例ID写 `metadata.processInstanceId` 并合并进 `msg.Data`
顶层，保留原字段）；失败（定义不存在/发起人无权限/冲突）`Failure`。

> 面板归属：`Category() = "bpm"`（gflow 前端注入「流程/审批」分组标签）；BPM 流程设计器
> 不提供此节点（流程内用 startTask 发起），仅出现在规则链编辑器组件面板。

## 注意事项

- 任务创建路径（初始创建与顺序审批推进）按 实例ID+节点ID 做进程内串行化，防并发重入重复建任务；**多实例部署**仍需上层注入分布式锁（见 README 扩展点）；
- 多人任务/会签任务批量创建失败时会回滚（删除）本次已创建的任务，避免部分参与者收到待办而节点整体失败；
- `role` / `dept` / `manager` / `directManager` / `multiLevelManager` / `multiLevelDirectManager` 候选类型在 IdentityService 未注入或解析出错时返回错误（节点走 `Failure`），不会静默丢失审批人；解析为空集合时按 `emptyApproverPolicy` 兜底；
- `aiAgent` 配置了 `failureHandler` 但 TaskService 不可用时走 `Failure`，不会静默挂起实例；
- `automation` 执行器为包级全局注入，多引擎实例共享。

更多机制细节见源码注释，事件钩子见 [events.md](events.md)，并行限制见 [parallel-limitations.md](parallel-limitations.md)。
