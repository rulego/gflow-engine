# 公共 API 与稳定性契约

GFlow Engine 是以 Go 库形式嵌入宿主的审批引擎。本文说明哪些包属于公共 API 面、哪些属于实现细节，以及兼容与弃用约定。

## 1. 公共 API 面

| 包 | 内容 | 级别 |
|---|---|---|
| `service` | `WorkflowEngine`、`WorkflowEngineBuilder`、`TaskService`/`ProcessService`/`RuntimeService`/`HistoryService`、扩展 SPI（`IdentityService`、`FormPolicy`、`AttachmentPolicy`、`ActionInterceptor`、`MessageCatalog`/`LocaleProvider`/`Clock` 等）、哨兵错误与 `CodedError` | 稳定（SPI 见下） |
| `types/constants`、`types/dto`、`types/enums` | 保留键与常量、DTO、状态/结果枚举、`EndReasonCodeOf` | 稳定（仅增量） |
| `components` | 内置节点注册（`Register`/`RegisterFromEngine`）与扩展节点接口（`ApproverResolver`、`AssigneeRedirectResolver`、`ServiceFunc` 等） | 高级 |
| `model`、`query`、`dao` | GORM 领域模型、gorm gen 查询束、内置 DAO | 高级 / 实现细节（见第 3 节） |
| `config` | 引擎配置结构（`Config`、`DatabaseConfig` 等） | 稳定（仅增量） |
| `internal/*` | 引擎内部实现 | 实验/私有，不承诺兼容 |

## 2. 扩展点分层

- **稳定核心**：`IdentityService`、`Stores`、`Locker`、`DialectProvider`、`IDGenerator`、`RuleChainExecutor`、任务事件监听、`ActionInterceptor`、`MetricsListener`、`MessageCatalog`/`LocaleProvider`/`Clock`、`FormPolicy`/`AttachmentPolicy`（1.6.0 已接线，`FormPolicyMode=compat|shadow|spi`）、`SecretProvider`、`SchemaVerifier`/`SchemaMigrator`、`DiagnosticsProvider`。方法签名只做增量扩展；新增可选能力优先通过可选接口 + 类型断言提供，不直接扩张既有接口。
- **高级扩展**：`ApproverResolver`、`AssigneeRedirectResolver`、`TimeoutActionHandler`、`SuspendNodeType`、`ServiceFunc` 可见性/`SetRuntimeAuthorizer`、`AttachmentResolver`、`FormSchemaResolver`（已 deprecated，建议改用 `FormPolicy`）。变更会提前在 CHANGELOG 说明；包级注册函数已标 Deprecated，单进程单引擎下可用。
- **配置稳定项**：`Config.Limits` / `Builder.SetLimits`（业务上限默认值）、`Config.Security`（`el_mode`、`allowed_node_types`）、`Builder.SetLogger` 为 1.6.0 新增稳定配置字段，默认值与旧行为一致。
- **契约测试入口**：`service/spitest` 提供 `RunIdentity` / `RunTenantMembership` / `RunFormPolicy` / `RunAttachmentPolicy` / `RunApproverResolver` 套件；内置 `service/identitytest` 与 gflow 宿主实现均已接入，宿主升级引擎时可据此回归自有 SPI 实现。
- **指标字段增量**：`MetricKindFormPolicy`（`Method`/`Mode`/`Mismatch`）与 `MetricKindSPICall`（`Name`/`Method`/`Duration`/`Err`）为 1.6.0 新增 Kind；`MetricEvent` 新增 `Method`/`Mode`/`Mismatch`/`TaskID`/`NodeID` 字段为 additive。

## 3. `model` / `query` / `dao` 的契约含义

- `service/stores.go` 的窄接口允许宿主通过 `Builder.SetStores` 装饰内置 7 表 DAO；`model` 字段与 `dao` 方法因此是**面向装饰实现的高级契约**，但不是推荐直接依赖的稳定业务 API。
- `query` 与 `query/dao` 的生成代码随 gorm gen 生成器演进，只承诺在同一 minor 内增量兼容；跨版本直接依赖生成细节的宿主需固定版本并在升级时回归。
- 表结构/列变更属于持久化 schema 契约，随版本写入 `docs/migration.md` 与 `CHANGELOG.md`；仅做非破坏性增量（加表/加列/加索引/加宽列），破坏性变更留 major。
- `query.SetDefault` 是 gorm gen 的**进程级全局默认 Query**，引擎 `Start` 时会设置；同进程创建多个引擎会共享/覆盖该全局引用以及 RuleGo 全局节点注册表（首次绑定的节点实例）、EL 能力策略（`security.el_mode`）、节点类型白名单、服务函数运行时授权与包级扩展注册表（ApproverResolver / AssigneeRedirectResolver / TimeoutActionHandler / SuspendNodeType / 跨副本失效钩子）。因此当前版本按**一进程一引擎**（D26 选 A）使用；多引擎真隔离不在 1.x 承诺范围内。

## 4. 版本与弃用约定

- 1.x 内不引入破坏性默认行为：新增能力（`endReasonCode`、`CodedError`、`MessageCatalog`/`LocaleProvider`/`Clock`、AI 节点 `language`、保留键注册表、`FormPolicy`/`AttachmentPolicy`（含 `shadow` 影子模式）、`SecretProvider`、`SchemaVerifier`/`SchemaMigrator`、`DiagnosticsProvider`、可注入 logger 与 FormPolicy/SPI 指标等）均为增量或 opt-in；未注入扩展时保持原有行为。
- **弃用**：导出 API 标记 `Deprecated:` 说明替代方案，至少保留一个 minor 周期后才会在 major 移除（如 `IdentityServiceImpl` / `NewIdentityService*` 已改为兼容包装，测试与示例迁移到 `service/identitytest`）。
- **2.0 规划（无具体日期）**：破坏性清理（删除内置旧表单逻辑、默认测试身份兜底、包级注册表等）集中到 2.0，并先确定 Go 模块 `/v2` import path 与宿主迁移指南；1.6~1.8 只做弃用标注、可选严格开关与兼容层。
- 任何新增导出 API 或行为变化必须同步 `docs/CHANGELOG.md`（中文）与相关文档；README 中英文成对维护。
