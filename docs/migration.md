# GFlow Engine 数据库初始化与升级指南

本文面向全新部署 GFlow Engine 的集成者，覆盖数据库初始化与后续版本的 schema 兼容策略。
Go API 层面的破坏性变更不在本文展开，见 [CHANGELOG.md](CHANGELOG.md) 的对应版本小节。

## 兼容性承诺

**自 v1.0.0 起，运行/历史表结构进入稳定口径：**

- 非破坏性变更（加表、加列、加索引、加宽列）随 minor 版本发布，全新库直接用最新建表脚本，已有库不受影响；
- **破坏性变更**（改列类型、删列、收窄列宽）只发生在 major 版本，并在 CHANGELOG 对应小节给出迁移语句。

## 全新安装

执行建表脚本，按数据库选择：

```bash
# PostgreSQL
psql -d gflow -f scripts/00.init_bpm_pg.sql

# MySQL（--default-character-set=utf8mb4，与脚本内 SET NAMES 保持一致）
mysql --default-character-set=utf8mb4 -u root -p gflow < scripts/00.init_bpm_mysql.sql

# 达梦（DM8）：不建库，先由 DBA 建用户（即模式）并授予 RESOURCE；执行机须装 disql 且 locale 为 UTF-8
disql 'GFLOW/<密码>@<主机>:5236' '`scripts/00.init_bpm_dm.sql'
```

> ✅ 三个脚本均为幂等（`CREATE TABLE/INDEX IF NOT EXISTS`），在已有库上重跑不会
> 删除或改写任何数据，也不会升级已有表结构。表清单与字段说明见
> [persistence.md](persistence.md)。达梦方言的注册在宿主发行版内，引擎单独引用
> 其它数据库见 [examples/custom_dialect](examples/custom_dialect)。

引擎只维护自己的工作流表，用户/角色/部门等系统表由宿主应用负责。

## 引擎侧 schema 清单与校验

- 引擎只提供三方言版本化 DDL 清单（`scripts/00.init_bpm_{pg,mysql,dm}.sql`）与启动期 schema 校验，不默认创建迁移账本表、不自动执行 DDL。
- **账本与执行归宿主**：宿主用自己的迁移器管理版本与执行（GFlow Platform 使用 `gflow_schema_migrations` 账本，并按版本同步引擎 DDL 快照）；其他宿主可选注入 `SchemaVerifier` / `SchemaMigrator` 实现或自行迁移。
- **老库基线采用（adopt/baseline）**：已有库首次接入校验或增量清单前，先由宿主迁移器把现有版本标记为基线（adopt），避免历史 `ALTER` 重放；引擎不默认写账本。
- **三方言与测试责任**：PostgreSQL / MySQL 由引擎 CI 实库覆盖；达梦（DM8）方言由宿主注册运行，引擎内置仅提供 SQL 脚本，DM 环境由宿主/手工验证。
- **现有精度守卫**：`service/schema_guard.go` 的 `SchemaPrecisionGuard` 在引擎启动时探测 `wf_task` / `wf_hi_task` 时间列精度；秒级列无法支撑收回分序，探到即拒绝启动。该守卫只做只读列探测，不修改库结构。
- **只读校验 API（1.6.0）**：`service.NewSchemaVerifier(db).Verify(ctx)` 供宿主在启动前显式调用——复用精度守卫并探测 7 张核心表关键列（缺失仅 advisory 告警不阻断，探测失败同样不误拒）；不建账本、不执行 DDL，也不在 `Start` 自动调用。
- **迁移器接口（可选）**：`service.SchemaMigrator`（`Pending(ctx) ([]string, error)` / `Apply(ctx) error`）由宿主自行实现并持有账本（如 gflow 的 `gflow_schema_migrations`）；引擎不默认创建账本表或执行迁移。DM 方言的探测由宿主/手工验证（`SchemaVerifier` 对非 mysql/postgres 方言跳过列探测）。

## 未来的 schema 演进策略

- 建表脚本（三方言）始终是全新库的最终形态：脚本幂等、从不删表、不改动已有结构；
- 引擎自身不携带迁移工具——把引擎嵌进宿主应用的团队，请将后续版本的 schema
  变更纳入自己的迁移流程，每个版本的结构变更与迁移语句见 CHANGELOG 对应小节；
- **破坏性变更**只发生在 major 版本（见上文兼容性承诺）；
- 运行表/历史表分离的口径不变：完结数据进 `wf_hi_*` 历史表，历史表结构始终
  与运行表对齐；
- **GFlow Platform**（企业版）随版本交付附带完整的迁移步骤，企业版用户无需自行处理。

升级前请核对所用版本的 CHANGELOG 与本文，不要假设跨版本的 schema 自动兼容。
