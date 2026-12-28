# 中性宿主最小接入示例

不使用任何 gflow/gform 专属字段（无 `form` / `formKey` / `formPermissions` / `actionPermissions` / `starterScope` / `attachments`）的最小审批流程：部署 → 发起 → 查询待办 → 审批通过 → 查询详情/历史。

## 运行

```bash
cd examples/neutral_host
go run .
```

默认使用内存 SQLite（`examples/internal/demo`），零外部依赖，进程退出数据清空。

## 最小接入要素

- **IdentityService（必需）**：按角色/部门/负责人等解析审批人，生产必须注入真实实现；示例使用 `service/identitytest` 测试辅助包：
  ```go
  SetIdentityService(identitytest.New(identitytest.WithSeedData()))
  ```
- **可选**：数据库方言（示例注入 SQLite；生产用内置 postgres/mysql 或自定义 `DialectProvider`）、分布式锁 `lock.Locker`（多实例部署）、数据库迁移脚本（`scripts/00.init_bpm_*.sql` 或宿主自己的迁移流程）。
- **DSL**：`start → userTask(approver.type=user) → end`，只含引擎通用审批配置。
