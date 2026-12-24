# 二次开发示例：动作拦截器 + 自定义超时动作

演示两个运行期扩展点的接入方式，配套文档见 [docs/extending.md](../../docs/extending.md)：

| 扩展点 | 文档章节 | 本示例的接入位置 |
|---|---|---|
| 任务动作拦截器（`Builder.AddActionInterceptor`） | docs/extending.md 第 3 节 | main.go：Builder 链上的 `AddActionInterceptor` |
| 自定义超时动作（`service.RegisterTimeoutActionHandler`） | docs/extending.md 第 4 节 | main.go：`RegisterTimeoutActionHandler("escalate", ...)` |

## 流程说明

一条最简审批流：**员工提交 → 主管审批 → 结束**。DSL 在 [dsl.json](dsl.json)，审批节点
（`node_supervisor_approval`）配置了超时策略：

```json
"timeout": { "dueInMinutes": 60, "action": "escalate" }
```

`escalate` 不是内置动作名（内置只有 `remind` / `autoApprove` / `autoReject`），
部署期校验只放行已注册的动作名，所以 main.go 在部署前先注册同名处理器。

## 扩展点行为

**动作拦截器**（审批动作进入状态机事务之前执行）：

- 审批意见为空 → 返回带 `service.ErrValidation` 哨兵的错误否决本次审批，
  错误透出给调用方（宿主按校验错误映射 HTTP 400）；
- 审批意见非空 → 往审批入参补 `reviewedByInterceptor=true`，随审批请求落进流程变量。

注意拦截器先于引擎鉴权执行：`in.Task` 是入口快照，调用方此时未必有权办理该任务。

**自定义超时动作 `escalate`**：任务到期后由宿主定时调用的
`TaskService.RunOverdueActions` 巡检交给同名处理器，本例只打印一行升级日志、
不改动任务。真实系统里通常在这里改派给部门负责人或回调外部系统；处理器要幂等，
失败的任务下一轮巡检会重试。

## 运行

```bash
# 默认内存 SQLite，零依赖
GOWORK=off go run ./examples/custom_extension

# 连接外部数据库（需先按 scripts/00.init_bpm_pg.sql / 00.init_bpm_mysql.sql 建表）
GFLOW_DRIVER=postgres \
GFLOW_DSN="host=127.0.0.1 user=postgres password=postgres dbname=gflow port=5432 sslmode=disable" \
GOWORK=off go run ./examples/custom_extension
```

## 预期输出

依次演示两件事（中间穿插引擎日志）：

```text
二次开发示例流程部署成功（processKey=custom_extension）
  员工 emp001 提交申请，流程实例: 6970xxxxxxxxxxxxxxxxxxxxxxxxxxxx
  [拦截器否决] 空审批意见被拒绝: action "approve": 审批意见不能为空: validation error
  [审批通过] mgr001 完成任务 6970xxxxxxxxxxxxxxxxxxxxxxxxxxxx，意见：同意，已确认扩展点接线
  流程实例 6970xxxxxxxxxxxxxxxxxxxxxxxxxxxx 最终状态: completed
  流程变量: reviewedByInterceptor=true comment=同意，已确认扩展点接线 status=approved
```

被否决的错误带 `ErrValidation` 哨兵，宿主可经 `errors.Is` 识别后映射 400；
通过后拦截器补的 `reviewedByInterceptor` 出现在流程变量里。

`escalate` 处理器在本例运行中不会实际触发——审批在 60 分钟超时之前已完成；
它展示的是注册与 DSL 接线方式。要看到触发，把 `dsl.json` 的 `dueInMinutes`
调小，并在宿主侧定时调用 `RunOverdueActions`（多副本部署需自己做主副本门控）。

## 与 leave_approval 示例的关系

引擎启动段（`databaseConfig()`、Builder、`engine.Start`、`demo.CreateTables`、
`components.RegisterFromEngine`）与 [examples/leave_approval](../leave_approval) 相同，
差异只有两处：Builder 链上多了 `AddActionInterceptor`；组件注册之后多了
`RegisterTimeoutActionHandler`。基础审批流的完整演示（或签/会签/顺序审批、
条件分支、serviceTask）见 leave_approval 示例。
