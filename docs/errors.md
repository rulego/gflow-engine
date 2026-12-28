# 错误契约

引擎错误分两层：**包级哨兵**负责 `errors.Is` 分类（宿主据此映射 HTTP 状态码与通用处理），**`CodedError`** 在哨兵之上补充稳定机器码与结构化参数（宿主据此映射本地化文案与场景分支）。

## 1. 哨兵错误

哨兵定义集中在 `service/errors.go`，其余见各文件声明处注释：

| 哨兵 | 含义 | 宿主建议映射 |
|---|---|---|
| `ErrValidation` | 请求语义校验失败（空字段、非法状态等） | HTTP 400 |
| `ErrPermissionDenied` | 操作人无权限 | HTTP 403 |
| `ErrNotFound` / `ErrInstanceNotFound` | 资源/实例不存在（跨租户按不存在伪装） | HTTP 404 |
| `ErrConflict` | 并发修改或重复资源冲突 | HTTP 409 |
| `ErrTaskAlreadyCompleted` / `ErrTaskNotClaimable` / `ErrTaskTerminated` | 任务状态不允许当前动作 | HTTP 400 |
| `ErrInstanceTerminal` / `ErrInstanceLockTimeout` / `ErrInstanceDeadlock` | 实例终态 / 行锁超时 / 死锁重试耗尽 | 按 `IsUserError` 与服务端可重试语义区分 |
| `ErrAuthenticationRequired` | 缺少操作人身份 | HTTP 401 |
| `ErrActionBlocked` | 被动作拦截器否决 | HTTP 403 |
| `ErrProcessDefinitionNotFound` | 流程定义不存在 | HTTP 404 |

新增错误一律用 `fmt.Errorf("...: %w", err)` 包装，保持 `errors.Is` 链路完整；跨租户访问按 `ErrNotFound` 伪装，不泄露资源存在性。

## 2. CodedError（code + params）

```go
err := service.NewCodedError(
    service.ErrValidation,
    "form.field_readonly",
    "字段只读",
    map[string]any{"field": "amount"},
)
```

- `errors.Is(err, service.ErrValidation)` 仍为 true（`Sentinel` 保留分类语义）；
- `code, params, ok := service.ErrorCodeOf(err)` 在 `fmt.Errorf("%w", ...)` 包装后仍能提取机器码与参数；
- `Message` 仅作日志/兜底展示，缺省时回落 `Sentinel` 文本；
- 空码或非 `CodedError` 错误 `ErrorCodeOf` 返回 `ok=false`，宿主应回退哨兵/文本映射。

## 3. 约定

- 1.x 存量错误文本保持不动；新增路径优先 `NewCodedError`，不得仅靠中文/英文文本区分场景。
- 错误码命名 `模块.动作_原因`（如 `form.field_readonly`、`task.state_conflict`），一经发布不改语义；新增错误码需同步文档与测试。
- 宿主按 `code + params` 映射文案；对尚未带码的存量错误，`errors.Is` 哨兵仍是稳定契约，停止新增基于错误文本 `Contains` 的分支。
- 错误输出/日志中的敏感信息（凭证、令牌、附件路径细节）由宿主与引擎共同脱敏；`httpCall` 等节点的错误不得回显请求头密钥。
