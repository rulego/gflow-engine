# 错误契约

引擎错误分两层：**包级哨兵**负责 `errors.Is` 分类（宿主据此映射 HTTP 状态码），**`CodedError`** 在哨兵之上补充稳定机器码与结构化参数（宿主据此映射本地化文案）。

## 哨兵

哨兵定义集中在 `service/errors.go`，其余见各文件声明处注释（`ErrInstanceNotFound`、`ErrInstanceTerminal`、`ErrAuthenticationRequired`、`ErrActionBlocked` 等）。新增错误一律用 `fmt.Errorf("...: %w", err)` 包装，保持 `errors.Is` 链路完整。

## CodedError（code + params）

```go
err := service.NewCodedError(
    service.ErrValidation,
    "form.field_readonly",
    "字段只读",
    map[string]any{"field": "amount"},
)
```

- `errors.Is(err, service.ErrValidation)` 仍为 true；
- `code, params, ok := service.ErrorCodeOf(err)` 在包装后仍能提取机器码与参数；
- `Message` 仅作日志/兜底展示，缺省时回落 Sentinel 文本。

## 约定

- 1.x 存量错误文本保持不动；新增路径优先 `NewCodedError`，不得仅靠中文/英文文本区分场景。
- 错误码命名 `模块.动作_原因`（如 `form.field_readonly`、`task.state_conflict`），一经发布不改语义。
- 宿主按 `code + params` 映射文案；对尚未带码的存量错误，`errors.Is` 哨兵仍是稳定契约。
