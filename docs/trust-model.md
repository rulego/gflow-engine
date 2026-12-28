# 信任模型与安全边界

本文说明 GFlow Engine 对流程定义（DSL）的安全假设、当前暴露的能力面，以及面向不受信设计者场景的收紧方案。默认部署面向**受信设计者**：能部署/修改流程定义的人被视为受信任的管理员。

## 1. 信任假设

- **流程定义 / DSL 是受信配置**：DSL 由受信任的设计者/管理员编写和发布，不是终端用户输入。运行期终端用户只能提交流程变量、意见与附件引用，不能改写流程定义。
- **宿主负责入口鉴权**：HTTP/REST 鉴权、租户归属、管理员身份判定由宿主完成；引擎按传入 `Actor` 与 `TenantID` 做数据隔离与操作人校验。
- **多租户设计器是高风险场景**：如果允许不同租户的设计者自由编写 DSL，设计者写下的表达式/脚本/节点配置会以引擎进程权限执行——需要按第 4 节收紧能力面。

## 2. 当前能力面（受信设计者默认兼容）

| 能力 | 位置 | 风险 |
|---|---|---|
| EL 模板表达式 | `customPrompt`、条件分支、审批人规则等经 RuleGo EL 引擎渲染 | `${env.XXX}` 可读环境变量；`${include}`/`${fileExists}` 可读文件/探测路径 |
| RuleGo 默认节点与自定义节点 | 规则链 DSL 的 `type` 字段 | 默认库里的脚本节点（如 JS/goja）可执行脚本；节点类型未做白名单 |
| `serviceTask` 服务函数 | 宿主注册的 Go 函数 | 目录可见性（`VisibilityProvider`）仅影响设计器展示，不是运行时按租户授权 |
| `httpCall` / 定义 JSON 中的密钥 | `headers`、模板、`definition_json` | 密钥可能落库、导出或进日志/错误；`httpCall` 已内置 SSRF 防护（DNS/IP 复检） |
| 附件 | `AttachmentResolver` / 表单字段 | 字段键、存储路径归属、数量/大小上限属于宿主存储策略 |

## 3. 部署建议

- **内部受信部署**：保持默认兼容行为；限制流程定义的部署/修改权限仅授予受信管理员。
- **不受信多租户 / 开放设计器**：
  - 收紧 EL 能力（禁止环境变量与文件访问）；
  - 限制可使用的节点类型（白名单）与服务函数；
  - 密钥经引用/SecretProvider 注入，不写入 `definition_json`，日志与错误输出脱敏；
  - 附件路径按租户前缀归属校验，限制数量与大小；
  - 使用宿主侧审计与告警，关注流程定义变更、节点类型异常、外部调用目标。

## 4. 收紧能力（1.6.0 已落地，默认保持兼容）

以下能力全部默认兼容（不配置时行为与旧版本一致），按需开启：

- **EL 能力开关**：`config.Security.ELMode` = `compat`（默认，现状）/ `safe`（按 EL AST 标识符拒绝 `include`/`fileExists`/`env`，编译期直接报错不静默；同时注入空 include 实现兜底）。纯文本与字符串字面量不参与判定；部署/装载/热重载路径对全部节点配置与附加信息递归扫描 `${...}` 模板及 `expr`/`expression`/`condition` 原始表达式字段，条件节点仍走部署期表达式校验。非法值 `Start` 拒绝启动。
- **节点类型白名单**：`config.Security.AllowedNodeTypes` 为空时：`compat` 下全部允许（兼容），`safe` 下默认启用 BPM 节点白名单（上述预设 + `aiAgent`/`automation`/`startProcess`/`startTask`/`waitTask`，拒绝 `jsSwitch`/`jsFilter`/`jsTransform`/`exprFilter`/`exprTransform`/`exec` 等 RuleGo 原生脚本/表达式节点）；显式配置时以配置为准。部署/更新校验、运行时定义装载与热重载均拒绝未列入的节点类型（返回 `ErrValidation`，错误含节点 ID 与类型）。
- **serviceTask 运行时授权**：`components.Services.SetRuntimeAuthorizer(func(tenantID, funcName string) error)`（或 `ComponentDeps.ServiceFuncAuthorizer` / `WithServiceFuncAuthorizer`）。每次函数调用前强校验，拒绝时不执行函数并 `TellFailure(ErrPermissionDenied)`；与仅影响目录展示的 `VisibilityProvider` 不同，这是运行时边界。
- **密钥引用与脱敏**：`Builder.SetSecretProvider` 注入 `service.SecretProvider`；`httpCall` 渲染后的 URL/Header/Body 整值精确以 `secret://<name>` 开头时按（租户, name）解析为明文，拼接在模板中间的引用与未注入 provider 均按 `ErrValidation` fail-closed；审计日志与错误对解析值脱敏，provider 原始错误不回显。`definition_json` 只存引用不存明文。
- **附件策略**：`AttachmentPolicy` 接管附件字段键（默认 `attachments`）与引用校验（数量/大小/路径租户前缀）；`FormPolicyMode=spi` 时由宿主实现。
- **安全 preset**：上述配置组合作为新宿主/不受信多租户场景的推荐基线；受信内部部署保持默认 `compat` 即可。

> 以上收紧能力在 1.6.0 实现并默认不改变任何运行行为；安全 preset 的具体值由部署方按业务节点集合裁剪。
