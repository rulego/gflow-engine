/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package components

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/utils/eltemplate"
	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/components/base"
	"github.com/rulego/rulego/utils/el"
	"github.com/rulego/rulego/utils/maps"
)

// HttpCallNodeType HTTP 调用节点类型。
// 响应经 MergeAgentOutput 三规则合并：完整响应始终在 msg._http，平铺模式（默认）
// 顶层字段并入 msg.Data，映射最后执行；原有表单字段保留（同名被显式覆盖除外）。
const HttpCallNodeType = "httpCall"

// maxHTTPResponseBytes 限制 HTTP 响应体读取大小，防恶意/异常大响应导致内存暴涨/OOM。
const maxHTTPResponseBytes = 10 << 20 // 10MB

// defaultHTTPTimeoutMs 未配置 timeoutMs 时的默认超时（毫秒）
const defaultHTTPTimeoutMs = 10000

// SSRF 基线防护：仅允许的 URL scheme（拦截 file://、gopher:// 等经 ${msg.xxx} 注入的 scheme）。
const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// HttpCallNodeConfiguration HTTP 调用节点配置。
type HttpCallNodeConfiguration struct {
	// Url 请求地址（必填），支持 ${msg.xxx}/${metadata.xxx} 变量替换；
	// 仅允许 http/https scheme
	Url string `json:"url"`
	// Method HTTP 方法，默认 GET；自动转为大写，不做方法白名单
	Method string `json:"method"`
	// Headers 请求头,value 支持 ${msg.xxx} 变量替换
	Headers map[string]string `json:"headers"`
	// Body 请求体模板,支持 ${msg.xxx} 变量替换;空则不发 body
	Body string `json:"body"`
	// TimeoutMs 超时毫秒,默认 10000
	TimeoutMs int `json:"timeoutMs"`
	// OutputMappings 响应字段映射；在输出模式与平铺之后最后执行（优先级最高），见 MergeAgentOutput
	OutputMappings []OutputMapping `json:"outputMappings"`
	// FlattenOutput 输出模式：false=隔离（缺省，完整响应只放 ReservedKey 下，不碰表单）；
	// true=平铺（响应对象顶层字段并入 msg.Data 顶层，同名覆盖表单）。查接口补全数据
	// 的场景显式开启平铺，或用 OutputMappings 把需要的字段提升为流程变量。
	// 两种模式下完整响应都会保留在 msg.<ReservedKey>。
	FlattenOutput *bool `json:"flattenOutput"`
	// ReservedKey 完整响应写入的 msg.Data key（对象存对象、非对象存原文），默认 "_http"。
	// 存量配置可自定义；设计器不再暴露此字段。
	ReservedKey string `json:"reservedKey"`
	// retryCount 从原始 configuration map 直读（见 Init），不走本结构体：
	// 与 serviceTask 同一个解析器（retryCountFromConfig），缺省/裁剪口径单点维护。

	// SSRF 防护（可选）
	// AllowedHosts 允许访问的主机白名单。为空时不做主机限制。
	// 非空时:渲染后的 URL 主机必须命中白名单(条目支持 "host" 或 "host:port",不区分大小写),
	// 且每一跳 30x 重定向的目标也会重新校验(CheckRedirect),未命中即 TellFailure。
	// 命中白名单的主机视为设计者显式信任,跳过动态主机危险地址拦截。
	AllowedHosts []string `json:"allowedHosts"`

	// 危险项：默认关闭，仅支持通过 DSL 配置
	// InsecureSkipVerify 跳过 HTTPS 证书校验，默认 false
	InsecureSkipVerify bool `json:"insecureSkipVerify"`
	// ProxyUrl http/https 代理地址（仅支持这两种代理协议，不支持 SOCKS5）
	ProxyUrl string `json:"proxyUrl"`
}

// HttpCallNode BPM 内联 HTTP 调用节点。
//
// 执行流程：渲染 url/headers/body（rulego el 模板）→ 发送请求（见 http_client.go）
// → 状态码 ≥400 走 Failure → MergeAgentOutput 把响应合并进 msg.Data → TellSuccess。
// 合并语义与 aiAgent 同一套三规则：完整响应始终在 msg._http（审计/兜底可取）→
// 平铺模式（默认）顶层字段并入 msg.Data → 映射最后执行（优先级最高）。
//
// 密钥引用：渲染后的 URL/Header/Body 若整个值精确以 secret://<name> 开头，由注入的
// SecretProvider 按（租户, name）解析为明文；拼接在模板中间的 secret:// 不在支持范围
// （返回 ErrValidation，避免部分替换歧义）；未注入 provider 时同样按 ErrValidation
// fail-closed，绝不把字面量当密钥发送。审计日志与错误信息对解析后的密钥值脱敏。
type HttpCallNode struct {
	Config HttpCallNodeConfiguration
	// CurrentNodeDef 当前节点定义快照，供审计日志取节点 ID
	CurrentNodeDef types.RuleNode
	// SecretProvider 接口密钥解析器（可选，Register 通过 ComponentDeps 注入）
	SecretProvider service.SecretProvider
	client         *http.Client
	urlTmpl        el.Template
	bodyTmpl       el.Template
	headerTmpl     map[string]el.Template

	// allowedHostSet 小写化的主机白名单（含 "host" 与 "host:port" 两种条目形态）
	allowedHostSet map[string]bool
	// hostIsDynamic URL 模板的主机部分是否含 ${...} 变量；仅主机动态时才启用危险地址拦截
	hostIsDynamic bool
	// maxRetries 瞬时故障自动重试预算（Init 时经 retryCountFromConfig 解析，0=关闭）
	maxRetries int
}

// GetSelfId 当前节点 ID（CurrentNodeDef 缺失时退回节点类型）
func (n *HttpCallNode) GetSelfId() string {
	return selfID(n.CurrentNodeDef, n.Type())
}

// Type 组件类型,前端 NODE_TYPES.HTTP 对齐
func (n *HttpCallNode) Type() string { return HttpCallNodeType }

// New 创建实例
func (n *HttpCallNode) New() types.Node { return &HttpCallNode{SecretProvider: n.SecretProvider} }

// Init 初始化:校验配置、预编译 el 模板、构造 http client
func (n *HttpCallNode) Init(_ types.Config, cfg types.Configuration) error {
	if err := maps.Map2Struct(cfg, &n.Config); err != nil {
		return err
	}
	n.CurrentNodeDef = base.NodeUtils.GetSelfDefinition(cfg)
	if strings.TrimSpace(n.Config.Url) == "" {
		return fmt.Errorf("httpCall node url is required")
	}
	if strings.TrimSpace(n.Config.Method) == "" {
		n.Config.Method = "GET"
	}
	n.Config.Method = strings.ToUpper(n.Config.Method)
	if n.Config.TimeoutMs <= 0 {
		n.Config.TimeoutMs = getLimits().HTTPCallDefaultTimeoutMs
	}
	if strings.TrimSpace(n.Config.ReservedKey) == "" {
		n.Config.ReservedKey = HTTPReservedKey
	}
	// 重试预算：未配置走缺省值（limits.HTTPCallDefaultRetryCount），显式值按
	// [0, limits.NodeRetryMax] 裁剪（0=关闭）
	n.maxRetries = retryCountFromConfig(cfg, getLimits().HTTPCallDefaultRetryCount)

	// 预编译模板(支持 ${msg.xxx}/${metadata.xxx} 变量替换)
	t, err := eltemplate.NewTemplate(n.Config.Url)
	if err != nil {
		return fmt.Errorf("invalid url template: %w", err)
	}
	n.urlTmpl = t

	if strings.TrimSpace(n.Config.Body) != "" {
		bt, err := eltemplate.NewTemplate(n.Config.Body)
		if err != nil {
			return fmt.Errorf("invalid body template: %w", err)
		}
		n.bodyTmpl = bt
	}

	n.headerTmpl = make(map[string]el.Template, len(n.Config.Headers))
	for k, v := range n.Config.Headers {
		ht, err := eltemplate.NewTemplate(v)
		if err != nil {
			return fmt.Errorf("invalid header %q template: %w", k, err)
		}
		n.headerTmpl[k] = ht
	}

	// SSRF 防护初始化：主机白名单（空=不限制）+ URL 主机是否由动态变量渲染
	n.allowedHostSet = make(map[string]bool, len(n.Config.AllowedHosts))
	for _, h := range n.Config.AllowedHosts {
		if h = strings.TrimSpace(h); h != "" {
			n.allowedHostSet[strings.ToLower(h)] = true
		}
	}
	n.hostIsDynamic = urlHostIsDynamic(n.Config.Url)

	c, err := newHTTPClient(n.Config.TimeoutMs, n.Config.InsecureSkipVerify, n.Config.ProxyUrl)
	if err != nil {
		return err
	}
	// 重定向目标与初始 URL 同规则校验，防 30x 跳转绕过 SSRF 防护
	c.CheckRedirect = n.checkRedirect
	// DNS rebinding 防护：解析结果与实际拨号之间可能被换址（TTL/攻击），拨号时
	// 解析并直连首个放行 IP（TLS 的 SNI/证书校验仍按原主机名，不受影响）。
	// 触发条件：动态主机，或配置了白名单——白名单按【域名】信任时，DNS 仍可能被
	// 劫持到 169.254.169.254（云元数据）/回环地址，拨号期保留回环/链路本地/元数据
	// 段的兜底拦截；白名单按【字面 IP（可带端口）】信任时视为显式指定地址，跳过
	// 拨号期复验（内网/回环回调是合法用法，由配置者显式负责）。
	// 纯静态 URL 且未配置白名单：DSL 作者显式写死的目标视为完全可信，不安装拨号守卫。
	if n.hostIsDynamic || len(n.allowedHostSet) > 0 {
		if tr, ok := c.Transport.(*http.Transport); ok {
			baseDial := tr.DialContext
			if baseDial == nil {
				baseDial = http.DefaultTransport.(*http.Transport).DialContext
			}
			blockPrivate := len(n.allowedHostSet) == 0 // 无白名单(动态主机)拦私有网段；有白名单仅兜底回环/元数据
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, fmt.Errorf("httpCall dial address %q: %w", addr, err)
				}
				// 字面地址显式信任：白名单命中该 IP（含 host:port 形态）时不复验
				if n.hostAllowedAddr(host, port) {
					return baseDial(ctx, network, addr)
				}
				var ips []net.IP
				if ip := net.ParseIP(host); ip != nil {
					ips = []net.IP{ip}
				} else if resolved, rerr := net.DefaultResolver.LookupIPAddr(ctx, host); rerr == nil {
					for _, ia := range resolved {
						ips = append(ips, ia.IP)
					}
				}
				var approved net.IP
				for _, ip := range ips {
					if !isBlockedSSRFIP(ip, blockPrivate) {
						approved = ip
						break
					}
				}
				if approved == nil {
					return nil, fmt.Errorf("httpCall host %q resolves to blocked address(es) at dial time", host)
				}
				return baseDial(ctx, network, net.JoinHostPort(approved.String(), port))
			}
		}
	}
	n.client = c
	return nil
}

// OnMsg 渲染请求 → 发送（瞬时故障预算内自动重试）→ 合并响应到 msg → TellSuccess/Failure
func (n *HttpCallNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	defer recoverNodePanic(ctx, msg, HttpCallNodeType, n.GetSelfId())
	start := time.Now()
	evn := base.NodeUtils.GetEvnAndMetadata(ctx, msg)
	tenantID := metaValue(msg, constants.KeyTenantID)

	var resolvedSecrets []string
	resolveVal := func(raw string) (string, error) {
		val, sec, rerr := n.resolveSecretValue(ctx.GetContext(), tenantID, raw)
		if rerr != nil {
			return "", rerr
		}
		if sec != "" {
			resolvedSecrets = append(resolvedSecrets, sec)
		}
		return val, nil
	}

	endpoint := n.urlTmpl.ExecuteAsString(evn)
	sanitizeErr := func(err error) error {
		if err == nil {
			return nil
		}
		redacted := redactSecretsInText(redactEndpointInError(err, endpoint).Error(), resolvedSecrets)
		if redacted == err.Error() {
			return err // 未触发脱敏：保留原错误链（哨兵/瞬态判定）
		}
		if errors.Is(err, service.ErrValidation) {
			return fmt.Errorf("%s: %w", redacted, service.ErrValidation)
		}
		if errors.Is(err, service.ErrPermissionDenied) {
			return fmt.Errorf("%s: %w", redacted, service.ErrPermissionDenied)
		}
		return errors.New(redacted)
	}
	audit := func(status int, err error) {
		n.auditLog(msg, endpoint, status, start, sanitizeErr(err), resolvedSecrets...)
	}

	// URL 为整值 secret://<name> 引用时先解析；provider 缺失/非法引用 fail-closed。
	resolvedEndpoint, rerr := resolveVal(endpoint)
	if rerr != nil {
		audit(0, rerr)
		ctx.TellFailure(msg, sanitizeErr(fmt.Errorf("httpCall url: %w", rerr)))
		return
	}
	endpoint = resolvedEndpoint

	// 仅允许 http/https scheme（SSRF 基线防护）。
	u, perr := url.Parse(endpoint)
	if perr != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) {
		audit(0, fmt.Errorf("scheme not allowed"))
		ctx.TellFailure(msg, sanitizeErr(fmt.Errorf("httpCall url scheme not allowed: %q", redactEndpoint(endpoint))))
		return
	}
	// 主机校验：白名单（如配置）+ 动态主机危险地址拦截。校验失败属配置/注入问题，
	// 重试无意义，直接终态。
	if err := n.validateURLHost(ctx.GetContext(), u); err != nil {
		audit(0, err)
		ctx.TellFailure(msg, sanitizeErr(err))
		return
	}

	// body 只渲染一次（表单值重试间稳定），每次重试重建 reader；
	// 请求头每次重试重新执行模板——带时间戳/新鲜凭证的头随重试刷新是有意行为
	var bodyBytes []byte
	if n.bodyTmpl != nil {
		rawBody := n.bodyTmpl.ExecuteAsString(evn)
		resolvedBody, berr := resolveVal(rawBody)
		if berr != nil {
			audit(0, berr)
			ctx.TellFailure(msg, sanitizeErr(fmt.Errorf("httpCall body: %w", berr)))
			return
		}
		bodyBytes = []byte(resolvedBody)
	}

	// Idempotency-Key 节点执行实例生成一次、贯穿全部重试：下游接口对同一键去重，
	// 重试不产生重复副作用。设计者显式配置的同名头优先。
	idemKey := newNodeExecutionID()

	attempt := 0 // 已重试次数
	statusCode := 0
	for {
		statusCode = 0 // 每次尝试重置：终态审计只记本次失败的状态码，不残留上次尝试的
		req, err := http.NewRequestWithContext(ctx.GetContext(), n.Config.Method, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			// 构建失败=配置问题（方法/URL 非法），不重试
			berr := sanitizeErr(fmt.Errorf("build http request: %w", err))
			audit(0, berr)
			ctx.TellFailure(msg, berr)
			return
		}
		headerFailed := false
		for k, t := range n.headerTmpl {
			hv, herr := resolveVal(t.ExecuteAsString(evn))
			if herr != nil {
				errMsg := sanitizeErr(fmt.Errorf("httpCall header %q: %w", k, herr))
				audit(0, errMsg)
				ctx.TellFailure(msg, errMsg)
				headerFailed = true
				break
			}
			req.Header.Set(k, hv)
		}
		if headerFailed {
			return
		}
		if req.Header.Get("Idempotency-Key") == "" {
			req.Header.Set("Idempotency-Key", idemKey)
		}

		resp, err := n.client.Do(req)
		if err == nil {
			// 多读 1 字节判断截断：静默截断的 JSON 会以"纯文本"形态混入 msg，宁可显式失败
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes+1))
			resp.Body.Close()
			if readErr == nil && len(body) <= maxHTTPResponseBytes {
				if resp.StatusCode < 400 {
					// 成功出口：输出合并与 aiAgent 同一套三规则（MergeAgentOutput）——
					// 完整响应始终写 ReservedKey(默认 _http)，平铺模式(默认)再把对象
					// 顶层字段并入 msg.Data，映射最后执行（优先级最高）。
					flatten := n.Config.FlattenOutput != nil && *n.Config.FlattenOutput
					if merr := MergeAgentOutput(&msg, body, n.Config.OutputMappings, n.Config.ReservedKey, flatten); merr != nil {
						merr = sanitizeErr(fmt.Errorf("merge http output: %w", merr))
						audit(resp.StatusCode, merr)
						ctx.TellFailure(msg, merr)
						return
					}
					audit(resp.StatusCode, nil)
					ctx.TellSuccess(msg)
					return
				}
				// 响应体可能很大（上限 10MB），截断进错误串避免撑爆实例终止 reason
				snippet := string(body)
				if len(snippet) > 1024 {
					snippet = snippet[:1024] + "...(truncated)"
				}
				err = &httpStatusError{code: resp.StatusCode, body: snippet}
				statusCode = resp.StatusCode
			} else if readErr == nil {
				err = fmt.Errorf("http response exceeds %d bytes limit", maxHTTPResponseBytes)
				statusCode = resp.StatusCode
			} else {
				err = fmt.Errorf("read http response: %w", readErr)
				statusCode = resp.StatusCode
			}
		} else {
			// 保留错误链（%w）：瞬时故障判定靠 errors.Is/As 解原始 net 错误，
			// 脱敏只在终态上报时做（redact 会用 errors.New 砍链）
			err = fmt.Errorf("http call failed: %w", err)
		}

		// 重试判定：只重试瞬时技术故障；预算耗尽或非瞬时故障（4xx/解析失败/SSRF）
		// 才终态——重试期间不算失败。
		if !isTransientNodeError(err) || attempt >= n.maxRetries {
			// 终态上报前脱敏 endpoint 与密钥值，避免凭据落日志/终止 reason
			rerr := sanitizeErr(retryExhaustedError(attempt, err))
			audit(statusCode, rerr)
			ctx.TellFailure(msg, rerr)
			return
		}
		// 实例终态哨兵：重试期间实例被并发终止/完成时立即停，不对终态实例继续发请求
		if retryAbortRequested(msg) {
			aerr := sanitizeErr(retryAbortError())
			audit(statusCode, aerr)
			ctx.TellFailure(msg, aerr)
			return
		}
		idx := attempt
		delay := retryBackoffDelay(idx)
		attempt++
		logNodeRetry(HttpCallNodeType, n.GetSelfId(), attempt, n.maxRetries, delay, sanitizeErr(err))
		if cerr := waitRetryBackoff(ctx.GetContext(), idx); cerr != nil {
			// 引擎取消即停：以取消错误终止，不再发起请求
			cerr = sanitizeErr(fmt.Errorf("http call retry backoff canceled: %w", cerr))
			audit(statusCode, cerr)
			ctx.TellFailure(msg, cerr)
			return
		}
	}
}

// resolveSecretValue 解析整值 secret://<name> 引用。仅支持整个值精确以 secret://
// 开头；拼接在模板中间的 secret:// 或未注入 SecretProvider 均返回 ErrValidation
// （fail-closed，不把字面量当密钥发送）。返回解析值与是否命中引用。
func (n *HttpCallNode) resolveSecretValue(ctx context.Context, tenantID, raw string) (string, string, error) {
	if !strings.Contains(raw, "secret://") {
		return raw, "", nil
	}
	if !strings.HasPrefix(raw, "secret://") {
		return "", "", fmt.Errorf("secret:// reference must be the entire value (found inside template): %w", service.ErrValidation)
	}
	name := strings.TrimSpace(strings.TrimPrefix(raw, "secret://"))
	if name == "" {
		return "", "", fmt.Errorf("secret reference name is empty: %w", service.ErrValidation)
	}
	if n.SecretProvider == nil {
		return "", "", fmt.Errorf("secret reference %q configured but SecretProvider is not injected: %w", name, service.ErrValidation)
	}
	val, err := n.SecretProvider.ResolveSecret(ctx, tenantID, name)
	if err != nil {
		// 不携带 provider 原始错误文本，防止实现意外回显密钥值
		return "", "", fmt.Errorf("resolve secret %q failed: %w", name, service.ErrValidation)
	}
	return val, val, nil
}

// redactSecretsInText 将敏感值从文本中替换为 ***（长串优先，防止子串残留）。
func redactSecretsInText(s string, secrets []string) string {
	if s == "" || len(secrets) == 0 {
		return s
	}
	uniq := make([]string, 0, len(secrets))
	seen := make(map[string]bool, len(secrets))
	for _, sec := range secrets {
		if sec == "" || seen[sec] {
			continue
		}
		seen[sec] = true
		uniq = append(uniq, sec)
	}
	sort.Slice(uniq, func(i, j int) bool { return len(uniq[i]) > len(uniq[j]) })
	for _, sec := range uniq {
		s = strings.ReplaceAll(s, sec, "***")
	}
	return s
}

// auditLog 输出结构化审计日志；endpoint 经 redactEndpoint 脱敏。
func (n *HttpCallNode) auditLog(msg types.RuleMsg, endpoint string, statusCode int, start time.Time, err error, secrets ...string) {
	safeEndpoint := endpoint
	if len(secrets) > 0 {
		// 先替换密钥整值（可能含 URL 结构），再做 URL 脱敏，避免 query 剥离后旧值匹配不到
		safeEndpoint = redactSecretsInText(safeEndpoint, secrets)
	}
	safeEndpoint = redactEndpoint(safeEndpoint)
	fields := logrus.Fields{
		"nodeType":   n.Type(),
		"nodeId":     n.GetSelfId(),
		"method":     n.Config.Method,
		"endpoint":   safeEndpoint,
		"instanceId": metaValue(msg, constants.KeyInstanceID),
		"taskId":     metaValue(msg, constants.KeyTaskID),
		"statusCode": statusCode,
		"durationMs": time.Since(start).Milliseconds(),
		"timeoutMs":  n.Config.TimeoutMs,
	}
	if err != nil {
		fields["error"] = redactSecretsInText(err.Error(), secrets)
		logrus.WithFields(fields).Warn("HttpCallNode execution failed")
		return
	}
	logrus.WithFields(fields).Info("HttpCallNode execution")
}

// redactEndpoint 删除 URL 的 userinfo/query/fragment，仅保留 scheme://host/path；解析失败原样返回。
func redactEndpoint(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return endpoint
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	return u.String()
}

// redactEndpointInError 将错误串中的 endpoint 子串替换为脱敏形式，其余诊断信息原样保留。
func redactEndpointInError(err error, endpoint string) error {
	if err == nil {
		return nil
	}
	return errors.New(strings.ReplaceAll(err.Error(), endpoint, redactEndpoint(endpoint)))
}

func (n *HttpCallNode) Destroy() {}

// validateURLHost 校验渲染后的 URL 主机：
//   - 配置了 AllowedHosts 时主机必须命中白名单（命中即视为显式信任，跳过地址拦截）
//   - 未配置白名单且主机由动态变量渲染时，拦截回环/链路本地/元数据等危险地址
func (n *HttpCallNode) validateURLHost(ctx context.Context, u *url.URL) error {
	if strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("httpCall url host is empty: %q", u.String())
	}
	if len(n.allowedHostSet) > 0 {
		if !n.hostAllowed(u) {
			return fmt.Errorf("httpCall url host %q not in allowedHosts", u.Host)
		}
		return nil
	}
	if n.hostIsDynamic {
		return n.checkHostIPs(ctx, u.Hostname())
	}
	return nil
}

// checkRedirect 校验 30x 跳转目标：scheme 白名单 + allowedHosts 白名单 + 危险地址拦截。
func (n *HttpCallNode) checkRedirect(req *http.Request, _ []*http.Request) error {
	u := req.URL
	if u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS {
		return fmt.Errorf("httpCall redirect scheme not allowed: %q", u.String())
	}
	if len(n.allowedHostSet) > 0 {
		if !n.hostAllowed(u) {
			return fmt.Errorf("httpCall redirect host %q not in allowedHosts", u.Host)
		}
		return nil
	}
	return n.checkHostIPs(req.Context(), u.Hostname())
}

// hostAllowed 判断 URL 主机是否命中白名单；白名单条目支持 "host" 或 "host:port"（不区分大小写）。
func (n *HttpCallNode) hostAllowed(u *url.URL) bool {
	if n.allowedHostSet[strings.ToLower(u.Host)] {
		return true
	}
	return n.allowedHostSet[strings.ToLower(u.Hostname())]
}

// hostAllowedAddr 判断拨号地址（无端口 host + port）是否命中白名单的【字面 IP】。
// 仅当 host 本身是 IP 字面量且在白名单内才算字面信任（显式指定地址，跳过拨号期复验，
// 内网/回环回调由配置者显式负责）；白名单按域名信任时返回 false，拨号期守卫照常
// 拦截回环/元数据段（防 DNS 劫持）。
func (n *HttpCallNode) hostAllowedAddr(host, port string) bool {
	if net.ParseIP(host) == nil {
		return false
	}
	h := strings.ToLower(host)
	if n.allowedHostSet[h] {
		return true
	}
	if port != "" {
		return n.allowedHostSet[strings.ToLower(net.JoinHostPort(host, port))]
	}
	return false
}

// checkHostIPs 解析主机并拦截 SSRF 危险地址（回环、链路本地/云元数据、组播及 RFC1918 私有网段）。
// IP 字面量直接判定；域名先 DNS 解析再逐个校验，任一命中即拒绝、解析失败按拒绝处理。
// ctx 用于 DNS 解析的 3 秒超时控制。
func (n *HttpCallNode) checkHostIPs(ctx context.Context, host string) error {
	if host == "" {
		return fmt.Errorf("httpCall url host is empty")
	}
	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		resolveCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		resolved, err := net.DefaultResolver.LookupIPAddr(resolveCtx, host)
		if err != nil {
			return fmt.Errorf("httpCall resolve host %q failed: %w", host, err)
		}
		for _, addr := range resolved {
			ips = append(ips, addr.IP)
		}
	}
	for _, ip := range ips {
		if isBlockedSSRFIP(ip, true) {
			return fmt.Errorf("httpCall url host %q resolves to blocked address %s", host, ip)
		}
	}
	return nil
}

// ssrfCGNAT 100.64.0.0/10：运营商级 NAT 段（含阿里云元数据 100.100.100.200），
// net.IP.IsPrivate 不覆盖。
var ssrfCGNAT = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// isBlockedSSRFIP 判断 IP 是否属于 SSRF 危险地址段。
// 始终拦截：回环、链路本地/云元数据、CGNAT、未指定、组播。
// RFC1918 私有网段仅在 blockPrivate=true 时拦截（默认放行，避免误伤内网服务调用）。
func isBlockedSSRFIP(ip net.IP, blockPrivate bool) bool {
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	if v4 := ip.To4(); v4 != nil && ssrfCGNAT.Contains(v4) {
		return true
	}
	return blockPrivate && ip.IsPrivate()
}

// urlHostIsDynamic 判断 URL 模板的主机是否可能由 ${...} 动态变量决定。
// 主机固定、仅路径/查询含变量（如 http://api.internal/${msg.path}）返回 false；
// scheme 非字面量 http/https 或 authority（含 userinfo）任意位置含 ${ 均返回 true。
func urlHostIsDynamic(urlTemplate string) bool {
	t := strings.TrimSpace(urlTemplate)
	lower := strings.ToLower(t)
	var rest string
	switch {
	case strings.HasPrefix(lower, "http://"):
		rest = t[len("http://"):]
	case strings.HasPrefix(lower, "https://"):
		rest = t[len("https://"):]
	default:
		return true
	}
	// 截取 authority 段：到首个 / ? # 为止
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	return strings.Contains(rest, "${")
}
