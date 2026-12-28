package components

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

type mapSecretProvider struct {
	mu     sync.Mutex
	values map[string]string
	err    error
	calls  []string
}

func (p *mapSecretProvider) ResolveSecret(_ context.Context, tenantID, name string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, tenantID+"/"+name)
	if p.err != nil {
		return "", p.err
	}
	v, ok := p.values[tenantID+"/"+name]
	if !ok {
		return "", errors.New("not found")
	}
	return v, nil
}

type httpSecretCtx struct {
	types.RuleContext
	success bool
	failure error
}

func (c *httpSecretCtx) GetContext() context.Context            { return context.Background() }
func (c *httpSecretCtx) GetSelfId() string                      { return "h" }
func (c *httpSecretCtx) TellSuccess(_ types.RuleMsg)            { c.success = true }
func (c *httpSecretCtx) TellFailure(_ types.RuleMsg, err error) { c.failure = err }
func (c *httpSecretCtx) GetEnv(_ types.RuleMsg, _ bool) map[string]interface{} {
	return map[string]interface{}{"id": "h", "msg": map[string]interface{}{}, "metadata": map[string]interface{}{}}
}

func httpSecretMsg(tenantID string) types.RuleMsg {
	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, tenantID)
	return types.NewMsg(0, "wf", types.JSON, meta, `{}`)
}

func captureLogrus(t *testing.T) *strings.Builder {
	t.Helper()
	old := logrus.StandardLogger().Out
	var buf strings.Builder
	logrus.SetOutput(&buf)
	t.Cleanup(func() { logrus.SetOutput(old) })
	return &buf
}

func newSecretHttpNode(t *testing.T, cfg types.Configuration, provider service.SecretProvider) *HttpCallNode {
	t.Helper()
	n := &HttpCallNode{SecretProvider: provider}
	require.NoError(t, n.Init(types.Config{}, cfg))
	return n
}

func TestHttpCall_SecretResolveWholeValues(t *testing.T) {
	logs := captureLogrus(t)
	var gotPath, gotQuery, gotAuth, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery = r.URL.Path, r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	provider := &mapSecretProvider{values: map[string]string{
		"t1/api-url": "http://IGNORED",
		"t1/auth":    "Bearer TOPSECRET",
		"t1/body":    "BODYSECRET",
	}}
	// 真实 URL 带 query secret token，验证日志脱敏
	provider.values["t1/api-url"] = srv.URL + "/v1?token=URLSECRET"

	n := newSecretHttpNode(t, types.Configuration{
		"url":          "secret://api-url",
		"method":       "POST",
		"headers":      map[string]interface{}{"Authorization": "secret://auth"},
		"body":         "secret://body",
		"allowedHosts": []interface{}{"127.0.0.1"},
	}, provider)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.Nil(t, ctx.failure)
	require.True(t, ctx.success)
	require.Equal(t, "/v1", gotPath)
	require.Equal(t, "token=URLSECRET", gotQuery)
	require.Equal(t, "Bearer TOPSECRET", gotAuth)
	require.Equal(t, "BODYSECRET", gotBody)
	for _, call := range provider.calls {
		require.True(t, strings.HasPrefix(call, "t1/"), "按消息租户解析: %s", call)
	}
	out := logs.String()
	for _, secret := range []string{"URLSECRET", "TOPSECRET", "BODYSECRET"} {
		require.NotContains(t, out, secret, "日志不得泄露密钥明文")
	}
}

func TestHttpCall_SecretMissingProviderFailClosed(t *testing.T) {
	n := newSecretHttpNode(t, types.Configuration{"url": "secret://api-url"}, nil)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.ErrorIs(t, ctx.failure, service.ErrValidation)
	require.False(t, ctx.success)
}

func TestHttpCall_SecretProviderErrorFailClosed(t *testing.T) {
	provider := &mapSecretProvider{err: errors.New("kms unavailable: RAWPROVIDERSECRET")}
	n := newSecretHttpNode(t, types.Configuration{"url": "secret://api-url"}, provider)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.ErrorIs(t, ctx.failure, service.ErrValidation)
	require.NotContains(t, ctx.failure.Error(), "RAWPROVIDERSECRET", "provider 原始错误不得回显")
}

func TestHttpCall_SecretInlineTemplateRejected(t *testing.T) {
	provider := &mapSecretProvider{values: map[string]string{"t1/s": "SECRETVALUE"}}
	n := newSecretHttpNode(t, types.Configuration{
		"url": "http://example.com/?x=secret://s",
	}, provider)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.ErrorIs(t, ctx.failure, service.ErrValidation)
	require.Contains(t, ctx.failure.Error(), "entire value")
}

func TestHttpCall_SecretErrorRedacted(t *testing.T) {
	logs := captureLogrus(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	defer srv.Close()

	secretURL := srv.URL + "/path/TOPSECRET?token=TOPSECRET"
	provider := &mapSecretProvider{values: map[string]string{
		"t1/api-url": secretURL,
		"t1/auth":    "Bearer HEADERSECRET",
	}}
	n := newSecretHttpNode(t, types.Configuration{
		"url":          "secret://api-url",
		"headers":      map[string]interface{}{"Authorization": "secret://auth"},
		"method":       "GET",
		"retryCount":   float64(0),
		"allowedHosts": []interface{}{"127.0.0.1"},
	}, provider)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.NotNil(t, ctx.failure)
	require.Contains(t, ctx.failure.Error(), "http 500")
	require.NotContains(t, ctx.failure.Error(), "TOPSECRET")
	require.NotContains(t, ctx.failure.Error(), "HEADERSECRET")
	out := logs.String()
	require.NotContains(t, out, "TOPSECRET")
	require.NotContains(t, out, "HEADERSECRET")
}

func TestHttpCall_SecretProviderPropagationFromNew(t *testing.T) {
	provider := &mapSecretProvider{}
	proto := &HttpCallNode{SecretProvider: provider}
	inst := proto.New().(*HttpCallNode)
	require.Same(t, provider, inst.SecretProvider)

	// 不含 secret:// 的请求行为不变（provider 存在但不被调用）
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	n := newSecretHttpNode(t, types.Configuration{"url": srv.URL}, provider)
	ctx := &httpSecretCtx{}
	n.OnMsg(ctx, httpSecretMsg("t1"))
	require.Nil(t, ctx.failure)
	require.True(t, ctx.success)
	require.Empty(t, provider.calls)
}
