package components

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/components/action"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
)

type authzCtxStub struct {
	types.RuleContext
	failure error
	success bool
}

func (c *authzCtxStub) TellFailure(_ types.RuleMsg, err error) { c.failure = err }
func (c *authzCtxStub) TellSuccess(_ types.RuleMsg)            { c.success = true }

func authzMsg(tenantID string) types.RuleMsg {
	meta := types.NewMetadata()
	meta.PutValue(constants.KeyTenantID, tenantID)
	return types.NewMsg(0, "wf", types.JSON, meta, `{}`)
}

func TestServiceRegistry_RuntimeAuthorizer(t *testing.T) {
	r := newTestRegistry()
	name := fmt.Sprintf("authz_test_fn_%d", time.Now().UnixNano())
	defer r.Unregister(name)

	called := false
	r.Register(ServiceFuncDef{Name: name}, func(ctx types.RuleContext, msg types.RuleMsg) {
		called = true
		ctx.TellSuccess(msg)
	})
	fn, ok := action.Functions.Get(name)
	require.True(t, ok)

	// 未设置 authorizer：兼容放行
	ctx := &authzCtxStub{}
	fn(ctx, authzMsg("tenant-a"))
	require.True(t, called)
	require.True(t, ctx.success)
	require.Nil(t, ctx.failure)

	// 按租户授权：tenant-a 允许，tenant-b 拒绝且函数不执行
	called = false
	var seenTenant, seenFunc string
	r.SetRuntimeAuthorizer(func(tenantID, funcName string) error {
		seenTenant, seenFunc = tenantID, funcName
		if tenantID != "tenant-a" {
			return service.ErrPermissionDenied
		}
		return nil
	})

	ctxA := &authzCtxStub{}
	fn(ctxA, authzMsg("tenant-a"))
	require.True(t, called)
	require.Equal(t, "tenant-a", seenTenant)
	require.Equal(t, name, seenFunc)

	called = false
	ctxB := &authzCtxStub{}
	fn(ctxB, authzMsg("tenant-b"))
	require.False(t, called, "拒绝时原函数不得执行")
	require.ErrorIs(t, ctxB.failure, service.ErrPermissionDenied)

	// authorizer 返回其他 error：同样 fail-closed 包装 ErrPermissionDenied
	called = false
	r.SetRuntimeAuthorizer(func(string, string) error { return errors.New("policy backend down") })
	ctxErr := &authzCtxStub{}
	fn(ctxErr, authzMsg("tenant-a"))
	require.False(t, called)
	require.ErrorIs(t, ctxErr.failure, service.ErrPermissionDenied)
	require.Contains(t, ctxErr.failure.Error(), "policy backend down")

	// 清除 authorizer 恢复兼容
	r.SetRuntimeAuthorizer(nil)
	called = false
	ctx2 := &authzCtxStub{}
	fn(ctx2, authzMsg("tenant-b"))
	require.True(t, called)
}
