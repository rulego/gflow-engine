package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type stubSecretProvider struct {
	value string
}

func (p stubSecretProvider) ResolveSecret(_ context.Context, _, name string) (string, error) {
	return p.value + name, nil
}

func TestBuilderSecretProviderInjection(t *testing.T) {
	p := stubSecretProvider{value: "secret-"}
	engine, err := NewWorkflowEngineBuilder().SetName("secret-test").SetSecretProvider(p).Build()
	require.NoError(t, err)
	impl, ok := engine.(*WorkflowEngineImpl)
	require.True(t, ok)
	require.IsType(t, stubSecretProvider{}, impl.GetSecretProvider())
	require.IsType(t, stubSecretProvider{}, secretProviderOf(engine))
	require.Nil(t, secretProviderOf(nil))

	// 未注入时 nil
	plain, err := NewWorkflowEngineBuilder().SetName("secret-plain").Build()
	require.NoError(t, err)
	require.Nil(t, secretProviderOf(plain))

	// 可正常解析
	val, err := secretProviderOf(engine).ResolveSecret(context.Background(), "t1", "key")
	require.NoError(t, err)
	require.Equal(t, "secret-key", val)
}
