package service

import "context"

// SecretProvider 接口密钥解析 SPI（D17/D29 安全边界）。
// DSL/definition_json 只保存 `secret://<name>` 引用，不保存密钥明文；
// httpCall 等节点在运行时按（租户, 密钥名）解析实际值。
// 实现可对接 KMS/Vault/环境变量等外部密钥管理，失败应返回 error（调用方 fail-closed）。
type SecretProvider interface {
	ResolveSecret(ctx context.Context, tenantID, name string) (string, error)
}

// secretProviderProvider 可选 getter 接口（不扩展 WorkflowEngine 主接口，保持 additive）。
type secretProviderProvider interface {
	GetSecretProvider() SecretProvider
}

// secretProviderOf 取引擎注入的密钥解析器；未注入/未实现返回 nil。
func secretProviderOf(engine WorkflowEngine) SecretProvider {
	if engine == nil {
		return nil
	}
	if p, ok := engine.(secretProviderProvider); ok {
		return p.GetSecretProvider()
	}
	return nil
}
