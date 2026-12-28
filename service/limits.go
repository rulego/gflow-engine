package service

import "github.com/rulego/gflow-engine/config"

// limitsProvider 可选 getter 接口：引擎实现 GetLimits() 即可被服务层读取；
// 未实现时回落默认上限（D8 配置外置，默认行为不变）。
type limitsProvider interface {
	GetLimits() config.Limits
}

// DefaultLimits 返回默认业务上限配置（委托 config.DefaultLimits）。
func DefaultLimits() config.Limits {
	return config.DefaultLimits()
}

// limitsOf 取引擎业务上限配置；未注入/未实现/零值字段回落默认值。
func limitsOf(engine WorkflowEngine) config.Limits {
	if engine != nil {
		if p, ok := engine.(limitsProvider); ok {
			return p.GetLimits().WithDefaults()
		}
	}
	return config.DefaultLimits()
}
