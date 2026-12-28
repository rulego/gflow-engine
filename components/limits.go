package components

import (
	"sync"

	"github.com/rulego/gflow-engine/config"
)

// globalLimits 包级业务上限配置（D8 配置外置）。由 Register 经 ComponentDeps.Limits
// 注入（RegisterFromEngine 从 engine.GetLimits() 取）；未注入时回落默认值，
// 与 1.6.0 前内置常量一致。一进程一引擎约束下可接受包级状态（D26 A）。
var (
	globalLimits   config.Limits
	globalLimitsMu sync.RWMutex
)

// SetLimits 注入业务上限配置（零值字段回落默认）；nil/零值重置为默认。
func SetLimits(limits config.Limits) {
	globalLimitsMu.Lock()
	globalLimits = limits.WithDefaults()
	globalLimitsMu.Unlock()
}

// getLimits 读取当前业务上限配置（零值字段回落默认）。
func getLimits() config.Limits {
	globalLimitsMu.RLock()
	l := globalLimits
	globalLimitsMu.RUnlock()
	return l.WithDefaults()
}
