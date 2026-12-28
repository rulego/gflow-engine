// Package spitest 提供引擎可选 SPI 的契约测试套件。
//
// 宿主或引擎内置实现（identitytest/gflow 等）可在自己的测试中导入本包，
// 传入实现实例与 fixture/cases 执行通用契约断言：空输入不 panic、租户隔离、
// 纯函数不改入参、错误哨兵、返回值合法性等。
//
// 设计约束：
//   - 不依赖具体测试框架：T 接口只要求 Helper/Errorf/Fatalf，*testing.T 直接满足；
//   - 套件只检查接口注释约定的通用语义与调用方提供的期望值，不假设宿主业务模型；
//   - 不进入引擎核心依赖路径，仅作为公开测试辅助包提供。
package spitest

// T 是契约套件的最小测试接口（*testing.T / *testing.B 均满足）。
type T interface {
	Helper()
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}
