package service

import (
	"github.com/sirupsen/logrus"
)

// loggerProvider 引擎可选能力：提供注入的日志器。
type loggerProvider interface {
	GetLogger() *logrus.Logger
}

// loggerOf 取引擎注入的日志器；未注入/未实现时回落 logrus.StandardLogger()。
// 一次构建一个 logger 实例的引擎彼此独立，不修改进程全局 logrus 配置。
func loggerOf(engine WorkflowEngine) *logrus.Logger {
	if engine != nil {
		if p, ok := engine.(loggerProvider); ok {
			if l := p.GetLogger(); l != nil {
				return l
			}
		}
	}
	return logrus.StandardLogger()
}
