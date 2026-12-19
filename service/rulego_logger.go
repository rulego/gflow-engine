package service

import (
	"fmt"

	"github.com/sirupsen/logrus"
)

// logrusRulegoLogger 把 rulego 引擎的内部日志接进 logrus：引擎装载失败、消息
// 丢弃等内部故障原先走 rulego 默认 logger（stdout 裸行）或部分路径完全静默，
// 统一走宿主结构化日志后才能在"发起静默不驱动"这类故障里留下痕迹。
type logrusRulegoLogger struct{}

func (l *logrusRulegoLogger) Printf(format string, v ...interface{}) {
	logrus.Info("[rulego] " + fmt.Sprintf(format, v...))
}

func (l *logrusRulegoLogger) Debugf(format string, v ...interface{}) {
	logrus.Debug("[rulego] " + fmt.Sprintf(format, v...))
}

func (l *logrusRulegoLogger) Infof(format string, v ...interface{}) {
	logrus.Info("[rulego] " + fmt.Sprintf(format, v...))
}

func (l *logrusRulegoLogger) Warnf(format string, v ...interface{}) {
	logrus.Warn("[rulego] " + fmt.Sprintf(format, v...))
}

func (l *logrusRulegoLogger) Errorf(format string, v ...interface{}) {
	logrus.Error("[rulego] " + fmt.Sprintf(format, v...))
}
