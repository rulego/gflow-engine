// 提醒调度配置的解析与格式校验。components 层部署期校验与 service 层巡检解析
// 共用同一组判定，保证「校验认什么、运行期就认什么」：格式非法的键在部署期报
// 问题，绕过部署校验写进来的脏值在巡检侧按未配置处理并留痕。

package service

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// DueRemindScanHorizon 到期前预警的扫描窗口：巡检只看 due 落在窗口内的任务。
// 与 components.TimeoutRemindLeadMax 同值——提前量上限压在窗口内，保证配置了
// 提前量的任务一定进得了扫描集；每日定点提醒同样只对窗口内到期的任务生效
// （到期更远的单临近窗口才开始每日催）。
const DueRemindScanHorizon = 30 * 24 * time.Hour

// 到期前预警的两类事件（TaskEvent.DueRemindKind）。
const (
	// DueRemindKindLead 提前量预警：到期前 N 分钟先提醒一次
	DueRemindKindLead = "lead"
	// DueRemindKindDaily 每日定点：每天 HH:mm 提醒一次直到到期
	DueRemindKindDaily = "daily"
)

// remindDailyAtPattern 每日定点时刻的严格格式：24 小时制 HH:mm，两位零填充。
var remindDailyAtPattern = regexp.MustCompile(`^(?:[01]\d|2[0-3]):[0-5]\d$`)

// ValidRemindDailyAt 每日定点时刻格式合法性（HH:mm 严格两位）。
func ValidRemindDailyAt(raw string) bool {
	return remindDailyAtPattern.MatchString(raw)
}

// ParseRemindDailyAt 解析每日定点时刻并给出 now 当天在 loc 时区的触发时刻
// （loc 为空回落本地时区）。格式非法返回 ok=false。
func ParseRemindDailyAt(raw string, now time.Time, loc *time.Location) (time.Time, bool) {
	if !ValidRemindDailyAt(raw) {
		return time.Time{}, false
	}
	if loc == nil {
		loc = time.Local
	}
	t, err := time.ParseInLocation("15:04", strings.TrimSpace(raw), loc)
	if err != nil {
		return time.Time{}, false
	}
	y, m, d := now.In(loc).Date()
	return time.Date(y, m, d, t.Hour(), t.Minute(), 0, 0, loc), true
}

// ParseRemindRepeat 解析重复提醒间隔：正整数 + 单位 s/m/h/d。
func ParseRemindRepeat(raw string) (time.Duration, bool) {
	s := strings.TrimSpace(raw)
	if len(s) < 2 {
		return 0, false
	}
	n, err := strconv.Atoi(s[:len(s)-1])
	if err != nil || n <= 0 {
		return 0, false
	}
	var unit time.Duration
	switch s[len(s)-1] {
	case 's':
		unit = time.Second
	case 'm':
		unit = time.Minute
	case 'h':
		unit = time.Hour
	case 'd':
		unit = 24 * time.Hour
	default:
		return 0, false
	}
	if int64(n) > math.MaxInt64/int64(unit) {
		return 0, false
	}
	return time.Duration(n) * unit, true
}
