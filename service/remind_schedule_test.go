// 提醒调度三键的解析与部署期校验测试。巡检派发的链路测试在 test/e2e/due_reminders_test.go。

package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestParseRemindRepeat(t *testing.T) {
	d, ok := ParseRemindRepeat("4h")
	assert.True(t, ok)
	assert.Equal(t, 4*time.Hour, d)
	d, ok = ParseRemindRepeat("30m")
	assert.True(t, ok)
	assert.Equal(t, 30*time.Minute, d)
	d, ok = ParseRemindRepeat("2d")
	assert.True(t, ok)
	assert.Equal(t, 48*time.Hour, d)
	d, ok = ParseRemindRepeat("90s")
	assert.True(t, ok)
	assert.Equal(t, 90*time.Second, d)
	// 非法：缺单位 / 负数 / 零 / 未知单位 / 非数字 / 小数 / 乘法溢出
	for _, bad := range []string{"4", "-1h", "0h", "4w", "hh", "", "1.5h", "9999999999d", "9223372036854775807s"} {
		_, ok := ParseRemindRepeat(bad)
		assert.False(t, ok, bad)
	}
}

func TestParseRemindDailyAt(t *testing.T) {
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.Local)
	fireAt, ok := ParseRemindDailyAt("17:00", now, time.Local)
	assert.True(t, ok)
	assert.Equal(t, time.Date(2026, 12, 28, 17, 0, 0, 0, time.Local), fireAt)
	// 当天已过定点：给出的仍是当天时刻，先后由调用方比较
	fireAt, ok = ParseRemindDailyAt("08:30", now, time.Local)
	assert.True(t, ok)
	assert.Equal(t, time.Date(2026, 12, 28, 8, 30, 0, 0, time.Local), fireAt)
	for _, bad := range []string{"7:00", "17:0", "24:00", "17:60", "1700", "", " 17:00"} {
		_, ok := ParseRemindDailyAt(bad, now, time.Local)
		assert.False(t, ok, bad)
	}
}
