package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStatisticsDateScopeUsesClockLocation(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	clock := &testFixedClock{
		now: time.Date(2026, 12, 28, 15, 30, 0, 0, time.UTC), // 上海 2026-12-28 23:30
		loc: shanghai,
	}
	engine := &WorkflowEngineImpl{clock: clock}

	now, todayStart, weekStart, monthStart := statisticsDateScope(context.Background(), engine)
	require.Equal(t, shanghai, now.Location())
	require.Equal(t, 23, now.Hour(), "now 应换算到 loc 时区")
	require.Equal(t, time.Date(2026, 12, 28, 0, 0, 0, 0, shanghai), todayStart)
	require.Equal(t, time.Date(2026, 12, 28, 0, 0, 0, 0, shanghai), weekStart, "2026-12-28 是周一")
	require.Equal(t, time.Date(2026, 12, 1, 0, 0, 0, 0, shanghai), monthStart)

	// UTC 跨日时刻：上海已是次日，日切应跟随时区而不是 UTC 日期
	clock.now = time.Date(2026, 12, 28, 23, 30, 0, 0, time.UTC)
	_, todayStart, _, _ = statisticsDateScope(context.Background(), engine)
	require.Equal(t, time.Date(2026, 12, 29, 0, 0, 0, 0, shanghai), todayStart)

	// 周日归上周一
	clock.now = time.Date(2027, 1, 3, 18, 0, 0, 0, shanghai)
	_, _, weekStart, _ = statisticsDateScope(context.Background(), engine)
	require.Equal(t, time.Date(2026, 12, 28, 0, 0, 0, 0, shanghai), weekStart)
}

func TestStatisticsDateScopeFallbackWithoutEngine(t *testing.T) {
	before := time.Now()
	now, todayStart, _, _ := statisticsDateScope(context.Background(), nil)
	require.WithinDuration(t, before, now, 2*time.Second)
	require.Equal(t, time.Local, todayStart.Location())
	require.Equal(t, 0, todayStart.Hour())
	require.Equal(t, 0, todayStart.Minute())
	require.Equal(t, 0, todayStart.Second())
}
