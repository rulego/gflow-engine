package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
)

type testMessageCatalog struct {
	prefix string
}

func (c *testMessageCatalog) Format(locale, key, defaultText string, args ...any) string {
	return c.prefix + "|" + locale + "|" + key + "|" + defaultText
}

type testLocaleProvider struct {
	locale string
}

func (p testLocaleProvider) Locale(ctx context.Context) string { return p.locale }

type testFixedClock struct {
	now time.Time
	loc *time.Location
}

func (c *testFixedClock) Now() time.Time { return c.now }

func (c *testFixedClock) Location(ctx context.Context) *time.Location { return c.loc }

func TestDefaultMessageCatalogFormat(t *testing.T) {
	c := DefaultMessageCatalog{}
	require.Equal(t, "默认文案", c.Format("zh-CN", "k", "默认文案"))
	require.Equal(t, "字段 amount 只读", c.Format("zh-CN", "k", "字段 %s 只读", "amount"))
	// 未注册的 locale/key 走默认文案，不 panic
	require.Equal(t, "默认文案", c.Format("en-US", "missing", "默认文案"))
}

func TestDefaultLocaleProvider(t *testing.T) {
	p := DefaultLocaleProvider{}
	require.Equal(t, "zh-CN", p.Locale(context.Background()))
	require.Equal(t, "zh-CN", localeOf(context.Background(), nil))
}

func TestSystemClock(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	c := NewSystemClock(shanghai)
	require.Equal(t, shanghai, c.Location(context.Background()))
	require.Equal(t, shanghai, c.Now().Location())

	// nil loc 回落进程本地时区
	c = NewSystemClock(nil)
	require.Equal(t, time.Local, c.Location(context.Background()))
	require.Equal(t, time.Local, c.Now().Location())
}

func TestEngineClockAndLocaleHelpers(t *testing.T) {
	fixed := &testFixedClock{now: time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC), loc: time.UTC}
	cat := &testMessageCatalog{prefix: "c"}
	lp := testLocaleProvider{locale: "en-US"}
	engine := &WorkflowEngineImpl{messageCatalog: cat, localeProvider: lp, clock: fixed}

	require.Same(t, cat, messageCatalogOf(engine))
	require.Equal(t, "en-US", localeOf(context.Background(), engine))
	require.Same(t, fixed, clockOf(engine))

	// 未注入任何扩展时回落默认实现
	plain := &WorkflowEngineImpl{}
	require.Equal(t, "默认", messageCatalogOf(plain).Format("zh-CN", "k", "默认"))
	require.Equal(t, "zh-CN", localeOf(context.Background(), plain))
	require.Equal(t, time.Local, clockOf(plain).Location(context.Background()))
	require.Equal(t, time.Local, clockOf(nil).Location(context.Background()))
}

func TestBuilderI18nOptions(t *testing.T) {
	cat := &testMessageCatalog{prefix: "b"}
	lp := testLocaleProvider{locale: "en-US"}
	fixed := &testFixedClock{now: time.Now(), loc: time.UTC}
	engine, err := NewWorkflowEngineBuilder().
		SetName("i18n-builder").
		SetMessageCatalog(cat).
		SetLocaleProvider(lp).
		SetClock(fixed).
		Build()
	require.NoError(t, err)
	impl, ok := engine.(*WorkflowEngineImpl)
	require.True(t, ok)
	require.Same(t, cat, impl.GetMessageCatalog())
	require.Equal(t, lp, impl.GetLocaleProvider())
	require.Same(t, fixed, impl.GetClock())
}

func TestStartTimeZoneConfig(t *testing.T) {
	registerTestSqliteDialect()
	ctx := context.Background()

	t.Run("invalid timezone rejected at Start", func(t *testing.T) {
		cfg := &config.Config{
			Database: &config.DatabaseConfig{Driver: "sqlite", Dsn: "file:tz-bad?mode=memory&cache=shared"},
			TimeZone: "Bad/Zone",
		}
		engine := NewWorkflowEngine("tz-bad", cfg)
		err := engine.Start(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "time_zone")
	})

	t.Run("valid timezone drives clock", func(t *testing.T) {
		cfg := &config.Config{
			Database: &config.DatabaseConfig{Driver: "sqlite", Dsn: "file:tz-good?mode=memory&cache=shared"},
			TimeZone: "Asia/Shanghai",
		}
		engine := NewWorkflowEngine("tz-good", cfg)
		require.NoError(t, engine.Start(ctx))
		require.Equal(t, "Asia/Shanghai", clockOf(engine).Location(ctx).String())
	})

	t.Run("empty timezone keeps local", func(t *testing.T) {
		cfg := &config.Config{
			Database: &config.DatabaseConfig{Driver: "sqlite", Dsn: "file:tz-empty?mode=memory&cache=shared"},
		}
		engine := NewWorkflowEngine("tz-empty", cfg)
		require.NoError(t, engine.Start(ctx))
		require.Equal(t, time.Local, clockOf(engine).Location(ctx))
	})

	t.Run("explicit SetClock overrides config timezone", func(t *testing.T) {
		fixed := &testFixedClock{now: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC), loc: time.UTC}
		cfg := &config.Config{
			Database: &config.DatabaseConfig{Driver: "sqlite", Dsn: "file:tz-override?mode=memory&cache=shared"},
			TimeZone: "Asia/Shanghai",
		}
		engine, err := NewWorkflowEngineBuilder().SetName("tz-override").SetConfig(cfg).SetClock(fixed).Build()
		require.NoError(t, err)
		require.NoError(t, engine.Start(ctx))
		require.Same(t, fixed, clockOf(engine))
	})
}
