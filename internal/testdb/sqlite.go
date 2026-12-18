//go:build !dmtest

// Package testdb 是仅供测试使用的数据库夹具包（不参与生产构建，生产代码不得 import）。
//
// 用途：让原本写死 sqlite 的单元测试可以按环境变量 TEST_DM_DSN 切换到真实
// 达梦 DM8 上运行。
//
// 本文件是默认构建（不带 dmtest build tag）：完全不依赖 gorm-dameng，
// 行为与历史版本一致——每个 setup 点一个独立的 sqlite 内存库。
//
// 达梦模式需要 `go test -tags dmtest ./...` 且设置 TEST_DM_DSN，见 dm.go。
package testdb

import (
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// IsDM 报告当前测试是否运行在真实达梦上。默认构建恒为 false。
func IsDM() bool { return false }

// WantSQLLog 报告是否要求打印全部 SQL。默认构建恒为 false。
func WantSQLLog() bool { return false }

// WaitBudget 返回轮询等待预算。默认构建按传入值返回。
func WaitBudget(def time.Duration) time.Duration { return def }

// Open 打开测试库。默认构建：按传入 DSN 打开 sqlite 内存库（与原测试完全一致）。
func Open(t testing.TB, sqliteDSN string, cfg *gorm.Config) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(sqliteDSN), cfg)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	return db
}

// CreateTables 在 sqlite 上执行测试 DDL（与原测试一致）。
func CreateTables(t testing.TB, db *gorm.DB, ddls ...string) {
	t.Helper()
	for _, ddl := range ddls {
		if err := db.Exec(ddl).Error; err != nil {
			t.Fatalf("create table: %v", err)
		}
	}
}

// ExecDDL 在 sqlite 上执行单条测试 DDL（与原测试一致）。
func ExecDDL(t testing.TB, db *gorm.DB, ddls ...string) {
	t.Helper()
	CreateTables(t, db, ddls...)
}

// Dialector 返回 sqlite 方言（供测试自实现的 DialectProvider 使用，
// 让 engine.Start() 在测试里打开 sqlite）。
func Dialector(sqliteDSN string) gorm.Dialector {
	if sqliteDSN == "" {
		sqliteDSN = ":memory:"
	}
	return sqlite.Open(sqliteDSN)
}
