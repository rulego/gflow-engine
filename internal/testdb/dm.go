//go:build dmtest

// 达梦模式实现（仅 dmtest build tag 编译）：TEST_DM_DSN 设置后，原本写死
// sqlite 的测试切换到真实达梦 DM8。
//
//   - 不 AutoMigrate、不执行测试 DDL、不删表重建——必须跑在
//     scripts/00.init_bpm_dm.sql 建出的表结构上（这正是要验证的东西）。
//   - 达梦是共享库（sqlite 内存库每个测试天然为空），每次 setup 调用
//     Reset 清空当前 schema 的全部表，保证每个测试从空表开始。
//   - TEST_DM_LOG=1 时把 GORM logger 调到 Info，便于排查失败用例。
package testdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/godoes/gorm-dameng"
	"github.com/godoes/gorm-dameng/dm8"
	"github.com/rulego/gflow-engine/utils/dialect"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func dmDSN() string { return os.Getenv("TEST_DM_DSN") }

var registerDmErrorCodes sync.Once

// registerErrorCodes 把达梦驱动的错误码接进引擎的错误分类：唯一冲突 -6602，
// 行锁等待超时 -6407 / -6409，死锁 -6403。引擎不直接依赖达梦驱动，由引入驱动的宿主登记。
func registerErrorCodes() {
	registerDmErrorCodes.Do(func() {
		asDmError := func(err error, codes ...int32) bool {
			var e *dm8.DmError
			if !errors.As(err, &e) {
				return false
			}
			for _, c := range codes {
				if e.ErrCode == c {
					return true
				}
			}
			return false
		}
		dialect.RegisterUniqueViolation(func(err error) bool { return asDmError(err, -6602) })
		dialect.RegisterLockTimeout(func(err error) bool { return asDmError(err, -6407, -6409) })
		dialect.RegisterDeadlock(func(err error) bool { return asDmError(err, -6403) })
	})
}

// IsDM 报告当前测试是否运行在真实达梦上（TEST_DM_DSN 已设置）。
func IsDM() bool { return dmDSN() != "" }

// WantSQLLog 报告是否要求打印全部 SQL（TEST_DM_LOG=1）。
func WantSQLLog() bool { return os.Getenv("TEST_DM_LOG") == "1" }

// dmCaseSensitive 探测测试库是否区分标识符大小写：0=不敏感，1=敏感。
func dmCaseSensitive(pool gorm.ConnPool) (bool, error) {
	var v int
	if err := pool.QueryRowContext(context.Background(), "SELECT CASE_SENSITIVE()").Scan(&v); err != nil {
		return false, err
	}
	return v == 1, nil
}

// dmDialector 与生产同一套构造：探测到实例区分标识符大小写才套标识符适配，
// 不敏感实例透传；结果列名转小写恒套（对不敏感实例是空操作）。
func dmDialector() gorm.Dialector {
	registerErrorCodes()
	dsn := dmDSN()
	driverName, err := dialect.LowercaseLabels("dm-testdb", "dm", dsn)
	if err != nil {
		panic(fmt.Sprintf("testdb: wrap dm driver: %v", err))
	}
	return dialect.UpperQuoteAuto(dameng.New(dameng.Config{DSN: dsn, DriverName: driverName}), dmCaseSensitive)
}

// Open 打开测试库：TEST_DM_DSN 未设置时与默认构建一致（sqlite 内存库）；
// 设置时打开共享达梦库。TEST_DM_LOG=1 时强制 Info 日志以便抓失败 SQL。
func Open(t testing.TB, sqliteDSN string, cfg *gorm.Config) *gorm.DB {
	t.Helper()
	if !IsDM() {
		db, err := gorm.Open(sqlite.Open(sqliteDSN), cfg)
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		return db
	}
	if cfg == nil {
		cfg = &gorm.Config{}
	}
	if WantSQLLog() {
		if cfg.Logger == nil {
			cfg.Logger = logger.Default.LogMode(logger.Info)
		} else {
			cfg.Logger = cfg.Logger.LogMode(logger.Info)
		}
	}
	db, err := gorm.Open(dmDialector(), cfg)
	if err != nil {
		t.Fatalf("open dm: %v", err)
	}
	return db
}

// CreateTables：sqlite 模式执行测试 DDL；达梦模式不执行 DDL（表结构以
// init 脚本为准），改为 Reset 清空全部表。
func CreateTables(t testing.TB, db *gorm.DB, ddls ...string) {
	t.Helper()
	if !IsDM() {
		for _, ddl := range ddls {
			if err := db.Exec(ddl).Error; err != nil {
				t.Fatalf("create table: %v", err)
			}
		}
		return
	}
	Reset(t, db)
}

// ExecDDL：达梦模式跳过测试 DDL（表结构以 init 脚本为准），sqlite 模式照常执行。
// 用于测试中段的补表 DDL（此时不该触发整库 Reset）。
func ExecDDL(t testing.TB, db *gorm.DB, ddls ...string) {
	t.Helper()
	if IsDM() {
		return
	}
	for _, ddl := range ddls {
		if err := db.Exec(ddl).Error; err != nil {
			t.Fatalf("create table: %v", err)
		}
	}
}

// Reset 在达梦模式下清空当前 schema 的全部表（TRUNCATE），等价于 sqlite
// 内存库的天然空库。脚本无外键，无需按依赖排序。
func Reset(t testing.TB, db *gorm.DB) {
	t.Helper()
	var tables []string
	if err := db.Raw("SELECT table_name FROM user_tables").Scan(&tables).Error; err != nil {
		t.Fatalf("testdb.Reset: list tables: %v", err)
	}
	for _, tb := range tables {
		if err := db.Exec(fmt.Sprintf(`TRUNCATE TABLE "%s"`, tb)).Error; err != nil {
			t.Fatalf("testdb.Reset: truncate %s: %v", tb, err)
		}
	}
}

// WaitBudget 返回轮询等待预算：达梦上单条语句耗时高一个量级，预算按倍数放大。
func WaitBudget(def time.Duration) time.Duration {
	if IsDM() {
		return def * 3
	}
	return def
}

// Dialector 按 TEST_DM_DSN 返回方言：设置时为达梦（忽略传入的 sqlite DSN，
// 供测试自实现的 DialectProvider 让 engine.Start() 跑在达梦上），否则 sqlite。
func Dialector(sqliteDSN string) gorm.Dialector {
	if dsn := dmDSN(); dsn != "" {
		return dmDialector()
	}
	if sqliteDSN == "" {
		sqliteDSN = ":memory:"
	}
	return sqlite.Open(sqliteDSN)
}
