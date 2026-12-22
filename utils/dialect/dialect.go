/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Package dialect 方言差异的收口处：业务代码到这里问"这个库支持什么"、
// "这个错误是不是唯一冲突"，不自己比较方言名或匹配驱动报错文本。
package dialect

import (
	"errors"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

// Caps 方言能力位。
type Caps struct {
	// SetOpDistinctOnLob 为 false 表示大字段（TEXT/CLOB）不参与比较，含大字段
	// 的 SELECT 不能直接 UNION 去重，须先对窄列去重再回表取整行。
	SetOpDistinctOnLob bool
	// AutoMigrate 为 false 表示表结构只认 init 脚本：GORM 按结构体标签生成的
	// 列类型与脚本不一致。
	AutoMigrate bool
	// UpsertOnConflict 为 false 表示 clause.OnConflict 不可用，插入或更新须拆成
	// 先更新、未命中再插入。
	UpsertOnConflict bool
	// RowLockWaitByDB 为 true 表示驱动被行锁挡住时不响应上下文取消，等待上限
	// 须写进语句（FOR UPDATE WAIT n，n 为秒）。
	RowLockWaitByDB bool
}

// standard 标准 SQL 的能力位，未登记的方言都按它处理。
var standard = Caps{SetOpDistinctOnLob: true, AutoMigrate: true, UpsertOnConflict: true}

// capsByDialect 只列与标准 SQL 不同的方言，键为 Dialector.Name()。
var capsByDialect = map[string]Caps{
	// 达梦：大字段不参与比较；表结构以达梦版 init 脚本为准；gorm-dameng 把
	// OnConflict 翻成 MERGE，不回填 RowsAffected，并发下照撞唯一键；行锁
	// 等待不响应上下文取消
	"dm": {SetOpDistinctOnLob: false, AutoMigrate: false, UpsertOnConflict: false, RowLockWaitByDB: true},
}

// Of 取连接所用方言的能力位。
func Of(db *gorm.DB) Caps {
	if db == nil || db.Dialector == nil {
		return standard
	}
	if c, ok := capsByDialect[db.Dialector.Name()]; ok {
		return c
	}
	return standard
}

var (
	uniqueViolationMatchers errorMatchers
	lockTimeoutMatchers     errorMatchers
	deadlockMatchers        errorMatchers
)

// RegisterUniqueViolation 登记一种驱动的唯一冲突判定。引擎只认 MySQL /
// PostgreSQL 的错误码，达梦这类三方驱动的错误类型由引入驱动的宿主登记，
// 引擎不带这些依赖。须在首次访问数据库前调用。
func RegisterUniqueViolation(check func(error) bool) { uniqueViolationMatchers.register(check) }

// IsUniqueViolation 判定唯一约束冲突：先按驱动错误码（MySQL 1062 /
// PostgreSQL 23505），再问登记的判定，最后按报错文本兜底——gorm 未开
// TranslateError，SQLite 等驱动也只有文本。
func IsUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, gorm.ErrDuplicatedKey) || uniqueViolationByCode(err) || uniqueViolationMatchers.match(err) {
		return true
	}
	msg := err.Error()
	for _, marker := range uniqueViolationMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// uniqueViolationMarkers 各驱动唯一冲突报错文本的稳定片段。
var uniqueViolationMarkers = []string{
	"23505",             // PostgreSQL unique_violation
	"1062",              // MySQL ER_DUP_ENTRY
	"duplicate key",     // PostgreSQL 报错原文
	"Duplicate entry",   // MySQL 报错原文
	"UNIQUE constraint", // SQLite 及各驱动的约束冲突文本
}

func uniqueViolationByCode(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1062
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}

// RegisterLockTimeout 登记一种驱动的锁等待超时判定，数据库自己掐断等锁
// （FOR UPDATE WAIT n 超时）时报的错误由此识别。MySQL / PostgreSQL 的内置
// 错误码已由 IsLockTimeout 识别，其余驱动经此登记。
func RegisterLockTimeout(check func(error) bool) { lockTimeoutMatchers.register(check) }

// IsLockTimeout 判定数据库报的锁等待超时：MySQL 1205、PostgreSQL 55P03 及登记驱动。
func IsLockTimeout(err error) bool {
	if err == nil {
		return false
	}
	if lockTimeoutByCode(err) || lockTimeoutMatchers.match(err) {
		return true
	}
	return false
}

func lockTimeoutByCode(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return mysqlErr.Number == 1205
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "55P03"
	}
	return false
}

// RegisterDeadlock 登记一种驱动的死锁判定（数据库已回滚当前事务）。MySQL 1213
// 与 PostgreSQL 40P01 内置识别，其余驱动经此登记。
func RegisterDeadlock(check func(error) bool) { deadlockMatchers.register(check) }

// IsDeadlock 判定数据库报的死锁错误。
func IsDeadlock(err error) bool {
	if err == nil {
		return false
	}
	if deadlockByCode(err) || deadlockMatchers.match(err) {
		return true
	}
	return false
}

var deadlockMarkers = []string{
	"Deadlock found when trying to get lock", // MySQL 1213 原文
	"deadlock detected",                      // PostgreSQL 40P01 原文
}

func deadlockByCode(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1213 {
		return true
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
		return true
	}
	msg := err.Error()
	for _, marker := range deadlockMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// errorMatchers 按错误码判定某一类数据库错误的登记表。nil 登记被忽略。
type errorMatchers struct {
	mu     sync.RWMutex
	checks []func(error) bool
}

func (m *errorMatchers) register(check func(error) bool) {
	if check == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checks = append(m.checks, check)
}

func (m *errorMatchers) match(err error) bool {
	if err == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, check := range m.checks {
		if check(err) {
			return true
		}
	}
	return false
}
