package dialect

import (
	"errors"
	"fmt"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type fakeDialector struct {
	gorm.Dialector
	name string
}

func (f fakeDialector) Name() string { return f.name }

func TestOf(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	assert.Equal(t, Caps{SetOpDistinctOnLob: true, AutoMigrate: true, UpsertOnConflict: true}, Of(db), "已登记但无差异的方言按标准 SQL")

	dm := &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "dm"}}}
	assert.Equal(t, Caps{SetOpDistinctOnLob: false, AutoMigrate: false, UpsertOnConflict: false, RowLockWaitByDB: true}, Of(dm), "达梦：大字段不参与 UNION 去重，DDL 以 init 脚本为准，OnConflict 不可用，行锁等待写进语句")

	unknown := &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "kingbase"}}}
	assert.Equal(t, Caps{SetOpDistinctOnLob: true, AutoMigrate: true, UpsertOnConflict: true}, Of(unknown), "未登记的方言按标准 SQL 处理")

	assert.Equal(t, standard, Of(nil))
	assert.Equal(t, standard, Of(&gorm.DB{Config: &gorm.Config{}}))
}

func TestIsUniqueViolation_ByDriverCode(t *testing.T) {
	assert.True(t, IsUniqueViolation(&mysql.MySQLError{Number: 1062}))
	assert.False(t, IsUniqueViolation(&mysql.MySQLError{Number: 1064}), "语法错误不是唯一冲突")
	assert.True(t, IsUniqueViolation(&pgconn.PgError{Code: "23505"}))
	assert.False(t, IsUniqueViolation(&pgconn.PgError{Code: "23503"}), "外键冲突不是唯一冲突")
	assert.True(t, IsUniqueViolation(fmt.Errorf("create: %w", &mysql.MySQLError{Number: 1062})), "包裹后仍可识别")
}

func TestIsUniqueViolation_ByText(t *testing.T) {
	cases := map[string]bool{
		"Error 1062 (23000): Duplicate entry 'a' for key 'users.username'":                              true,
		"ERROR: duplicate key value violates unique constraint \"users_username_key\" (SQLSTATE 23505)": true,
		"UNIQUE constraint failed: users.username":                                                      true,
		"UNIQUE constraint failed: user_roles.tenant_id, user_roles.user_id":                            true,
		"record not found":  false,
		"deadlock detected": false,
	}
	for msg, want := range cases {
		assert.Equal(t, want, IsUniqueViolation(errors.New(msg)), msg)
	}
	assert.False(t, IsUniqueViolation(nil))
	assert.False(t, IsUniqueViolation(errors.New("")))
}

func TestIsUniqueViolation_GormTranslated(t *testing.T) {
	assert.True(t, IsUniqueViolation(gorm.ErrDuplicatedKey))
	assert.True(t, IsUniqueViolation(fmt.Errorf("wrap: %w", gorm.ErrDuplicatedKey)))
}

type customDupError struct{ code int }

func (e customDupError) Error() string { return fmt.Sprintf("driver error %d", e.code) }

func TestRegisterUniqueViolation(t *testing.T) {
	check := func(err error) bool {
		var e customDupError
		return errors.As(err, &e) && e.code == 2215
	}
	RegisterUniqueViolation(check)
	RegisterUniqueViolation(nil) // nil 登记应被忽略

	assert.True(t, IsUniqueViolation(customDupError{code: 2215}))
	assert.False(t, IsUniqueViolation(customDupError{code: 9999}), "登记的判定说不算就不算")
	assert.False(t, IsUniqueViolation(errors.New("driver error 2215")), "文本形态不含兜底片段")
}

func TestRegisterLockTimeout(t *testing.T) {
	RegisterLockTimeout(nil)
	RegisterLockTimeout(func(err error) bool {
		var e customDupError
		return errors.As(err, &e) && e.code == 6407
	})
	assert.True(t, IsLockTimeout(customDupError{code: 6407}))
	assert.False(t, IsLockTimeout(customDupError{code: 6602}), "唯一冲突不是锁超时")
	assert.False(t, IsLockTimeout(nil))
	assert.False(t, IsUniqueViolation(customDupError{code: 6407}), "两张登记表互不相干")
}
