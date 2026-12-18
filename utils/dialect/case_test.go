package dialect

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

func TestUpperQuote_QuotesInUpperCase(t *testing.T) {
	d := UpperQuote(sqlite.Open(":memory:"))
	var sb strings.Builder
	d.QuoteTo(&sb, "wf_task")
	assert.Equal(t, "`WF_TASK`", sb.String())
	assert.Equal(t, "sqlite", d.Name(), "方言名原样透传")
}

func TestUpperQuote_ForwardsSavepoint(t *testing.T) {
	var names []string
	db := openUpperGormWith(t, upperDialectorSP{savepoint: func(name string) error {
		names = append(names, name)
		return nil
	}})

	// GORM 开嵌套事务时按这个可选接口判定方言是否支持保存点
	_, ok := db.Dialector.(gorm.SavePointerDialectorInterface)
	require.True(t, ok, "包装后仍须满足保存点接口")
	require.NoError(t, db.SavePoint("sp1").Error)
	require.NoError(t, db.RollbackTo("sp1").Error)
	assert.Equal(t, []string{"sp1", "sp1"}, names)
}

func TestUpperQuote_InnerWithoutSavepoint(t *testing.T) {
	db := openUpperGormWith(t, upperDialector{})
	assert.ErrorIs(t, db.SavePoint("sp1").Error, gorm.ErrUnsupportedDriver, "底层不支持时保持 GORM 的默认行为")
	assert.ErrorIs(t, db.RollbackTo("sp1").Error, gorm.ErrUnsupportedDriver)
}

// upperRow 供写入语句的列还原测试用。
type upperRow struct {
	ID   int64  `gorm:"column:id;primaryKey"`
	Name string `gorm:"column:name"`
	Age  int    `gorm:"column:age"`
	Note string `gorm:"column:note"`
}

// upperDriver 结果列名全大写的内存驱动，模拟标识符入库成大写的库。
type upperDriver struct{}

var upperLast struct {
	sync.Mutex
	conn *upperConn
}

type upperConn struct{ pinged, reset, beganTx bool }

type upperTx struct{}

func (upperTx) Commit() error   { return nil }
func (upperTx) Rollback() error { return nil }

type upperRows struct {
	cols []string
	n    int
}

func (upperDriver) Open(string) (driver.Conn, error) {
	c := &upperConn{}
	upperLast.Lock()
	upperLast.conn = c
	upperLast.Unlock()
	return c, nil
}

func (c *upperConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (c *upperConn) Close() error                        { return nil }
func (c *upperConn) Begin() (driver.Tx, error)           { return upperTx{}, nil }
func (c *upperConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.beganTx = true
	return upperTx{}, nil
}
func (c *upperConn) Ping(context.Context) error               { c.pinged = true; return nil }
func (c *upperConn) ResetSession(context.Context) error       { c.reset = true; return nil }
func (c *upperConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *upperConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &upperRows{cols: []string{"ID", "NAME"}}, nil
}
func (c *upperConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}

func (r *upperRows) Columns() []string { return r.cols }
func (r *upperRows) Close() error      { return nil }
func (r *upperRows) Next(dest []driver.Value) error {
	if r.n >= 1 {
		return io.EOF
	}
	r.n++
	dest[0], dest[1] = int64(1), "a"
	return nil
}
func (r *upperRows) HasNextResultSet() bool                { return false }
func (r *upperRows) NextResultSet() error                  { return nil }
func (r *upperRows) ColumnTypeDatabaseTypeName(int) string { return "BIGINT" }

// upperDialector 把 upperDriver 接进 GORM 的最小方言，标识符用双引号包住原样输出。
// savePoint 非空时同时实现保存点接口。
type upperDialector struct {
	driverName string
}

func (d upperDialector) Name() string { return "upper" }

// upperDialectorSP 在 upperDialector 之上多一个保存点能力
type upperDialectorSP struct {
	upperDialector
	savepoint func(name string) error
}

func (d upperDialectorSP) SavePoint(_ *gorm.DB, name string) error {
	return d.savepoint(name)
}
func (d upperDialectorSP) RollbackTo(_ *gorm.DB, name string) error {
	return d.savepoint(name)
}
func (d upperDialector) Initialize(db *gorm.DB) error {
	pool, err := sql.Open(d.driverName, "")
	if err != nil {
		return err
	}
	db.ConnPool = pool
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{
		CreateClauses: []string{"INSERT", "VALUES", "ON CONFLICT"},
		UpdateClauses: []string{"UPDATE", "SET", "WHERE", "ORDER BY", "LIMIT"},
		DeleteClauses: []string{"DELETE", "FROM", "WHERE", "ORDER BY "},
	})
	return nil
}
func (upperDialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "NULL"}
}
func (upperDialector) Migrator(*gorm.DB) gorm.Migrator { return nil }
func (upperDialector) DataTypeOf(*schema.Field) string { return "" }
func (upperDialector) BindVarTo(w clause.Writer, _ *gorm.Statement, _ interface{}) {
	_ = w.WriteByte('?')
}
func (upperDialector) QuoteTo(w clause.Writer, str string) {
	_, _ = w.WriteString(`"` + str + `"`)
}
func (upperDialector) Explain(query string, vars ...interface{}) string { return query }

func init() { sql.Register("upper", upperDriver{}) }

// openUpperGormWith 用适配层包住给定方言并打开 GORM 连接。
func openUpperGormWith(t *testing.T, inner gorm.Dialector) *gorm.DB {
	t.Helper()
	return openUpperGormAutoWith(t, inner, nil)
}

// openUpperGormAutoWith 用探测式适配层包住给定方言并打开 GORM 连接；detect 为
// nil 时等价于恒转大写。
func openUpperGormAutoWith(t *testing.T, inner gorm.Dialector, detect func(gorm.ConnPool) (bool, error)) *gorm.DB {
	t.Helper()
	name, err := LowercaseLabels("upper-wrapped", "upper", "")
	require.NoError(t, err)
	switch d := inner.(type) {
	case upperDialector:
		d.driverName = name
		inner = d
	case upperDialectorSP:
		d.driverName = name
		inner = d
	}
	db, err := gorm.Open(UpperQuoteAuto(inner, detect), &gorm.Config{DisableAutomaticPing: true})
	require.NoError(t, err)
	return db
}

func openUpperGorm(t *testing.T) *gorm.DB {
	t.Helper()
	_, err := LowercaseLabels("upper-wrapped", "upper", "")
	require.NoError(t, err)
	again, err := LowercaseLabels("upper-wrapped", "upper", "")
	require.NoError(t, err)
	assert.Equal(t, "upper-wrapped", again, "同名重复调用只注册一次")
	return openUpperGormWith(t, upperDialector{})
}

func TestUpperQuote_RestoresQuotedSelectNames(t *testing.T) {
	// gen 的 Select 产物：列名已被方言渲染成带引号的大写名
	selected := func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&upperRow{}).Where("id = ?", 1).
			Select(`"UPPER_ROWS"."NAME"`, `"UPPER_ROWS"."AGE"`).
			Updates(&upperRow{Name: "b", Age: 2, Note: "c"})
	}
	omitted := func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&upperRow{}).Where("id = ?", 1).
			Omit(`"UPPER_ROWS"."NOTE"`).
			Updates(&upperRow{Name: "b", Age: 2, Note: "c"})
	}

	bare, err := gorm.Open(upperDialector{driverName: "upper"}, &gorm.Config{DisableAutomaticPing: true})
	require.NoError(t, err)
	assert.NotContains(t, bare.ToSQL(selected), `"NAME"=?`, "不还原时 GORM 回查不到大写列名，选中的列被丢掉")
	assert.Contains(t, bare.ToSQL(omitted), `"note"=?`, "不还原时 Omit 不生效")

	db := openUpperGorm(t)
	assert.Equal(t, `UPDATE "UPPER_ROWS" SET "NAME"=?,"AGE"=? WHERE id = ?`, db.ToSQL(selected))
	assert.Equal(t, `UPDATE "UPPER_ROWS" SET "NAME"=?,"AGE"=? WHERE id = ?`, db.ToSQL(omitted))
}

func TestUpperQuoteAuto_PlainWhenInsensitive(t *testing.T) {
	bare, err := gorm.Open(upperDialector{driverName: "upper"}, &gorm.Config{DisableAutomaticPing: true})
	require.NoError(t, err)
	db := openUpperGormAutoWith(t, upperDialector{}, func(gorm.ConnPool) (bool, error) { return false, nil })
	query := func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&upperRow{}).Where("id = ?", 1).
			Select(`"UPPER_ROWS"."NAME"`).Updates(&upperRow{Name: "b", Age: 2, Note: "c"})
	}
	assert.Equal(t, bare.ToSQL(query), db.ToSQL(query), "不敏感实例上包装完全透传，行为就是原生方言")
}

func TestUpperQuoteAuto_UpperWhenSensitive(t *testing.T) {
	db := openUpperGormAutoWith(t, upperDialector{}, func(gorm.ConnPool) (bool, error) { return true, nil })
	var sb strings.Builder
	db.Dialector.QuoteTo(&sb, "wf_task")
	assert.Equal(t, `"WF_TASK"`, sb.String())
	assert.Contains(t, db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		return tx.Model(&upperRow{}).Where("id = ?", 1).
			Select(`"UPPER_ROWS"."NAME"`).Updates(&upperRow{Name: "b", Age: 2, Note: "c"})
	}), `"NAME"=?`, "敏感实例上列名还原钩子生效")
}

func TestUpperQuoteAuto_DetectFailure(t *testing.T) {
	_, err := gorm.Open(UpperQuoteAuto(upperDialector{driverName: "upper"},
		func(gorm.ConnPool) (bool, error) { return false, errors.New("boom") }), &gorm.Config{DisableAutomaticPing: true})
	assert.ErrorContains(t, err, "detect identifier case sensitivity")
}

func TestLowercaseLabels_GormReadsUpperCaseLabels(t *testing.T) {
	db := openUpperGorm(t)

	var got struct {
		ID   int64  `gorm:"column:id"`
		Name string `gorm:"column:name"`
	}
	require.NoError(t, db.Table("t").Select("id", "name").Where("id = ?", 1).Scan(&got).Error)
	assert.Equal(t, int64(1), got.ID)
	assert.Equal(t, "a", got.Name, "大写结果列名对上了小写字段")

	assert.Equal(t, `SELECT id,name FROM "T" WHERE id = ?`, db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		return tx.Table("t").Select("id", "name").Where("id = ?", 1).Find(&[]map[string]interface{}{})
	}), "GORM 加引号的表名按大写发出")

	pool, err := db.DB()
	require.NoError(t, err)

	upperLast.Lock()
	conn := upperLast.conn
	upperLast.Unlock()
	require.NotNil(t, conn)
	require.NoError(t, pool.Ping())
	assert.True(t, conn.pinged, "Ping 转到了底层")

	// 回池的连接在下次取用时才会 ResetSession
	require.NoError(t, db.Table("t").Select("id", "name").Scan(&got).Error)
	assert.True(t, conn.reset, "连接复用时的 ResetSession 转到了底层")

	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		return tx.Table("t").Select("id", "name").Scan(&got).Error
	}))
	assert.True(t, conn.beganTx, "BeginTx 转到了底层")
}

func TestLowercaseLabels_RowsKeepColumnType(t *testing.T) {
	name, err := LowercaseLabels("upper-wrapped", "upper", "")
	require.NoError(t, err)
	sdb, err := sql.Open(name, "")
	require.NoError(t, err)
	defer sdb.Close()

	rows, err := sdb.Query("SELECT id, name FROM t")
	require.NoError(t, err)
	defer rows.Close()
	assert.Equal(t, []string{"id", "name"}, colsOf(rows))
	types, err := rows.ColumnTypes()
	require.NoError(t, err)
	assert.Equal(t, "BIGINT", types[0].DatabaseTypeName(), "列类型元数据照转")
}

func colsOf(rows *sql.Rows) []string {
	cols, _ := rows.Columns()
	return cols
}
