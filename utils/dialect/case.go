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

package dialect

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"sync"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// 标识符大小写适配。
//
// 有的库建表脚本的标识符不加引号，入库成大写，原生 SQL 里不加引号的标识符也被数据库
// 折成大写，两者天然对得上；对不上的只有两处：GORM 加引号的小写名、查询返回的大写列名。
// 适配在两层各转一次，业务代码无感，大小写敏感与不敏感的实例走同一条路径：
//   - UpperQuote：方言层，引号内的标识符按大写发出；
//   - LowercaseLabels：驱动层，结果列名转小写。
//
// 底层方言不支持的可选接口一律退回 database/sql 的默认路径，包装层自己不实现业务。

// UpperQuote 包装方言，GORM 加引号的标识符一律按大写发出。
func UpperQuote(inner gorm.Dialector) gorm.Dialector {
	return &upperQuote{Dialector: inner, upper: true}
}

// UpperQuoteAuto 包装方言：detect 返回库是否区分标识符大小写。区分时与 UpperQuote
// 相同；不区分时整个包装原样透传——不敏感的库本来就不需要适配。detect 在底层
// 方言初始化后经连接池探测一次，探测失败按建连失败处理；传 nil 等价于 UpperQuote。
func UpperQuoteAuto(inner gorm.Dialector, detect func(gorm.ConnPool) (bool, error)) gorm.Dialector {
	return &upperQuote{Dialector: inner, detect: detect}
}

// upperQuote 引号内标识符转大写的方言包装。只嵌 gorm.Dialector 接口，接口之外
// 的可选能力（保存点）不会跟着带出来，须显式转发，否则 GORM 开嵌套事务时
// 认定方言不支持。
type upperQuote struct {
	gorm.Dialector
	detect func(gorm.ConnPool) (bool, error)
	upper  bool
}

func (d *upperQuote) QuoteTo(writer clause.Writer, str string) {
	if d.upper {
		str = strings.ToUpper(str)
	}
	d.Dialector.QuoteTo(writer, str)
}

// Initialize 先交给底层方言初始化；库区分标识符大小写时再挂上列名还原钩子。
func (d *upperQuote) Initialize(db *gorm.DB) error {
	if err := d.Dialector.Initialize(db); err != nil {
		return err
	}
	if d.detect == nil {
		d.upper = true
	} else {
		sensitive, err := d.detect(db.ConnPool)
		if err != nil {
			return fmt.Errorf("detect identifier case sensitivity: %w", err)
		}
		if !sensitive {
			return nil
		}
		d.upper = true
	}
	return d.registerRestore(db)
}

func (d *upperQuote) registerRestore(db *gorm.DB) error {
	if err := db.Callback().Create().Before("gorm:create").Register(restoreHook, restoreColumnNames); err != nil {
		return err
	}
	return db.Callback().Update().Before("gorm:update").Register(restoreHook, restoreColumnNames)
}

const restoreHook = "gflow:restore-column-names"

// restoreColumnNames 把 Select、Omit 里带引号的列名还原成模型列名。gen 的 Select 先用
// 方言把列名渲染成带引号的字符串再交给 GORM，GORM 拿它回查模型字段决定写哪些列；
// 标识符转成大写后回查不到，被选中的列会整批丢掉。
func restoreColumnNames(db *gorm.DB) {
	stmt := db.Statement
	if stmt.Schema == nil {
		return
	}
	for i, col := range stmt.Selects {
		stmt.Selects[i] = schemaColumnName(stmt.Schema, col)
	}
	for i, col := range stmt.Omits {
		stmt.Omits[i] = schemaColumnName(stmt.Schema, col)
	}
}

func schemaColumnName(s *schema.Schema, col string) string {
	if s.LookUpField(col) != nil {
		return col
	}
	name := col
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}
	if f := s.LookUpField(strings.ToLower(strings.Trim(name, `"`))); f != nil && f.DBName != "" {
		return f.DBName
	}
	return col
}

func (d upperQuote) SavePoint(tx *gorm.DB, name string) error {
	if s, ok := d.Dialector.(gorm.SavePointerDialectorInterface); ok {
		return s.SavePoint(tx, name)
	}
	return gorm.ErrUnsupportedDriver
}

func (d upperQuote) RollbackTo(tx *gorm.DB, name string) error {
	if s, ok := d.Dialector.(gorm.SavePointerDialectorInterface); ok {
		return s.RollbackTo(tx, name)
	}
	return gorm.ErrUnsupportedDriver
}

var (
	wrappedMu      sync.Mutex
	wrappedDrivers = map[string]bool{}
)

// LowercaseLabels 把 base 驱动包一层结果列名转小写，以 name 注册到 database/sql 并返回
// name；同一 name 只注册一次。调用方让方言用这个驱动名打开连接。
func LowercaseLabels(name, base, dsn string) (string, error) {
	wrappedMu.Lock()
	defer wrappedMu.Unlock()
	if wrappedDrivers[name] {
		return name, nil
	}
	// 打开一次只为拿到进程内已注册的 base 驱动实例，不建连接
	ref, err := sql.Open(base, dsn)
	if err != nil {
		return "", err
	}
	_ = ref.Close()
	sql.Register(name, &lowerLabelDriver{inner: ref.Driver()})
	wrappedDrivers[name] = true
	return name, nil
}

type lowerLabelDriver struct{ inner driver.Driver }

func (d *lowerLabelDriver) Open(name string) (driver.Conn, error) {
	c, err := d.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &lowerLabelConn{Conn: c}, nil
}

func (d *lowerLabelDriver) OpenConnector(name string) (driver.Connector, error) {
	if c, ok := d.inner.(driver.DriverContext); ok {
		inner, err := c.OpenConnector(name)
		if err != nil {
			return nil, err
		}
		return &lowerLabelConnector{connect: inner.Connect, driver: inner.Driver}, nil
	}
	// 底层没有 Connector：每次建连退回 Open
	return &lowerLabelConnector{
		connect: func(context.Context) (driver.Conn, error) { return d.Open(name) },
		driver:  func() driver.Driver { return d.inner },
	}, nil
}

type lowerLabelConnector struct {
	connect func(context.Context) (driver.Conn, error)
	driver  func() driver.Driver
}

func (c *lowerLabelConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.connect(ctx)
	if err != nil {
		return nil, err
	}
	return &lowerLabelConn{Conn: conn}, nil
}

func (c *lowerLabelConnector) Driver() driver.Driver { return c.driver() }

// lowerLabelConn 连接上的查询出口都换成返回 lowerLabelRows。
type lowerLabelConn struct{ driver.Conn }

func (c *lowerLabelConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	var (
		s   driver.Stmt
		err error
	)
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		s, err = p.PrepareContext(ctx, query)
	} else {
		s, err = c.Conn.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	return &lowerLabelStmt{Stmt: s}, nil
}

func (c *lowerLabelConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rows, err := q.QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return newLowerLabelRows(rows), nil
}

func (c *lowerLabelConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if e, ok := c.Conn.(driver.ExecerContext); ok {
		return e.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *lowerLabelConn) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := c.Conn.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (c *lowerLabelConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		return b.BeginTx(ctx, opts)
	}
	return c.Conn.Begin()
}

func (c *lowerLabelConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *lowerLabelConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

type lowerLabelStmt struct{ driver.Stmt }

func (s *lowerLabelStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := s.Stmt.(driver.StmtQueryContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	rows, err := q.QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	return newLowerLabelRows(rows), nil
}

func (s *lowerLabelStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if e, ok := s.Stmt.(driver.StmtExecContext); ok {
		return e.ExecContext(ctx, args)
	}
	return nil, driver.ErrSkip
}

func (s *lowerLabelStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if v, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return v.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// lowerLabelRows 列名只转一次小写，其余照转。
type lowerLabelRows struct {
	driver.Rows
	cols []string
}

func newLowerLabelRows(rows driver.Rows) *lowerLabelRows {
	src := rows.Columns()
	cols := make([]string, len(src))
	for i, c := range src {
		cols[i] = strings.ToLower(c)
	}
	return &lowerLabelRows{Rows: rows, cols: cols}
}

func (r *lowerLabelRows) Columns() []string { return r.cols }

func (r *lowerLabelRows) HasNextResultSet() bool {
	if n, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return n.HasNextResultSet()
	}
	return false
}

func (r *lowerLabelRows) NextResultSet() error {
	if n, ok := r.Rows.(driver.RowsNextResultSet); ok {
		return n.NextResultSet()
	}
	return nil
}

func (r *lowerLabelRows) ColumnTypeDatabaseTypeName(index int) string {
	if c, ok := r.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return c.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

func (r *lowerLabelRows) ColumnTypeLength(index int) (int64, bool) {
	if c, ok := r.Rows.(driver.RowsColumnTypeLength); ok {
		return c.ColumnTypeLength(index)
	}
	return 0, false
}

func (r *lowerLabelRows) ColumnTypeNullable(index int) (bool, bool) {
	if c, ok := r.Rows.(driver.RowsColumnTypeNullable); ok {
		return c.ColumnTypeNullable(index)
	}
	return false, false
}

func (r *lowerLabelRows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	if c, ok := r.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return c.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

func (r *lowerLabelRows) ColumnTypeScanType(index int) reflect.Type {
	if c, ok := r.Rows.(driver.RowsColumnTypeScanType); ok {
		return c.ColumnTypeScanType(index)
	}
	return reflect.TypeOf(new(interface{})).Elem()
}
