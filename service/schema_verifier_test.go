package service

import (
	"context"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/internal/testdb"
)

func TestSchemaVerifier_SQLiteSkipped(t *testing.T) {
	db := testdb.Open(t, ":memory:", &gorm.Config{})
	v := NewSchemaVerifier(db)
	require.NotNil(t, v)
	require.NoError(t, v.Verify(context.Background()))
	require.Empty(t, PreviewSchemaIssues(context.Background(), db))
}

func TestSchemaVerifier_NilDB(t *testing.T) {
	require.NoError(t, NewSchemaVerifier(nil).Verify(context.Background()))
}

func TestSchemaRequiredColumns_AlignModel(t *testing.T) {
	require.NotContains(t, schemaRequiredColumns["wf_task"], "prev_assignee", "prev_assignee 仅存在于 wf_hi_task，不能列为 wf_task 必需列")
	require.Contains(t, schemaRequiredColumns["wf_hi_task"], "prev_assignee")
}

func TestEvaluateRequiredSchemaColumns(t *testing.T) {
	expected := map[string][]string{
		"wf_task":    {"id", "ended_at"},
		"wf_hi_task": {"id", "prev_assignee"},
	}
	probes := []schemaColumnProbe{
		{Table: "WF_TASK", Column: "ID"},
		{Table: "wf_task", Column: "ended_at"},
		{Table: "wf_hi_task", Column: "id"},
	}
	missing := evaluateRequiredSchemaColumns(expected, probes)
	require.Equal(t, []string{"wf_hi_task.prev_assignee"}, missing)

	// 表完全缺失时该表所有关键列都进 missing（advisory）
	missing = evaluateRequiredSchemaColumns(expected, nil)
	require.Equal(t, []string{"wf_hi_task.id", "wf_hi_task.prev_assignee", "wf_task.ended_at", "wf_task.id"}, missing)
}

// renamedDialector 将 sqlite 方言对外报告为 postgres/mysql，用于验证
// information_schema 探测/精度守卫路径（sqlite 不支持 information_schema，
// 测试用 ATTACH 模拟）。
type renamedDialector struct {
	gorm.Dialector
	name string
}

func (d renamedDialector) Name() string { return d.name }

func openSimulatedInfoSchemaDB(t *testing.T, name string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(renamedDialector{Dialector: sqlite.Open(":memory:"), name: name},
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Exec(`ATTACH DATABASE ':memory:' AS information_schema`).Error)
	require.NoError(t, db.Exec(`CREATE TABLE information_schema.columns (
		table_schema TEXT DEFAULT 'public', table_name TEXT, column_name TEXT, datetime_precision INTEGER)`).Error)
	return db
}

func TestSchemaVerifier_PrecisionErrorAndRequiredColumns(t *testing.T) {
	db := openSimulatedInfoSchemaDB(t, "postgres")

	// 写入全部关键列（精度 3）与时间精度守卫列（含 updated_at 等非必需列）
	inserted := map[string]bool{}
	insert := func(table, col string, precision int) {
		key := table + "." + col
		if inserted[key] {
			return
		}
		inserted[key] = true
		require.NoError(t, db.Exec(`INSERT INTO information_schema.columns (table_name, column_name, datetime_precision) VALUES (?,?,?)`,
			table, col, precision).Error)
	}
	for table, cols := range schemaRequiredColumns {
		for _, col := range cols {
			insert(table, col, 3)
		}
	}
	for table, cols := range schemaTimePrecisionTargets {
		for _, col := range cols {
			insert(table, col, 3)
		}
	}

	v := NewSchemaVerifier(db)
	require.NoError(t, v.Verify(context.Background()))
	require.Empty(t, PreviewSchemaIssues(context.Background(), db))

	// 关键列缺失：Verify 只告警不阻断，Preview 可列出
	require.NoError(t, db.Exec(`DELETE FROM information_schema.columns WHERE table_name='wf_task_comment' AND column_name='attachments'`).Error)
	require.NoError(t, v.Verify(context.Background()))
	require.Equal(t, []string{"wf_task_comment.attachments"}, PreviewSchemaIssues(context.Background(), db))

	// 时间列精度低于毫秒：Verify 返回错误（复用 SchemaPrecisionGuard）
	require.NoError(t, db.Exec(`UPDATE information_schema.columns SET datetime_precision=0 WHERE table_name='wf_task' AND column_name='ended_at'`).Error)
	err := v.Verify(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "wf_task.ended_at(0)")
}
