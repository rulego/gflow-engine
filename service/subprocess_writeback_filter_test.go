// 子流程回传按父 schema 剔除「仅审批人填写」字段：子实例变量经继承与回传
// 不得覆盖父实例。
package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/query"
)

func newWritebackFilterDB(t *testing.T) (*gorm.DB, *query.Query) {
	t.Helper()
	db := testdb.Open(t, "file:subprocess_writeback_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	testdb.CreateTables(t, db, []string{
		`CREATE TABLE IF NOT EXISTS wf_process (
			id TEXT PRIMARY KEY, process_key TEXT NOT NULL, name TEXT NOT NULL,
			version INTEGER NOT NULL DEFAULT 1, category TEXT, description TEXT,
			definition_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
			publish_time DATETIME, tenant_id TEXT NOT NULL, created_by TEXT,
			created_at DATETIME, updated_by TEXT, updated_at DATETIME, ext TEXT,
			process_type TEXT, icon TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS wf_instance (
			id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT,
			name TEXT NOT NULL, status TEXT NOT NULL, variables TEXT,
			current_activity TEXT, priority INTEGER NOT NULL DEFAULT 50,
			parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_by TEXT, updated_at DATETIME, end_reason TEXT, duration INTEGER,
			ended_at DATETIME, start_user_id TEXT NOT NULL,
			UNIQUE (tenant_id, business_key)
		)`}...)
	require.NoError(t, db.Exec("DELETE FROM wf_process").Error)
	require.NoError(t, db.Exec("DELETE FROM wf_instance").Error)
	return db, query.Use(db)
}

func seedWritebackInstance(t *testing.T, db *gorm.DB, id, processID string, parentID *string) {
	t.Helper()
	require.NoError(t, db.Exec(
		`INSERT INTO wf_instance (id, process_id, name, status, tenant_id, created_by, start_user_id, parent_id)
		 VALUES (?, ?, ?, 'running', 't1', 'u1', 'u1', ?)`,
		id, processID, "实例"+id, parentID).Error)
}

func seedWritebackProcess(t *testing.T, db *gorm.DB, id, key, name, definitionJSON string) {
	t.Helper()
	require.NoError(t, db.Exec(
		`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, created_at)
		 VALUES (?, ?, ?, 1, ?, 'active', 't1', 'sys', CURRENT_TIMESTAMP)`,
		id, key, name, definitionJSON).Error)
}

// 直属父定义带仅审批人字段：回传命中键剔除、其余键保留；父链断裂时原样放行。
func TestFilterParentApproverOnlyForWriteback(t *testing.T) {
	db, q := newWritebackFilterDB(t)
	rootDef := approverOnlyChain(t, nil) // review/secret/auditItems/nested 为仅审批人
	seedWritebackProcess(t, db, rootDef.ID, rootDef.ProcessKey, "审批流程", rootDef.DefinitionJSON)
	var nilParent *string
	seedWritebackInstance(t, db, "inst-root", rootDef.ID, nilParent)

	s := &RuntimeServiceImpl{
		instanceDAO: dao.NewInstanceDAOWithQuery(q),
		processDAO:  dao.NewProcessDAOWithQuery(q),
	}
	merged := map[string]interface{}{
		"reason":     "出差",
		"review":     "hack",
		"secret":     "hack-secret",
		"nested":     "hack",
		"auditItems": []interface{}{map[string]interface{}{"a": "hack"}},
		"items": []interface{}{
			map[string]interface{}{"name": "交通", "auditNote": "hack"},
			map[string]interface{}{"name": "住宿"},
		},
		"extra": "keep",
	}
	out := s.filterParentApproverOnlyForWriteback(context.Background(), "inst-root", merged)
	require.NotContains(t, out, "review")
	require.NotContains(t, out, "secret")
	require.NotContains(t, out, "nested")
	require.NotContains(t, out, "auditItems")
	require.Equal(t, "出差", out["reason"])
	require.Equal(t, "keep", out["extra"])
	require.Equal(t, []interface{}{
		map[string]interface{}{"name": "交通"},
		map[string]interface{}{"name": "住宿"},
	}, out["items"])

	// 父实例不存在（读取失败）：原样放行，不阻断回传
	outGhost := s.filterParentApproverOnlyForWriteback(context.Background(), "inst-ghost", merged)
	require.Equal(t, merged, outGhost)
}

// 多级子链：中间层定义无仅审批人规则，顶层定义有——沿父链上溯到顶层完成过滤。
func TestFilterParentApproverOnlyForWriteback_DeepChain(t *testing.T) {
	db, q := newWritebackFilterDB(t)
	rootDef := approverOnlyChain(t, nil)
	midDefJSON := `{"ruleChain":{"id":"p-mid","metadata":{"firstNodeIndex":0,"nodes":[],"connections":[]}},"metadata":{"firstNodeIndex":0,"nodes":[],"connections":[]}}`
	seedWritebackProcess(t, db, "p-mid", "p-mid", "流程p-mid", midDefJSON)
	seedWritebackProcess(t, db, rootDef.ID, rootDef.ProcessKey, "审批流程", rootDef.DefinitionJSON)

	midParent := "inst-root"
	seedWritebackInstance(t, db, "inst-root", rootDef.ID, nil)
	seedWritebackInstance(t, db, "inst-mid", "p-mid", &midParent)

	s := &RuntimeServiceImpl{
		instanceDAO: dao.NewInstanceDAOWithQuery(q),
		processDAO:  dao.NewProcessDAOWithQuery(q),
	}
	out := s.filterParentApproverOnlyForWriteback(context.Background(), "inst-mid",
		map[string]interface{}{"review": "hack", "reason": "keep"})
	require.NotContains(t, out, "review", "中间层无规则也须上溯到顶层过滤")
	require.Equal(t, "keep", out["reason"])
}
