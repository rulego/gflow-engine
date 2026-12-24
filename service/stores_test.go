package service

import (
	"testing"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// spyTaskStore 内置任务存储的替身：只用来确认注入的对象原样到达服务。
type spyTaskStore struct {
	TaskStore
}

func openStoresTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db := testdb.Open(t, "file:stores_test?mode=memory&cache=shared&_busy_timeout=30000", &gorm.Config{})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	return db
}

func TestStores_NilFieldsFallbackToBuiltin(t *testing.T) {
	q := query.Use(openStoresTestDB(t))
	var st *Stores

	assert.IsType(t, &dao.TaskDAO{}, st.tasks(q))
	assert.IsType(t, &dao.HiTaskDAO{}, st.hiTasks(q))
	assert.IsType(t, &dao.InstanceDAO{}, st.instances(q))
	assert.IsType(t, &dao.HiInstanceDAO{}, st.hiInstances(q))
	assert.IsType(t, &dao.ProcessDAO{}, st.processes(q))
	assert.IsType(t, &dao.TaskAssigneeDAO{}, st.taskAssignees(q))
	assert.IsType(t, &dao.TaskCommentDAO{}, st.taskComments(q))
}

func TestStores_InjectedIntoServices(t *testing.T) {
	db := openStoresTestDB(t)
	spy := &spyTaskStore{TaskStore: dao.NewTaskDAOWithQuery(query.Use(db))}
	eng, err := NewWorkflowEngineBuilder().SetName("stores-test").SetStores(&Stores{Tasks: spy}).Build()
	require.NoError(t, err)

	impl := eng.(*WorkflowEngineImpl)
	impl.query = query.Use(db)
	require.NoError(t, impl.initServices())

	ts := impl.taskService.(*TaskServiceImpl)
	assert.Same(t, spy, ts.taskDAO)
	assert.IsType(t, &dao.HiTaskDAO{}, ts.hiTaskDAO, "未注入的字段回落内置 DAO")
}
