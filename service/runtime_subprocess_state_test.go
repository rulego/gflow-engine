package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func subStateVarsJSON(t *testing.T, m map[string]interface{}) *string {
	t.Helper()
	b, err := json.Marshal(m)
	require.NoError(t, err)
	s := string(b)
	return &s
}

// 归属判定：有保留键按节点ID区分；没有保留键的存量子实例按子流程定义匹配。
func TestSubProcessChildBelongsToNode(t *testing.T) {
	keyedN1 := &model.WfInstance{ProcessID: "child-def",
		Variables: subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: "n1", "amount": 1})}
	keyedN2 := &model.WfInstance{ProcessID: "child-def",
		Variables: subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: "n2"})}
	legacy := &model.WfInstance{ProcessID: "child-def",
		Variables: subStateVarsJSON(t, map[string]interface{}{"amount": 1})}
	legacyNoVars := &model.WfInstance{ProcessID: "child-def"}
	corrupt := "not json"
	legacyCorrupt := &model.WfInstance{ProcessID: "child-def", Variables: &corrupt}

	// 同一条子链被两个节点引用：按节点ID区分，互不串味
	require.True(t, subProcessChildBelongsToNode(keyedN1, "n1", "child-def"))
	require.False(t, subProcessChildBelongsToNode(keyedN1, "n2", "child-def"))
	require.True(t, subProcessChildBelongsToNode(keyedN2, "n2", "child-def"))
	require.False(t, subProcessChildBelongsToNode(keyedN2, "n1", "child-def"))
	require.False(t, subProcessChildBelongsToNode(keyedN1, "", "child-def"), "节点ID为空不得匹配带键子实例")

	// 存量子实例：无保留键，按子流程定义匹配
	for _, c := range []*model.WfInstance{legacy, legacyNoVars, legacyCorrupt} {
		require.True(t, subProcessChildBelongsToNode(c, "n1", "child-def"))
		require.False(t, subProcessChildBelongsToNode(c, "n1", "other-def"))
	}

	require.False(t, subProcessChildBelongsToNode(nil, "n1", "child-def"))
}

// 父节点解析顺序：进程内映射 → 子实例保留键（跨副本、重启后映射丢失时的持久化路径）。
func TestResolveSubProcessParentNode(t *testing.T) {
	s := &RuntimeServiceImpl{}
	s.subProcessParentNodes.Store("child-1", "n_map")
	child := &model.WfInstance{ProcessID: "child-def",
		Variables: subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: "n_key"})}

	node, ok := s.resolveSubProcessParentNode(context.Background(), "child-1", child)
	require.True(t, ok)
	require.Equal(t, "n_map", node, "本副本启动的子实例走进程内映射")

	// 映射一次性消费，第二次走保留键（模拟另一副本 / 重启后处理同一个子实例）
	node, ok = s.resolveSubProcessParentNode(context.Background(), "child-1", child)
	require.True(t, ok)
	require.Equal(t, "n_key", node)

	// 无映射、无保留键、无父实例：不落库推导，直接判失败
	keyless := &model.WfInstance{ProcessID: "child-def", Variables: subStateVarsJSON(t, map[string]interface{}{})}
	_, ok = s.resolveSubProcessParentNode(context.Background(), "child-2", keyless)
	require.False(t, ok)
}

// 保留键禁写：经变量 API 改写会让父流程的子流程节点认错（或认不出）自己的子实例。
func TestSubProcessParentNodeKeyIsReserved(t *testing.T) {
	require.True(t, isReservedInstanceVariableKey(constants.VarsSubProcessParentNode))
}

// 状态查询按节点归属过滤，真实 DAO 上验证：活跃子实例只被自己归属的节点看到「在跑」，
// 归档子实例只被自己归属的节点看到「已完成 / 已终止」；存量无键子实例对所有指向该
// 子流程定义的节点可见。
func TestSubProcessChildState_ScopedByNode(t *testing.T) {
	db := testdb.Open(t, "file:substate_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	instanceDDL := `CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`
	testdb.CreateTables(t, db,
		fmt.Sprintf(instanceDDL, "wf_instance"),
		fmt.Sprintf(instanceDDL, "wf_hi_instance"))
	q := query.Use(db)
	s := &RuntimeServiceImpl{instanceDAO: dao.NewInstanceDAOWithQuery(q), hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q)}

	insert := func(table, id, proc, status string, vars map[string]interface{}) {
		t.Helper()
		v := subStateVarsJSON(t, vars)
		require.NoError(t, db.Exec(fmt.Sprintf(
			"INSERT INTO %s (id, process_id, name, status, variables, parent_id, tenant_id, created_by) VALUES (?, ?, 'n', ?, ?, 'parent-1', 't', 'u')", table),
			id, proc, status, *v).Error)
	}
	const active = string(enums.InstanceStatusActive)
	insert("wf_instance", "live-n2", "child-def", active, map[string]interface{}{constants.VarsSubProcessParentNode: "n2"})
	insert("wf_hi_instance", "done-n1", "child-def", string(enums.InstanceStatusCompleted),
		map[string]interface{}{constants.VarsSubProcessParentNode: "n1"})
	insert("wf_hi_instance", "term-n3", "child-def", string(enums.InstanceStatusTerminated),
		map[string]interface{}{constants.VarsSubProcessParentNode: "n3"})
	insert("wf_hi_instance", "legacy-other", "other-def", string(enums.InstanceStatusCompleted), map[string]interface{}{})

	ctx := context.Background()
	activeN1, completedN1, err := s.SubProcessChildState(ctx, "parent-1", "n1", "child-def")
	require.NoError(t, err)
	require.False(t, activeN1, "n2 的在跑子实例不得让 n1 误判为在跑")
	require.True(t, completedN1, "n1 自己的已完成子实例")

	activeN2, completedN2, err := s.SubProcessChildState(ctx, "parent-1", "n2", "child-def")
	require.NoError(t, err)
	require.True(t, activeN2, "n2 自己的在跑子实例")
	require.False(t, completedN2, "n1 的归档子实例不得让 n2 误判为已完成")

	terminatedN1, err := s.SubProcessChildTerminated(ctx, "parent-1", "n1", "child-def")
	require.NoError(t, err)
	require.False(t, terminatedN1, "n3 的已终止子实例不得让 n1 走 Failure 边")
	terminatedN3, err := s.SubProcessChildTerminated(ctx, "parent-1", "n3", "child-def")
	require.NoError(t, err)
	require.True(t, terminatedN3)

	// 存量无键子实例：按子流程定义匹配
	_, completedOther, err := s.SubProcessChildState(ctx, "parent-1", "nX", "other-def")
	require.NoError(t, err)
	require.True(t, completedOther)

	// 没有任何子实例：既不在跑也未完成 → 节点会启动新子实例
	activeN9, completedN9, err := s.SubProcessChildState(ctx, "parent-1", "n9", "child-def")
	require.NoError(t, err)
	require.False(t, activeN9)
	require.False(t, completedN9)
}

// 存量无键子实例 × 子流程重部署：父实例停在 subProcess 节点期间子流程发布新版本
// （新 defID），父节点重入时 defID 精确匹配失效——必须按子链 key 认回自己的孩子，
// 否则重复启动一条子流程（副作用执行两遍）/ 丢失 terminated 判定。
// 带键子实例不受影响：只认节点ID，其他节点不得借 key 认领。
func TestSubProcessChildState_LegacyChildSurvivesRedeploy(t *testing.T) {
	db := testdb.Open(t, "file:substate_redeploy_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	instanceDDL := `CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`
	testdb.CreateTables(t, db,
		fmt.Sprintf(instanceDDL, "wf_instance"),
		fmt.Sprintf(instanceDDL, "wf_hi_instance"),
		`CREATE TABLE IF NOT EXISTS wf_process (
			id TEXT PRIMARY KEY, process_key TEXT NOT NULL, name TEXT NOT NULL,
			version INTEGER NOT NULL DEFAULT 1, category TEXT, description TEXT,
			definition_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
			publish_time DATETIME, tenant_id TEXT NOT NULL, created_by TEXT,
			created_at DATETIME, updated_by TEXT, updated_at DATETIME, ext TEXT,
			process_type TEXT, icon TEXT)`)
	q := query.Use(db)
	s := &RuntimeServiceImpl{
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
		processDAO:    dao.NewProcessDAOWithQuery(q),
	}

	// 子流程两代定义同 key：旧版 retired、新版 active（重部署后的现场）
	seedProcessRow(t, db, "child-v1", "child", 1, string(enums.ProcessStatusRetired))
	seedProcessRow(t, db, "child-v2", "child", 2, string(enums.ProcessStatusActive))

	insert := func(table, id, proc, status string, vars map[string]interface{}) {
		t.Helper()
		v := subStateVarsJSON(t, vars)
		require.NoError(t, db.Exec(fmt.Sprintf(
			"INSERT INTO %s (id, process_id, name, status, variables, parent_id, tenant_id, created_by) VALUES (?, ?, 'n', ?, ?, 'parent-1', 't', 'u')", table),
			id, proc, status, *v).Error)
	}
	const active = string(enums.InstanceStatusActive)
	// 存量无键子实例挂在旧版本 defID 上
	insert("wf_hi_instance", "legacy-done", "child-v1", string(enums.InstanceStatusCompleted), map[string]interface{}{})
	insert("wf_hi_instance", "legacy-term", "child-v1", string(enums.InstanceStatusTerminated), map[string]interface{}{})
	// 另一节点的带键子实例挂在新版本 defID 上
	insert("wf_instance", "keyed-n2", "child-v2", active,
		map[string]interface{}{constants.VarsSubProcessParentNode: "n2"})

	ctx := context.Background()
	// 以新版本 defID 查询：旧版本存量完成子实例必须被认出，否则节点会重复启动子流程
	a, c, err := s.SubProcessChildState(ctx, "parent-1", "n1", "child-v2")
	require.NoError(t, err)
	require.False(t, a)
	require.True(t, c, "旧版本存量完成子实例按子链 key 认回")
	// 旧版本存量终止子实例必须被认出，否则本该走 Failure 边的节点重新起子
	terminated, err := s.SubProcessChildTerminated(ctx, "parent-1", "n1", "child-v2")
	require.NoError(t, err)
	require.True(t, terminated, "旧版本存量终止子实例按子链 key 认回")

	// 带键子实例只认节点ID：n1 不得借 key 认领 n2 的在跑子实例
	a2, _, err := s.SubProcessChildState(ctx, "parent-1", "n1", "child-v2")
	require.NoError(t, err)
	require.False(t, a2, "n2 的带键子实例不得被 n1 借 key 认领")
	a3, _, err := s.SubProcessChildState(ctx, "parent-1", "n2", "child-v2")
	require.NoError(t, err)
	require.True(t, a3, "n2 自己的带键子实例正常认领")

	// 子链完全不同的定义：key 匹配不得误命中
	seedProcessRow(t, db, "sibling-v1", "sibling", 1, string(enums.ProcessStatusActive))
	insert("wf_hi_instance", "sibling-done", "sibling-v1", string(enums.InstanceStatusCompleted), map[string]interface{}{})
	_, c4, err := s.SubProcessChildState(ctx, "parent-1", "n1", "child-v2")
	require.NoError(t, err)
	require.True(t, c4, "sibling 的完成子实例不得影响 child 链判定（key 不同）")
	_, c5, err := s.SubProcessChildState(ctx, "parent-1", "nX", "sibling-v1")
	require.NoError(t, err)
	require.True(t, c5, "sibling 链自己的存量完成子实例照常匹配")
}

// 作废的子实例不参与节点状态：既不算已完成，也不算被终止，节点重入时重新启动子流程。
func TestSubProcessChildState_IgnoresVoidedChildren(t *testing.T) {
	db := testdb.Open(t, "file:substate_void_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	instanceDDL := `CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`
	testdb.CreateTables(t, db, fmt.Sprintf(instanceDDL, "wf_instance"), fmt.Sprintf(instanceDDL, "wf_hi_instance"))
	q := query.Use(db)
	s := &RuntimeServiceImpl{instanceDAO: dao.NewInstanceDAOWithQuery(q), hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q)}

	keyedN1 := subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: "n1"})
	insert := func(id, status, endReason string) {
		t.Helper()
		require.NoError(t, db.Exec(
			"INSERT INTO wf_hi_instance (id, process_id, name, status, variables, parent_id, tenant_id, created_by, end_reason) VALUES (?, 'child-def', 'n', ?, ?, 'parent-1', 't', 'u', ?)",
			id, status, *keyedN1, endReason).Error)
	}
	const void = constants.EndReasonPrefixReturnedVoid + "：父流程退回重审"
	insert("void-done", string(enums.InstanceStatusCompleted), void)
	insert("void-term", string(enums.InstanceStatusTerminated), void+"：审批拒绝：超限")

	ctx := context.Background()
	active, completed, err := s.SubProcessChildState(ctx, "parent-1", "n1", "child-def")
	require.NoError(t, err)
	require.False(t, active)
	require.False(t, completed, "作废的已完成子实例不得让节点重入时跳过子流程")
	terminated, err := s.SubProcessChildTerminated(ctx, "parent-1", "n1", "child-def")
	require.NoError(t, err)
	require.False(t, terminated, "作废的已终止子实例不得让节点重入时走失败边")
}

func seedVoidProcess(t *testing.T, q *query.Query, id, key, def string) {
	t.Helper()
	require.NoError(t, q.WfProcess.Create(&model.WfProcess{
		ID: id, ProcessKey: key, Name: "流程" + key, Status: string(enums.ProcessStatusActive),
		DefinitionJSON: def, TenantID: "t1", CreatedBy: "system",
	}))
}

// 作废子实例：运行中的终止归档（孙实例级联终止，任务与实例同带作废标记），已归档的
// 改写结束原因并保留原值；其它节点的子实例不受影响；节点的状态查询不认这些子实例。
func TestVoidSubProcessChildren(t *testing.T) {
	q := secFixDB(t)
	seedVoidProcess(t, q, "parent-def", "parent_chain", `{"metadata":{"nodes":[
		{"id":"sub_a","type":"subProcess","configuration":{"targetId":"child_chain"}},
		{"id":"sub_b","type":"subProcess","configuration":{"targetId":"other_chain"}}]}}`)
	seedVoidProcess(t, q, "child-def", "child_chain", `{"ruleChain":{"id":"child_chain"}}`)
	seedVoidProcess(t, q, "other-def", "other_chain", `{"ruleChain":{"id":"other_chain"}}`)

	var events []TaskEvent
	// 事件经派发器在独立 goroutine 里回调，收集须加锁
	var eventsMu sync.Mutex
	collect := func(evt TaskEvent) { eventsMu.Lock(); events = append(events, evt); eventsMu.Unlock() }
	snapshot := func() []TaskEvent {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return append([]TaskEvent(nil), events...)
	}
	s := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		processDAO:     dao.NewProcessDAOWithQuery(q),
		workflowEngine: &testEngineDouble{listener: func(_ context.Context, evt TaskEvent) { collect(evt) }},
	}
	s.subProcessTargets.Store("t1|child_chain", "child-def")
	s.subProcessTargets.Store("t1|other_chain", "other-def")
	s.subProcessParentNodes.Store("live-a", "sub_a")

	ctx := context.Background()
	now := time.Now()
	// instance 建实例行；nodeKey 非空时写归属父节点的保留键
	instance := func(id, proc, parentID, nodeKey string) {
		t.Helper()
		inst := &model.WfInstance{
			ID: id, ProcessID: proc, Name: "子流程", Status: string(enums.InstanceStatusActive),
			TenantID: "t1", CreatedBy: "starter", StartUserID: "starter", CreatedAt: now,
		}
		if parentID != "" {
			inst.ParentID = secFixStrPtr(parentID)
		}
		if nodeKey != "" {
			inst.Variables = subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: nodeKey})
		}
		require.NoError(t, q.WfInstance.Create(inst))
	}
	instance("parent-1", "parent-def", "", "")
	instance("live-a", "child-def", "parent-1", "sub_a")
	instance("grand-a", "child-def", "live-a", "")
	instance("live-b", "other-def", "parent-1", "sub_b")

	task := func(id, instID, status, assignee string) {
		t.Helper()
		row := &model.WfTask{
			ID: id, ProcessInstanceID: secFixStrPtr(instID), TaskDefKey: "c1", Name: "子流程审批", TaskType: constants.TaskTypeUserTask,
			Status: status, TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		}
		if assignee != "" {
			row.Assignee = secFixStrPtr(assignee)
		}
		require.NoError(t, q.WfTask.Create(row))
	}
	task("task-live", "live-a", string(enums.TaskStatusActive), "approver-x")
	task("task-done", "live-a", string(enums.TaskStatusCompleted), "approver-y")
	task("task-grand", "grand-a", string(enums.TaskStatusActive), "approver-z")

	archived := func(id, status, endReason, nodeKey string) {
		t.Helper()
		row := &model.WfHiInstance{
			ID: id, ProcessID: "child-def", Name: "子流程", Status: status, ParentID: secFixStrPtr("parent-1"),
			TenantID: "t1", CreatedBy: "starter", StartUserID: "starter", CreatedAt: now,
		}
		if endReason != "" {
			row.EndReason = secFixStrPtr(endReason)
		}
		if nodeKey != "" {
			row.Variables = subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: nodeKey})
		}
		require.NoError(t, q.WfHiInstance.Create(row))
	}
	archived("done-a", string(enums.InstanceStatusCompleted), "", "sub_a")
	archived("term-a", string(enums.InstanceStatusTerminated), "审批拒绝：合同不合规", "sub_a")
	archived("legacy-done", string(enums.InstanceStatusCompleted), "completed", "")

	require.NoError(t, s.VoidSubProcessChildren(ctx, "parent-1", "sub_a", SubProcessVoidReasonReturn))

	const void = constants.EndReasonPrefixReturnedVoid + "：" + SubProcessVoidReasonReturn
	hiOf := func(id string) *model.WfHiInstance {
		t.Helper()
		row, err := q.WfHiInstance.WithContext(ctx).Where(q.WfHiInstance.ID.Eq(id)).First()
		require.NoError(t, err)
		return row
	}
	liveOf := func(id string) *model.WfInstance {
		t.Helper()
		rows, err := q.WfInstance.WithContext(ctx).Where(q.WfInstance.ID.Eq(id)).Find()
		require.NoError(t, err)
		return rows[0]
	}
	countOf := func(table string, id string) int64 {
		t.Helper()
		var n int64
		require.NoError(t, q.RawDB().Table(table).Where("id = ?", id).Count(&n).Error)
		return n
	}

	// 运行中的子实例与孙实例终止归档，在途任务同带作废标记
	liveA := hiOf("live-a")
	require.Equal(t, string(enums.InstanceStatusTerminated), liveA.Status)
	require.Equal(t, void, *liveA.EndReason)
	require.Zero(t, countOf("wf_instance", "live-a"))
	require.Zero(t, countOf("wf_instance", "grand-a"))
	grandA := hiOf("grand-a")
	require.Equal(t, void, *grandA.EndReason, "孙实例随子实例一并作废")
	hiTasks, err := q.WfHiTask.WithContext(ctx).Where(q.WfHiTask.ProcessInstanceID.Eq("live-a")).Find()
	require.NoError(t, err)
	require.Len(t, hiTasks, 2)
	for _, ht := range hiTasks {
		if ht.ID == "task-live" {
			require.Equal(t, string(enums.TaskStatusTerminated), ht.Status)
			require.Equal(t, void, *ht.EndReason)
		}
	}
	require.Zero(t, countOf("wf_task", "task-live"), "归档后活表任务删除")

	// 已归档的子实例改写结束原因：原值为空取作废说明，有原值则保留
	require.Equal(t, void, *hiOf("done-a").EndReason)
	require.Equal(t, constants.EndReasonPrefixReturnedVoid+"：审批拒绝：合同不合规", *hiOf("term-a").EndReason)
	// 存量无键子实例按子流程定义认领，原结束原因同样保留
	require.Equal(t, constants.EndReasonPrefixReturnedVoid+"：completed", *hiOf("legacy-done").EndReason)

	// 其它节点的子实例不受影响
	require.Equal(t, string(enums.InstanceStatusActive), liveOf("live-b").Status)
	_, ok := s.subProcessParentNodes.Load("live-a")
	require.False(t, ok, "进程内的子实例映射随作废清理")

	// 终止事件按实例派发，通知对象为发起人与终止时仍有在办任务的办理人
	eventsCollected := snapshot()
	require.Len(t, eventsCollected, 2)
	byInstance := map[string]TaskEvent{}
	for _, evt := range eventsCollected {
		require.Equal(t, TaskEventTerminated, evt.Type)
		require.Equal(t, void, evt.Reason)
		byInstance[evt.InstanceID] = evt
	}
	require.Equal(t, []string{"starter", "approver-x"}, byInstance["live-a"].ToUsers)
	require.Equal(t, []string{"starter", "approver-z"}, byInstance["grand-a"].ToUsers)

	// 节点状态查询不认这些子实例：重入时重新启动子流程
	active, completed, err := s.SubProcessChildState(ctx, "parent-1", "sub_a", "child-def")
	require.NoError(t, err)
	require.False(t, active)
	require.False(t, completed)
	terminated, err := s.SubProcessChildTerminated(ctx, "parent-1", "sub_a", "child-def")
	require.NoError(t, err)
	require.False(t, terminated)
	activeB, _, err := s.SubProcessChildState(ctx, "parent-1", "sub_b", "other-def")
	require.NoError(t, err)
	require.True(t, activeB)

	// 重复调用无副作用
	eventsMu.Lock()
	events = nil
	eventsMu.Unlock()
	require.NoError(t, s.VoidSubProcessChildren(ctx, "parent-1", "sub_a", SubProcessVoidReasonReturn))
	require.Empty(t, snapshot())
}

// 挂起的子实例同样是活着的子实例：subProcess 节点重入时不得把它当不存在而再
// 启一条子流程。
func TestSubProcessChildState_SuspendedChildIsLive(t *testing.T) {
	db := testdb.Open(t, "file:substate_susp_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	instanceDDL := `CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`
	testdb.CreateTables(t, db,
		fmt.Sprintf(instanceDDL, "wf_instance"),
		fmt.Sprintf(instanceDDL, "wf_hi_instance"))
	q := query.Use(db)
	s := &RuntimeServiceImpl{instanceDAO: dao.NewInstanceDAOWithQuery(q), hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q)}

	v := subStateVarsJSON(t, map[string]interface{}{constants.VarsSubProcessParentNode: "n-susp"})
	require.NoError(t, db.Exec(
		"INSERT INTO wf_instance (id, process_id, name, status, variables, parent_id, tenant_id, created_by) VALUES (?, ?, 'n', ?, ?, 'parent-1', 't', 'u')",
		"child-suspended", "child-def", string(enums.InstanceStatusSuspended), *v).Error)

	active, completed, err := s.SubProcessChildState(context.Background(), "parent-1", "n-susp", "child-def")
	require.NoError(t, err)
	require.True(t, active, "挂起的子实例应算在跑，防止重入时重复启动")
	require.False(t, completed)
}

type failingAncestorInstanceStore struct {
	InstanceStore
	failID string
}

func (s *failingAncestorInstanceStore) Get(ctx context.Context, id string) (*model.WfInstance, error) {
	if id == s.failID {
		return nil, errors.New("injected ancestor read failure")
	}
	return s.InstanceStore.Get(ctx, id)
}

// 子流程深度/环检测读祖先实例失败时必须拒绝（fail-closed），不能当作链尾放行。
func TestCheckSubProcessDepth_FailsClosedOnReadError(t *testing.T) {
	db := testdb.Open(t, "file:subdepth_err_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	instanceDDL := `CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`
	testdb.CreateTables(t, db,
		fmt.Sprintf(instanceDDL, "wf_instance"),
		fmt.Sprintf(instanceDDL, "wf_hi_instance"))
	q := query.Use(db)
	s := &RuntimeServiceImpl{
		instanceDAO: &failingAncestorInstanceStore{InstanceStore: dao.NewInstanceDAOWithQuery(q), failID: "parent-1"},
	}

	err := s.checkSubProcessDepth(context.Background(), "parent-1", "child-def")
	require.Error(t, err, "祖先链读取失败不得当作链尾放行")
}
