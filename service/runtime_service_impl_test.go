package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// Tests for runtime_service_impl.go parameter validation.
// These do NOT require a database connection.

func newRuntimeServiceForTest() *RuntimeServiceImpl {
	return &RuntimeServiceImpl{}
}

// expectPanic runs fn and fails the test if it does NOT panic.
func expectPanicRuntime(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("%s: expected panic", name)
		}
	}()
	fn()
}

// ---------------------------------------------------------------------------
// StartProcessInstanceByKey
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_StartByKey_EmptyKey(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.StartProcessInstanceByKey(context.Background(), Actor{}, "", "", nil)
	if err == nil {
		t.Error("expected error for empty processDefinitionKey")
	}
}

// ---------------------------------------------------------------------------
// StartProcessInstanceByID
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_StartByID_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.StartProcessInstanceByID(context.Background(), Actor{}, "", "", nil)
	if err == nil {
		t.Error("expected error for empty processDefinitionID")
	}
}

func TestRuntimeServiceImpl_StartByID_NilProcessDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "StartByID", func() {
		s.StartProcessInstanceByID(context.Background(), Actor{TenantID: "t1"}, "proc-1", "", nil)
	})
}

// ---------------------------------------------------------------------------
// GetProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.GetProcessInstance(context.Background(), Actor{}, "")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

func TestRuntimeServiceImpl_GetProcessInstance_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetProcessInstance", func() {
		s.GetProcessInstance(context.Background(), Actor{}, "inst-1")
	})
}

// ---------------------------------------------------------------------------
// DeleteProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_DeleteProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.DeleteProcessInstance(context.Background(), Actor{}, "", "reason")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// DeleteProcessInstances
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_DeleteProcessInstances_EmptyList(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.DeleteProcessInstances(context.Background(), Actor{}, []string{}, "reason")
	if err != nil {
		t.Errorf("unexpected error for empty list: %v", err)
	}
}

// ---------------------------------------------------------------------------
// TerminateProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_TerminateProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.TerminateProcessInstance(context.Background(), Actor{}, "", "reason")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// SuspendProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_SuspendProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.SuspendProcessInstance(context.Background(), Actor{}, "")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// ActivateProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_ActivateProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.ActivateProcessInstance(context.Background(), Actor{}, "")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// GetProcessInstanceVariables
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetVariables_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.GetProcessInstanceVariables(context.Background(), Actor{}, "")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// GetProcessInstanceVariable
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetVariable_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.GetProcessInstanceVariable(context.Background(), Actor{}, "", "var1")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// SetProcessInstanceVariables
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_SetVariables_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.SetProcessInstanceVariables(context.Background(), Actor{}, "", map[string]interface{}{"k": "v"})
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// SetProcessInstanceVariable
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_SetVariable_NilLock_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "SetVariable", func() {
		s.SetProcessInstanceVariable(context.Background(), Actor{}, "inst-1", "var1", "val1")
	})
}

// ---------------------------------------------------------------------------
// RemoveProcessInstanceVariable
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_RemoveVariable_NilLock_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "RemoveVariable", func() {
		s.RemoveProcessInstanceVariable(context.Background(), Actor{}, "inst-1", "var1")
	})
}

// ---------------------------------------------------------------------------
// CompleteProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_CompleteProcessInstance_EmptyID(t *testing.T) {
	s := newRuntimeServiceForTest()
	err := s.CompleteProcessInstance(context.Background(), Actor{}, "", "done")
	if err == nil {
		t.Error("expected error for empty processInstanceID")
	}
}

// ---------------------------------------------------------------------------
// RestartProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_RestartProcessInstance_NotImplemented(t *testing.T) {
	s := newRuntimeServiceForTest()
	_, err := s.RestartProcessInstance(context.Background(), Actor{}, "inst-1", "act-1")
	if err == nil {
		t.Error("expected not-implemented error")
	}
}

// ---------------------------------------------------------------------------
// ExecuteNext
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_ExecuteNext_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "ExecuteNext", func() {
		s.ExecuteNext(context.Background(), "inst-1", "node1", nil)
	})
}

// ---------------------------------------------------------------------------
// GetProcessInstanceList
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetProcessInstanceList_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetProcessInstanceList", func() {
		s.GetProcessInstanceList(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, nil)
	})
}

// 空租户的真实用户列表查询应 fail-closed（不再退化为跨租户全量），不会触达 DAO。
func TestRuntimeServiceImpl_GetProcessInstanceList_EmptyTenantDenied(t *testing.T) {
	s := &RuntimeServiceImpl{}
	_, _, err := s.GetProcessInstanceList(context.Background(), Actor{UserID: "u1"}, nil)
	require.ErrorIs(t, err, ErrValidation)
}

// GetProcessInstancesByTaskConditions 的入口守卫：nil 请求明确报错；非系统空租户
// fail-closed（不再透传调用方 TaskQuery.TenantID 造成跨租户）。
func TestRuntimeServiceImpl_GetProcessInstancesByTaskConditions_Guards(t *testing.T) {
	s := &RuntimeServiceImpl{}
	_, _, err := s.GetProcessInstancesByTaskConditions(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, nil)
	require.Error(t, err)
	_, _, err = s.GetProcessInstancesByTaskConditions(context.Background(), Actor{UserID: "u1"}, &dto.TaskQuery{})
	require.ErrorIs(t, err, ErrValidation)
}

// ---------------------------------------------------------------------------
// RestoreProcessInstance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_RestoreProcessInstance_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "RestoreProcessInstance", func() {
		s.RestoreProcessInstance(context.Background(), Actor{}, "inst-1")
	})
}

// 恢复（重驱动）实例须属主/管理员：同租户非发起人被拒（横向越权防护）。
func TestRuntimeServiceImpl_RestoreProcessInstance_OwnerAuthorized(t *testing.T) {
	q := rtImplTestDB(t)
	instDAO := dao.NewInstanceDAOWithQuery(q)
	svc := &RuntimeServiceImpl{instanceDAO: instDAO}
	ctx := context.Background()

	require.NoError(t, instDAO.Create(ctx, &model.WfInstance{
		ID: "inst-restore", ProcessID: "proc-1", Name: "restore", Status: string(enums.InstanceStatusActive),
		TenantID: "t1", CreatedBy: "starter", StartUserID: "starter", CreatedAt: time.Now(),
	}))

	// 同租户非发起人 → 拒绝（属主校验在租户校验之后、重驱动之前触发）
	err := svc.RestoreProcessInstance(ctx, Actor{UserID: "eve", TenantID: "t1"}, "inst-restore")
	require.ErrorIs(t, err, ErrPermissionDenied)
}

// ---------------------------------------------------------------------------
// RestoreAllProcessInstances
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_RestoreAllProcessInstances_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "RestoreAllProcessInstances", func() {
		s.RestoreAllProcessInstances(context.Background(), SystemActor())
	})
}

// ---------------------------------------------------------------------------
// GetProcessInstanceDetail
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetProcessInstanceDetail_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetProcessInstanceDetail", func() {
		s.GetProcessInstanceDetail(context.Background(), Actor{UserID: "user1"}, "inst-1")
	})
}

// ---------------------------------------------------------------------------
// Todo/Done/Cc/MyApplications list
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_GetTodoList_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetTodoList", func() {
		s.GetTodoProcessInstanceList(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, 1, 10, "", nil, "", false)
	})
}

func TestRuntimeServiceImpl_GetDoneList_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetDoneList", func() {
		s.GetDoneProcessInstanceList(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, 1, 10, "", nil, "", false, "")
	})
}

func TestRuntimeServiceImpl_GetCcList_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetCcList", func() {
		s.GetCcProcessInstanceList(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, 1, 10, "", nil, "", false)
	})
}

func TestRuntimeServiceImpl_GetMyApplications_NilDAO_Panics(t *testing.T) {
	s := &RuntimeServiceImpl{}
	expectPanicRuntime(t, "GetMyApplications", func() {
		s.GetMyApplicationsProcessInstanceList(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, 1, 10, "", "", false, "")
	})
}

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

func TestNewRuntimeService_NilEngine(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic from nil engine")
		}
	}()
	NewRuntimeService(nil)
}

// ---------------------------------------------------------------------------
// Interface compliance
// ---------------------------------------------------------------------------

func TestRuntimeServiceImpl_ImplementsInterface(t *testing.T) {
	var _ RuntimeService = (*RuntimeServiceImpl)(nil)
}

// ---------------------------------------------------------------------------
// ExecuteNext / SetProcessInstanceVariables（SQLite 内存库）
// ---------------------------------------------------------------------------

// rtImplTestDB 建 wf_instance 内存表，返回 query.Query。
func rtImplTestDB(t *testing.T) *query.Query {
	t.Helper()
	db := testdb.Open(t, "file:rtimpl_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Warn)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	testdb.CreateTables(t, db, []string{`CREATE TABLE IF NOT EXISTS wf_instance (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL,
		created_by TEXT NOT NULL, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		updated_by TEXT, updated_at DATETIME, end_reason TEXT, duration INTEGER,
		ended_at DATETIME, start_user_id TEXT NOT NULL,
		UNIQUE (tenant_id, business_key))`}...)
	require.NoError(t, db.Exec("DELETE FROM wf_instance").Error)
	return query.Use(db)
}

// 实例已归档/删除时，ExecuteNext 应幂等返回 nil，而不是报 not found
// （并发审批的尾随驱动据此安静退出）。
func TestExecuteNext_MissingInstanceReturnsNil(t *testing.T) {
	q := rtImplTestDB(t)
	svc := &RuntimeServiceImpl{instanceDAO: dao.NewInstanceDAOWithQuery(q)}

	err := svc.ExecuteNext(context.Background(), "inst-not-exist", "node1", nil)
	require.NoError(t, err)
}

// initExecution 编译失败时不落库实例，避免留下无法驱动的 active 孤儿实例。
func TestStartInstanceCore_InitFailureLeavesNoOrphanInstance(t *testing.T) {
	q := rtImplTestDB(t)
	instDAO := dao.NewInstanceDAOWithQuery(q)
	svc := &RuntimeServiceImpl{
		instanceDAO: instDAO,
		idGenerator: &testSeqIDGen{},
	}

	procDef := &model.WfProcess{
		ID:             "proc-bad-def",
		ProcessKey:     "bad-def",
		Name:           "bad def",
		TenantID:       "t1",
		DefinitionJSON: "{not-valid-json",
	}

	_, _, _, err := svc.startInstanceCore(context.Background(), procDef,
		Actor{UserID: "u1", TenantID: "t1"}, "", nil, false, "")
	require.Error(t, err)

	cnt, cerr := q.WfInstance.WithContext(context.Background()).Count()
	require.NoError(t, cerr)
	require.Equal(t, int64(0), cnt, "initExecution 失败不应落库孤儿实例")
}

// 批量写变量走行锁事务：并发写不丢更新。
func TestSetProcessInstanceVariables_ConcurrentMerge(t *testing.T) {
	q := rtImplTestDB(t)
	instDAO := dao.NewInstanceDAOWithQuery(q)
	svc := &RuntimeServiceImpl{instanceDAO: instDAO}
	ctx := context.Background()

	require.NoError(t, instDAO.Create(ctx, &model.WfInstance{
		ID: "inst-vars", ProcessID: "proc-1", Name: "vars", Status: string(enums.InstanceStatusActive),
		TenantID: "t1", CreatedBy: "sys", StartUserID: "starter", CreatedAt: time.Now(),
	}))

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := "k" + string(rune('a'+i))
			// SQLite 共享缓存并发写事务会报 deadlock（生产 PG/MySQL 下
			// FOR UPDATE 排队等待），重试模拟排队语义
			var err error
			for attempt := 0; attempt < 8; attempt++ {
				err = svc.SetProcessInstanceVariables(ctx, Actor{UserID: "starter", TenantID: "t1"}, "inst-vars", map[string]interface{}{key: i})
				if err == nil {
					return
				}
				time.Sleep(15 * time.Millisecond)
			}
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	got, err := svc.GetProcessInstanceVariables(ctx, ActorFromCtx(ctx), "inst-vars")
	require.NoError(t, err)
	require.Len(t, got, n, "并发批量写入不应互相覆盖")
}

// 实例变量写入的属主校验：同租户非发起人被拒（横向越权防护），发起人/管理员放行。
func TestSetProcessInstanceVariables_OwnerAuthorized(t *testing.T) {
	q := rtImplTestDB(t)
	instDAO := dao.NewInstanceDAOWithQuery(q)
	svc := &RuntimeServiceImpl{instanceDAO: instDAO}
	ctx := context.Background()

	require.NoError(t, instDAO.Create(ctx, &model.WfInstance{
		ID: "inst-owner", ProcessID: "proc-1", Name: "owner", Status: string(enums.InstanceStatusActive),
		TenantID: "t1", CreatedBy: "starter", StartUserID: "starter", CreatedAt: time.Now(),
	}))

	// 同租户非发起人 → 拒绝
	err := svc.SetProcessInstanceVariables(ctx, Actor{UserID: "eve", TenantID: "t1"}, "inst-owner", map[string]interface{}{"k": "v"})
	require.ErrorIs(t, err, ErrPermissionDenied)

	// 发起人 → 放行
	require.NoError(t, svc.SetProcessInstanceVariables(ctx, Actor{UserID: "starter", TenantID: "t1"}, "inst-owner", map[string]interface{}{"k": "v"}))

	// 管理员 → 放行（单变量版）
	require.NoError(t, svc.SetProcessInstanceVariable(ctx, Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}, "inst-owner", "k2", "v2"))

	// 单变量删除：同租户非发起人 → 拒绝
	require.ErrorIs(t, svc.RemoveProcessInstanceVariable(ctx, Actor{UserID: "eve", TenantID: "t1"}, "inst-owner", "k"), ErrPermissionDenied)

	// 发起人删除 → 放行
	require.NoError(t, svc.RemoveProcessInstanceVariable(ctx, Actor{UserID: "starter", TenantID: "t1"}, "inst-owner", "k"))
}

// ---------------------------------------------------------------------------
// activateProcessInstanceInternal：草稿激活只允许上报一次
// ---------------------------------------------------------------------------

// 草稿激活的「本次是否真正把 draft 翻成 active」必须由持锁事务内的实际状态迁移
// 决定，不能靠事务外用 `Status==active && CurrentActivity==nil` 反推。
//
// 反推为什么不成立：第一次激活提交事务后，引擎 OnMsg 在事务外执行，
// CurrentActivity 要等 userTask 回调才落库。这个窗口里第二个并发请求拿到的
// 实例正好是 active + CurrentActivity=nil，被误判成「本次激活了草稿」，于是
// 第二次驱动引擎——起始后继任务重复创建、流转紊乱。
// activateTestEngine 让激活末尾的事件派发拿到"无监听器"，
// 而不是撞上桩里未实现的内嵌接口。
type activateTestEngine struct{ scopeIdentityEngine }

func (activateTestEngine) GetTaskEventListener() TaskEventListener { return nil }

func TestActivateDraftInternal_ReportsDraftStartOnlyOnce(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.workflowEngine = activateTestEngine{scopeIdentityEngine{identity: newMockIdentity()}}

	def := `{"ruleChain":{"id":"p_twice","name":"twice","root":true},"metadata":{"nodes":[{"id":"n1","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_twice','twice','twice',1,?, 'active', 't1', 'tester', 'main', '')`, def).Error; err != nil {
		t.Fatalf("seed process: %v", err)
	}
	seedDraftInstance(t, db, "d_twice", "p_twice", "t1", "u1")

	ctx := bindActor(context.Background(), Actor{UserID: "u1", TenantID: "t1"})

	// activate 跑一次持锁激活，返回内部判定的「本次是否为草稿激活」
	activate := func() (bool, error) {
		var wasDraft bool
		err := WithInstanceTx(ctx, rs.instanceDAO.Underlying(), "d_twice", func(scope *InstanceScope) error {
			_, started, err := rs.activateProcessInstanceInternal(ctx, scope, "d_twice")
			wasDraft = started
			return err
		})
		return wasDraft, err
	}

	// 第一次：draft → active，是真正的草稿激活
	wasDraft, err := activate()
	if err != nil {
		t.Fatalf("first activation: %v", err)
	}
	if !wasDraft {
		t.Fatal("first activation should report a real draft start")
	}

	// 实例此时 active 且 CurrentActivity 仍为 nil——正是引擎回调落库前的窗口
	inst, err := rs.instanceDAO.Get(ctx, "d_twice")
	if err != nil {
		t.Fatalf("reload instance: %v", err)
	}
	if inst.Status != string(enums.InstanceStatusActive) || inst.CurrentActivity != nil {
		t.Fatalf("precondition: expected active + nil CurrentActivity, got status=%s currentActivity=%v",
			inst.Status, inst.CurrentActivity)
	}

	// 第二次：没有发生任何状态迁移 → 不得报告草稿激活（否则二次驱动引擎）
	wasDraft, err = activate()
	if err != nil {
		t.Fatalf("second activation should be idempotent, got: %v", err)
	}
	if wasDraft {
		t.Fatal("second activation must not report a draft start (would double-drive the engine)")
	}
}

// 草稿激活校验流程定义状态：定义在草稿创建后被停用/下线时，激活与正式发起同口径拒绝。
func TestActivateDraftInternal_RejectsInactiveDefinition(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.workflowEngine = activateTestEngine{scopeIdentityEngine{identity: newMockIdentity()}}

	def := `{"ruleChain":{"id":"p_retired","name":"retired","root":true},"metadata":{"nodes":[{"id":"n1","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_retired','retired','retired',1,?, 'retired', 't1', 'tester', 'main', '')`, def).Error; err != nil {
		t.Fatalf("seed process: %v", err)
	}
	seedDraftInstance(t, db, "d_retired", "p_retired", "t1", "u1")

	ctx := bindActor(context.Background(), Actor{UserID: "u1", TenantID: "t1"})
	var wasDraft bool
	err := WithInstanceTx(ctx, rs.instanceDAO.Underlying(), "d_retired", func(scope *InstanceScope) error {
		_, started, aerr := rs.activateProcessInstanceInternal(ctx, scope, "d_retired")
		wasDraft = started
		return aerr
	})
	require.Error(t, err, "停用的定义不得经草稿激活")
	require.True(t, errors.Is(err, ErrValidation), "期望 ErrValidation，got %v", err)
	require.False(t, wasDraft)

	live, gerr := rs.instanceDAO.Get(ctx, "d_retired")
	require.NoError(t, gerr)
	require.NotNil(t, live)
	require.Equal(t, string(enums.InstanceStatusDraft), live.Status, "草稿应保持 draft")
}

// 流程发布新版本后旧版本被 retired 取代：绑定旧版本的存量草稿仍可激活，
// 且实例保持绑定旧版本（不得误切到新版）。
func TestActivateDraftInternal_AllowsSupersededVersion(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.workflowEngine = activateTestEngine{scopeIdentityEngine{identity: newMockIdentity()}}

	defV1 := `{"ruleChain":{"id":"p_v1","name":"v1","root":true},"metadata":{"nodes":[{"id":"n1","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	defV2 := `{"ruleChain":{"id":"p_v2","name":"v2","root":true},"metadata":{"nodes":[{"id":"n2","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_v1','evolve','evolve',1,?, 'retired', 't1', 'tester', 'main', '')`, defV1).Error; err != nil {
		t.Fatalf("seed v1: %v", err)
	}
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_v2','evolve','evolve',2,?, 'active', 't1', 'tester', 'main', '')`, defV2).Error; err != nil {
		t.Fatalf("seed v2: %v", err)
	}
	seedDraftInstance(t, db, "d_old", "p_v1", "t1", "u1")

	ctx := bindActor(context.Background(), Actor{UserID: "u1", TenantID: "t1"})
	var wasDraft bool
	err := WithInstanceTx(ctx, rs.instanceDAO.Underlying(), "d_old", func(scope *InstanceScope) error {
		_, started, aerr := rs.activateProcessInstanceInternal(ctx, scope, "d_old")
		wasDraft = started
		return aerr
	})
	require.NoError(t, err, "已被新版本取代的旧版本草稿应可激活")
	require.True(t, wasDraft)

	live, gerr := rs.instanceDAO.Get(ctx, "d_old")
	require.NoError(t, gerr)
	require.NotNil(t, live)
	require.Equal(t, string(enums.InstanceStatusActive), live.Status)
	require.Equal(t, "p_v1", live.ProcessID, "激活后仍绑定草稿创建时的旧版本")
}

// 编辑 retired 旧版本会把其 Version 顶到 active 之上，草稿激活仍应按“同 key 存在
// active 版本”判定被取代，而不是比较版本号大小。
func TestActivateDraftInternal_AllowsSupersededVersionWithHigherRetiredNumber(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.workflowEngine = activateTestEngine{scopeIdentityEngine{identity: newMockIdentity()}}

	defOld := `{"ruleChain":{"id":"p_old3","name":"old3","root":true},"metadata":{"nodes":[{"id":"n1","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	defAct := `{"ruleChain":{"id":"p_act2","name":"act2","root":true},"metadata":{"nodes":[{"id":"n2","type":"functions","name":"n","configuration":{"functionName":"pooltest_noop"}}],"connections":[]}}`
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_old3','evolve2','evolve2',3,?, 'retired', 't1', 'tester', 'main', '')`, defOld).Error; err != nil {
		t.Fatalf("seed old3: %v", err)
	}
	if err := db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES ('p_act2','evolve2','evolve2',2,?, 'active', 't1', 'tester', 'main', '')`, defAct).Error; err != nil {
		t.Fatalf("seed act2: %v", err)
	}
	seedDraftInstance(t, db, "d_old3", "p_old3", "t1", "u1")

	ctx := bindActor(context.Background(), Actor{UserID: "u1", TenantID: "t1"})
	var wasDraft bool
	err := WithInstanceTx(ctx, rs.instanceDAO.Underlying(), "d_old3", func(scope *InstanceScope) error {
		_, started, aerr := rs.activateProcessInstanceInternal(ctx, scope, "d_old3")
		wasDraft = started
		return aerr
	})
	require.NoError(t, err, "retired 行被编辑后版本号高于 active，草稿仍应可激活")
	require.True(t, wasDraft)
}

// ---------------------------------------------------------------------------
// DeleteProcessInstance：草稿硬删 / 非草稿归档（SQLite 内存库）
// ---------------------------------------------------------------------------

// 草稿未流转，删除即物理删除：运行时行删除，不落历史行
func TestDeleteProcessInstance_DraftHardDelete(t *testing.T) {
	engine := buildEngineForEvents(t, &recordingListener{})
	rs := engine.GetRuntimeService()
	db := engine.GetDB()

	require.NoError(t, db.Create(&model.WfInstance{
		ID: "inst-del-draft", ProcessID: "proc-test", Name: "draft",
		Status: string(enums.InstanceStatusDraft), TenantID: "tenant-test",
		StartUserID: "starter", CreatedBy: "starter", CreatedAt: time.Now(),
	}).Error)

	count := func(table, where string, args ...interface{}) int64 {
		var n int64
		require.NoError(t, db.Table(table).Where(where, args...).Count(&n).Error)
		return n
	}

	actor := *newUserIdentity("starter")
	ctx := SetUserToCtx(context.Background(), newUserIdentity("starter"))
	require.NoError(t, rs.DeleteProcessInstance(ctx, actor, "inst-del-draft", "用户手动删除"))

	require.Equal(t, int64(0), count("wf_instance", "id = ?", "inst-del-draft"))
	require.Equal(t, int64(0), count("wf_hi_instance", "id = ?", "inst-del-draft"))
}

// 非草稿删除维持归档语义：运行时行删除，历史行 status=deleted，任务归档后删除
func TestDeleteProcessInstance_ActiveArchivesAsDeleted(t *testing.T) {
	engine := buildEngineForEvents(t, &recordingListener{})
	rs := engine.GetRuntimeService()
	db := engine.GetDB()

	seedInstance(t, engine, "inst-del-act", "starter")
	seedActiveTask(t, engine, "inst-del-act", "userTask1", "alice")

	count := func(table, where string, args ...interface{}) int64 {
		var n int64
		require.NoError(t, db.Table(table).Where(where, args...).Count(&n).Error)
		return n
	}

	actor := *newUserIdentity("starter")
	ctx := SetUserToCtx(context.Background(), newUserIdentity("starter"))
	require.NoError(t, rs.DeleteProcessInstance(ctx, actor, "inst-del-act", "用户手动删除"))

	require.Equal(t, int64(0), count("wf_instance", "id = ?", "inst-del-act"))
	require.Equal(t, int64(1), count("wf_hi_instance", "id = ? AND status = ? AND end_reason = ?",
		"inst-del-act", string(enums.InstanceStatusDeleted), "用户手动删除"))
	require.Equal(t, int64(1), count("wf_hi_task", "process_instance_id = ?", "inst-del-act"))
	require.Equal(t, int64(0), count("wf_task", "process_instance_id = ?", "inst-del-act"))
}

// ---------------------------------------------------------------------------
// StartProcessInstanceByID：businessKey 冲突预检（活表精确等值 + 结构化冲突错误）
// ---------------------------------------------------------------------------

// seedBizKeyInstance 直接落一条活表实例占位（列口径与 startInstanceCore 写入一致）。
func seedBizKeyInstance(t *testing.T, db *gorm.DB, id, processID, tenant, businessKey, status string) {
	t.Helper()
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, business_key, name, status, tenant_id, created_by, start_user_id) VALUES (?,?,?,?,?,?, 'u1', 'u1')`,
		id, processID, businessKey, processID, status, tenant).Error)
}

// startBizKeyConflict 发起并回答"是否被 businessKey 冲突拦下"（命中返回结构化
// 冲突错误）。裸 RS 在预检之后的引擎装配阶段可能失败或 panic，皆视为预检放行。
func startBizKeyConflict(t *testing.T, rs *RuntimeServiceImpl, processID, businessKey string) *InstanceBusinessKeyConflictError {
	t.Helper()
	var bk *InstanceBusinessKeyConflictError
	func() {
		defer func() {
			if r := recover(); r != nil {
				bk = nil
			}
		}()
		_, err := rs.StartProcessInstanceByID(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, processID, businessKey, nil)
		if !errors.As(err, &bk) {
			bk = nil
		}
	}()
	return bk
}

// 同 tenant 同 businessKey 二次发起：预检返回结构化冲突错误，携带占用实例
// ID 与流程定义 ID（宿主据此对同定义重试幂等返回既有实例）。
func TestStartByID_BusinessKeyConflictCarriesExistingInstance(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_bk", "bk_flow", 1, "t1", "bk_chain")
	seedBizKeyInstance(t, db, "inst-bk-1", "p_bk", "t1", "BK-001", string(enums.InstanceStatusActive))

	bk := startBizKeyConflict(t, rs, "p_bk", "BK-001")
	require.NotNil(t, bk, "同 businessKey 二次发起必须被预检拦下")
	require.Equal(t, "inst-bk-1", bk.ExistingID)
	require.Equal(t, "p_bk", bk.ExistingProcess)
	require.Equal(t, "BK-001", bk.BusinessKey)
	// errors.Is 判定为 ErrConflict：宿主按 409 分类与哨兵+keyword 文案映射消费
	require.ErrorIs(t, bk, ErrConflict)
	require.Contains(t, bk.Error(), "with business key")
}

// 跨流程定义撞 businessKey：同样返回结构化错误，占用者信息取既有实例，
// 由宿主分流 200/409（引擎不吞语义差异）。
func TestStartByID_BusinessKeyConflictCrossProcess(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_bk_a", "bk_flow_a", 1, "t1", "bka_chain")
	seedProcess(db, "p_bk_b", "bk_flow_b", 1, "t1", "bkb_chain")
	seedBizKeyInstance(t, db, "inst-bk-x", "p_bk_a", "t1", "BK-X", string(enums.InstanceStatusActive))

	bk := startBizKeyConflict(t, rs, "p_bk_b", "BK-X")
	require.NotNil(t, bk, "跨流程定义撞 businessKey 仍是冲突")
	require.Equal(t, "inst-bk-x", bk.ExistingID)
	require.Equal(t, "p_bk_a", bk.ExistingProcess, "冲突错误携带占用者的流程定义，供宿主区分幂等/409")
}

// businessKey 含 LIKE 通配符或为既有键的子串时不得误报冲突（预检为精确等值）。
func TestStartByID_BusinessKeyExactMatchNoFalsePositive(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_exact", "exact_flow", 1, "t1", "exact_chain")
	seedBizKeyInstance(t, db, "inst-order", "p_exact", "t1", "ORDER-100", string(enums.InstanceStatusActive))
	seedBizKeyInstance(t, db, "inst-report", "p_exact", "t1", "REPORTXFULL", string(enums.InstanceStatusActive))

	for _, key := range []string{"ORDER-10", "ORDER-1_0", "ORDER%", "REPORT%FULL"} {
		require.Nil(t, startBizKeyConflict(t, rs, "p_exact", key), "businessKey %q 不应误判为冲突", key)
	}
}

// 挂起/草稿实例占用 businessKey 同样在预检被拦下（活表全状态占用唯一索引）。
func TestStartByID_BusinessKeySuspendedAndDraftOccupants(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_sus", "sus_flow", 1, "t1", "sus_chain")
	seedProcess(db, "p_dft", "dft_flow", 1, "t1", "dft_chain")
	seedBizKeyInstance(t, db, "inst-sus", "p_sus", "t1", "BK-SUS", string(enums.InstanceStatusSuspended))
	seedBizKeyInstance(t, db, "inst-dft", "p_dft", "t1", "BK-DFT", string(enums.InstanceStatusDraft))

	bk := startBizKeyConflict(t, rs, "p_sus", "BK-SUS")
	require.NotNil(t, bk, "挂起实例占用 businessKey 应被预检拦下")
	require.Equal(t, "inst-sus", bk.ExistingID)

	bk = startBizKeyConflict(t, rs, "p_dft", "BK-DFT")
	require.NotNil(t, bk, "草稿实例占用 businessKey 应被预检拦下")
	require.Equal(t, "inst-dft", bk.ExistingID)
}

// 终态归档后同 businessKey 可重新发起（归档=活表删行，占用释放）。
// 该行 ended_at 为空：结束时刻不可判定，不参与宽限窗口，key 视为已释放。
func TestStartByID_BusinessKeyReleasedAfterArchive(t *testing.T) {
	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_arc", "arc_flow", 1, "t1", "arc_chain")
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS wf_hi_instance (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL DEFAULT '', business_key TEXT,
		name TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT '', variables TEXT,
		current_activity TEXT, priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT,
		tenant_id TEXT NOT NULL DEFAULT '', created_by TEXT NOT NULL DEFAULT '',
		created_at DATETIME, updated_by TEXT, updated_at DATETIME, end_reason TEXT,
		duration INTEGER, ended_at DATETIME, start_user_id TEXT NOT NULL DEFAULT '')`).Error)
	require.NoError(t, db.Exec(`INSERT INTO wf_hi_instance (id, process_id, business_key, name, status, tenant_id, created_by, start_user_id)
		VALUES ('inst-arc', 'p_arc', 'BK-ARC', 'n', ?, 't1', 'u1', 'u1')`, string(enums.InstanceStatusCompleted)).Error)

	require.Nil(t, startBizKeyConflict(t, rs, "p_arc", "BK-ARC"), "终态归档后 businessKey 应可重新发起")
}

// 终态幂等宽限窗口：归档实例 ended_at 在窗口内时同 key 发起按冲突处理
// （携带占用者与终态标记），窗口外或窗口关闭（0）则释放可开新单。
func TestStartByID_BusinessKeyTerminalGraceWindow(t *testing.T) {
	origGrace := BusinessKeyTerminalGrace()
	t.Cleanup(func() { SetBusinessKeyTerminalGrace(origGrace) })
	SetBusinessKeyTerminalGrace(24 * time.Hour)

	rs, db := newPoolTestRS(t)
	seedProcess(db, "p_grace", "grace_flow", 1, "t1", "grace_chain")
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS wf_hi_instance (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL DEFAULT '', business_key TEXT,
		name TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT '', variables TEXT,
		current_activity TEXT, priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT,
		tenant_id TEXT NOT NULL DEFAULT '', created_by TEXT NOT NULL DEFAULT '',
		created_at DATETIME, updated_by TEXT, updated_at DATETIME, end_reason TEXT,
		duration INTEGER, ended_at DATETIME, start_user_id TEXT NOT NULL DEFAULT '')`).Error)
	require.NoError(t, db.Exec(`INSERT INTO wf_hi_instance (id, process_id, business_key, name, status, tenant_id, created_by, start_user_id, ended_at)
		VALUES ('inst-recent', 'p_grace', 'BK-RECENT', 'n', ?, 't1', 'u1', 'u1', ?)`,
		string(enums.InstanceStatusCompleted), time.Now().Add(-time.Hour)).Error)
	require.NoError(t, db.Exec(`INSERT INTO wf_hi_instance (id, process_id, business_key, name, status, tenant_id, created_by, start_user_id, ended_at)
		VALUES ('inst-old', 'p_grace', 'BK-OLD', 'n', ?, 't1', 'u1', 'u1', ?)`,
		string(enums.InstanceStatusCompleted), time.Now().Add(-72*time.Hour)).Error)

	bk := startBizKeyConflict(t, rs, "p_grace", "BK-RECENT")
	require.NotNil(t, bk, "宽限窗口内终态实例应按冲突处理")
	require.Equal(t, "inst-recent", bk.ExistingID)
	require.Equal(t, "p_grace", bk.ExistingProcess)
	require.True(t, bk.ExistingTerminal, "占用者为终态归档实例时应带终态标记")
	require.Equal(t, string(enums.InstanceStatusCompleted), bk.ExistingStatus)
	require.ErrorIs(t, bk, ErrConflict)

	require.Nil(t, startBizKeyConflict(t, rs, "p_grace", "BK-OLD"), "窗口外终态实例应释放 key")

	SetBusinessKeyTerminalGrace(0)
	require.Nil(t, startBizKeyConflict(t, rs, "p_grace", "BK-RECENT"), "窗口关闭后终态实例应释放 key")
}

// 并发双发预检双双放行时，后到者由唯一索引兜底：兜底回查占用者回填
// ExistingID/ExistingProcess，与预检路径同构。
func TestStartInstanceCore_UniqueViolationBackfillsExisting(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.idGenerator = &testSeqIDGen{}
	seedProcess(db, "p_race", "race_flow", 1, "t1", "race_chain")
	seedBizKeyInstance(t, db, "inst-race", "p_race", "t1", "BK-RACE", string(enums.InstanceStatusActive))

	procDef := &model.WfProcess{ID: "p_race", ProcessKey: "race_flow", Name: "race", TenantID: "t1", DefinitionJSON: poolTestChainDef("race_chain")}
	_, _, _, err := rs.startInstanceCore(context.Background(), procDef,
		Actor{UserID: "u1", TenantID: "t1"}, "BK-RACE", nil, false, "")

	var bk *InstanceBusinessKeyConflictError
	require.True(t, errors.As(err, &bk), "撞唯一索引应返回结构化冲突错误，got %v", err)
	require.Equal(t, "inst-race", bk.ExistingID)
	require.Equal(t, "p_race", bk.ExistingProcess)
	require.Equal(t, "BK-RACE", bk.BusinessKey)
	require.ErrorIs(t, bk, ErrConflict)
}

// 删除父实例必须级联终止并归档子流程/孙流程实例，避免父删除后子实例仍 active。
func TestDeleteProcessInstance_CascadesChildTree(t *testing.T) {
	engine := buildEngineForEvents(t, &recordingListener{})
	rs := engine.GetRuntimeService()
	db := engine.GetDB()

	seedInstance(t, engine, "inst-del-parent", "starter")
	parentID := "inst-del-parent"
	childStatus := string(enums.InstanceStatusActive)
	child := &model.WfInstance{
		ID: "inst-del-child", ProcessID: "proc-test", Name: "child", Status: childStatus,
		TenantID: "tenant-test", StartUserID: "starter", CreatedBy: "starter", ParentID: &parentID,
	}
	require.NoError(t, db.Create(child).Error)
	childID := "inst-del-child"
	grandchildStatus := string(enums.InstanceStatusSuspended)
	grandchild := &model.WfInstance{
		ID: "inst-del-grandchild", ProcessID: "proc-test", Name: "grandchild", Status: grandchildStatus,
		TenantID: "tenant-test", StartUserID: "starter", CreatedBy: "starter", ParentID: &childID,
	}
	require.NoError(t, db.Create(grandchild).Error)

	seedActiveTask(t, engine, "inst-del-child", "childTask", "alice")
	seedActiveTask(t, engine, "inst-del-grandchild", "grandTask", "bob")
	require.NoError(t, db.Create(&model.WfTaskAssignee{
		ID: "cand-del-child", TaskID: "task-inst-del-child-alice", EntityType: "person", EntityID: "alice", TenantID: "tenant-test",
	}).Error)

	actor := *newUserIdentity("starter")
	ctx := SetUserToCtx(context.Background(), newUserIdentity("starter"))
	require.NoError(t, rs.DeleteProcessInstance(ctx, actor, "inst-del-parent", "用户手动删除"))

	count := func(table, where string, args ...interface{}) int64 {
		var n int64
		require.NoError(t, db.Table(table).Where(where, args...).Count(&n).Error)
		return n
	}
	require.Equal(t, int64(0), count("wf_instance", "id IN ?", []string{"inst-del-parent", "inst-del-child", "inst-del-grandchild"}))
	require.Equal(t, int64(1), count("wf_hi_instance", "id = ? AND status = ?", "inst-del-parent", string(enums.InstanceStatusDeleted)))
	require.Equal(t, int64(1), count("wf_hi_instance", "id = ? AND status = ?", "inst-del-child", string(enums.InstanceStatusTerminated)))
	require.Equal(t, int64(1), count("wf_hi_instance", "id = ? AND status = ?", "inst-del-grandchild", string(enums.InstanceStatusTerminated)))
	require.Equal(t, int64(1), count("wf_hi_task", "process_instance_id = ? AND status = ?", "inst-del-child", string(enums.TaskStatusTerminated)))
	require.Equal(t, int64(1), count("wf_hi_task", "process_instance_id = ? AND status = ?", "inst-del-grandchild", string(enums.TaskStatusTerminated)))
	require.Equal(t, int64(0), count("wf_task", "process_instance_id IN ?", []string{"inst-del-parent", "inst-del-child", "inst-del-grandchild"}))
	require.Equal(t, int64(0), count("wf_task_assignee", "task_id = ?", "task-inst-del-child-alice"))
}
