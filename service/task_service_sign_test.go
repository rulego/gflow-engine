package service

// Tests for task_service_sign.go: 加签留痕（sign_added_by）与减签资格分层——
// 带标记的加签子任务仅加签人本人可减，无标记子任务（流程配置会签人/存量）不受限。

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// signTestDef 流程定义带 a/b 两个 userTask 节点：actionPermissions 缺省即开，
// 节点缺失会让 strict 解析 fail-closed 拒绝加签/撤回
var signTestDef = recallDefinition(true,
	[]string{recallNode("a", "userTask"), recallNode("b", "userTask")},
	[]string{recallConn("a", "b")})

// newSignTestSvc 组装可跑 AddSign/ReduceSign 的服务，SQLite 内存库承载运行表。
func newSignTestSvc(t *testing.T) (*TaskServiceImpl, *query.Query) {
	t.Helper()
	q := secFixDB(t)
	eng := &recallEngineDouble{
		testEngineDouble: testEngineDouble{},
		proc:             recallProcessFake{def: signTestDef},
		q:                q,
	}
	svc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: eng,
		idGenerator:    &testSeqIDGen{},
	}
	return svc, q
}

func signSeed(t *testing.T, q *query.Query, instID string) {
	t.Helper()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: instID, ProcessID: "proc-1", Name: "sign-test", Status: string(enums.InstanceStatusActive),
		TenantID: "t1", CreatedBy: "system", StartUserID: "starter", CreatedAt: time.Now(),
	}))
}

func signSeedParentTask(t *testing.T, q *query.Query, id, instID, assignee, vars string) {
	t.Helper()
	task := &model.WfTask{
		ID: id, ProcessInstanceID: secFixStrPtr(instID), ProcessID: "proc-1",
		TaskDefKey: "a", Name: "审批节点", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr(assignee),
		TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}
	if vars != "" {
		task.Variables = secFixStrPtr(vars)
	}
	require.NoError(t, q.WfTask.Create(task))
}

// 加签子任务留痕加签操作人：sign_added_by 随子任务落库。
func TestAddSign_MarksSignAddedBy(t *testing.T) {
	svc, q := newSignTestSvc(t)
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})

	require.NoError(t, svc.AddSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol"}, "需要会签"))

	subs, err := svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 1)
	require.Equal(t, "carol", *subs[0].Assignee)
	require.Equal(t, "alice", signAddedBy(subs[0]), "子任务变量应记录加签操作人")
}

// 加签子任务继承父任务表单快照：加签人与原审批人须看到同一份表单数据；
// 引擎保留键（转办/改派留痕）与 _ 前缀内部缓存不随继承，追加 sign_added_by
// 留痕；种子是独立副本，父任务行变量不被改动。
func TestAddSign_SubTaskInheritsFormSnapshot(t *testing.T) {
	svc, q := newSignTestSvc(t)
	signSeed(t, q, "inst-1")
	parentVars := `{"amount":500,"year":"2026","transfer_from":"bob","transfer_time":"2026-11-06 10:00:00","reassign_from":"op1","_sequentialAssignees":["x"]}`
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", parentVars)
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})

	require.NoError(t, svc.AddSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol"}, "需要会签"))

	subs, err := svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 1)
	m, perr := ParseVariablesJSON(subs[0].Variables)
	require.NoError(t, perr)
	require.Equal(t, float64(500), m["amount"], "表单字段应随父任务快照继承")
	require.Equal(t, "2026", m["year"])
	require.Equal(t, "alice", m[constants.VarsSignAddedBy])
	require.NotContains(t, m, "transfer_from", "父任务的转办留痕不随继承")
	require.NotContains(t, m, "reassign_from", "改派留痕键族不随继承")
	require.NotContains(t, m, "_sequentialAssignees", "内部缓存键不随继承")

	parent, gerr := svc.taskDAO.Get(ctx, "t-a")
	require.NoError(t, gerr)
	require.Equal(t, parentVars, *parent.Variables, "加签不得回写父任务行变量")
}

// 同一请求内同人重复提交须去重：重复 userId 只建一张子任务，
// 否则双待办+双到达通知+会签分母虚增。
func TestAddSign_DuplicateUserIDsInRequest(t *testing.T) {
	svc, q := newSignTestSvc(t)
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})

	require.NoError(t, svc.AddSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol", "carol", "dave"}, "重复提交"))

	subs, err := svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 2, "同人重复 userId 只建一张子任务")
	assignees := map[string]bool{}
	for _, sub := range subs {
		assignees[*sub.Assignee] = true
	}
	require.Equal(t, map[string]bool{"carol": true, "dave": true}, assignees)
}

// 带标记的加签子任务仅加签人本人可减：同节点其他参与人（被加签人 bob）减
// carol 必须被拒，加签人 alice 本人减签成功。
func TestReduceSign_OnlySignerCanReduce(t *testing.T) {
	svc, q := newSignTestSvc(t)
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	ctxAlice := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})
	require.NoError(t, svc.AddSign(ctxAlice, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"bob", "carol"}, "加两个人"))

	// bob 是节点参与人（子任务 assignee，authorizeSignOperator 放行），
	// 但 carol 的签是 alice 加的 → 减签资格校验拒绝
	ctxBob := SetUserToCtx(context.Background(), &Actor{UserID: "bob", TenantID: "t1", UserName: "乙"})
	err := svc.ReduceSign(ctxBob, Actor{UserID: "bob", TenantID: "t1"}, "t-a", []string{"carol"}, "想移走别人的签")
	require.ErrorIs(t, err, ErrPermissionDenied)

	// alice 本人减自己加的 carol → 成功
	require.NoError(t, svc.ReduceSign(ctxAlice, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol"}, "不需要了"))
	subs, err := svc.taskDAO.GetByParentID(ctxAlice, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 1, "carol 的加签子任务应被删除")
	require.Equal(t, "bob", *subs[0].Assignee)
}

// 无 sign_added_by 标记的子任务（流程配置的会签/票签人）不能通过减签移除：
// 单个参与人不能改写表决分母，调整配置审批人走管理员改派或撤回重提。
func TestReduceSign_ConfiguredApproverRejected(t *testing.T) {
	svc, q := newSignTestSvc(t)
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	// 无标记子任务：模拟流程配置产生的会签子任务
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-sub-legacy", ProcessInstanceID: secFixStrPtr("inst-1"), ProcessID: "proc-1",
		TaskDefKey: "a", Name: "会签子任务", TaskType: constants.TaskTypeUserTask,
		ParentID: secFixStrPtr("t-a"), Status: string(enums.TaskStatusActive),
		Assignee: secFixStrPtr("carol"), TenantID: "t1", CreatedBy: "system", CreatedAt: time.Now(),
	}))

	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})
	err := svc.ReduceSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol"}, "会签减人")
	require.ErrorIs(t, err, ErrValidation, "流程配置审批人不能减签")
	subs, err := svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 1, "被拒后配置审批人子任务应原样保留")
}

// 减不到任何票按参数错误返回，避免调用方以为减签已生效、被点名的人收到减签通知。
// 部分命中时只通知真正被移除的人。
func TestReduceSign_NothingRemoved_IsValidationError(t *testing.T) {
	var events []TaskEvent
	// 事件经派发器在独立 goroutine 里回调，收集须加锁
	var eventsMu sync.Mutex
	collect := func(evt TaskEvent) { eventsMu.Lock(); events = append(events, evt); eventsMu.Unlock() }
	snapshot := func() []TaskEvent {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return append([]TaskEvent(nil), events...)
	}
	q := secFixDB(t)
	eng := &recallEngineDouble{
		testEngineDouble: testEngineDouble{listener: func(_ context.Context, evt TaskEvent) {
			if evt.Type == TaskEventReduceSign {
				collect(evt)
			}
		}},
		proc: recallProcessFake{def: signTestDef},
		q:    q,
	}
	svc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: eng,
		idGenerator:    &testSeqIDGen{},
	}
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})
	require.NoError(t, svc.AddSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"bob", "carol"}, "加两个人"))

	// 点名的人都不在子任务里：报错、不发事件、子任务原样保留
	err := svc.ReduceSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"dave", "erin"}, "减不到人")
	require.ErrorIs(t, err, ErrValidation)
	require.Empty(t, snapshot())
	subs, err := svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 2)
	carolTaskID := ""
	for _, sub := range subs {
		if sub.Assignee != nil && *sub.Assignee == "carol" {
			carolTaskID = sub.ID
		}
	}
	require.NotEmpty(t, carolTaskID)

	// 部分命中：只移除命中的票，事件只带被移除的人；事件异步派发，稍等落定再断言
	require.NoError(t, svc.ReduceSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol", "dave"}, "减一个人"))
	subs, err = svc.taskDAO.GetByParentID(ctx, "t-a")
	require.NoError(t, err)
	require.Len(t, subs, 1)
	require.Equal(t, "bob", *subs[0].Assignee)
	require.Eventually(t, func() bool { return len(snapshot()) == 1 }, 3*time.Second, 50*time.Millisecond)
	eventsCollected := snapshot()
	require.Len(t, eventsCollected, 1)
	evt := eventsCollected[0]
	require.Equal(t, []string{"carol"}, evt.ToUsers)
	require.Equal(t, []string{carolTaskID}, evt.RemovedTaskIDs, "事件应带被移除子任务 ID")
	require.Equal(t, "sign-test", evt.ProcessName, "事件应带实例名，宿主标题取流程名")
	require.Equal(t, "starter", evt.StartUserID)
	require.Equal(t, string(enums.InstanceStatusActive), evt.InstanceStatusAfter)
}

// 减签按钮位只在聚合行下还有当前用户自己加签、尚未办理的子任务时下发：
// 流程配置的会签/票签人没有 sign_added_by 标记，不计入可减候选。
func TestHasReducibleSignTasks(t *testing.T) {
	aggregate := &model.WfTask{ID: "agg", Status: string(enums.TaskStatusActive)}
	signedVars := `{"sign_added_by":"alice"}`
	sub := &model.WfTask{ID: "sub", ParentID: secFixStrPtr("agg"), Status: string(enums.TaskStatusActive), Variables: &signedVars}
	configuredSub := &model.WfTask{ID: "cfg", ParentID: secFixStrPtr("agg"), Status: string(enums.TaskStatusActive)}
	doneSub := &model.WfTask{ID: "done", ParentID: secFixStrPtr("agg"), Status: string(enums.TaskStatusCompleted), Variables: &signedVars}
	other := &model.WfTask{ID: "other", ParentID: secFixStrPtr("agg2"), Status: string(enums.TaskStatusActive), Variables: &signedVars}

	require.False(t, hasReducibleSignTasks([]*model.WfTask{aggregate}, aggregate, "alice"), "单人审批没有加签子任务")
	require.True(t, hasReducibleSignTasks([]*model.WfTask{aggregate, sub}, aggregate, "alice"), "自己加签后才有可减的票")
	require.False(t, hasReducibleSignTasks([]*model.WfTask{aggregate, sub}, aggregate, "bob"), "别人加的签不可减")
	require.False(t, hasReducibleSignTasks([]*model.WfTask{aggregate, configuredSub}, aggregate, "alice"), "流程配置审批人不可减")
	require.False(t, hasReducibleSignTasks([]*model.WfTask{aggregate, doneSub}, aggregate, "alice"), "子任务已办结不可减")
	// 会签办理人持有子任务：看其父任务名下是否还有自己加签的在办子任务
	require.True(t, hasReducibleSignTasks([]*model.WfTask{aggregate, sub, doneSub}, sub, "alice"))
	require.False(t, hasReducibleSignTasks([]*model.WfTask{other}, aggregate, "alice"), "别的聚合行的子任务不算")
	require.False(t, hasReducibleSignTasks(nil, nil, "alice"))
}

// 撤回级联终止的跨节点任务 end_reason 带 withdrawn 前缀：并行分支在途票显示
// 「已作废（撤回）」而非「已终止」，与同节点作废票同口径。
func TestWithdraw_CrossNodeTaskArchivedWithWithdrawnReason(t *testing.T) {
	q := secFixDB(t)
	now := time.Now()

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{listener: func(_ context.Context, _ TaskEvent) {}},
	}
	taskSvc := &TaskServiceImpl{
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:      dao.NewHiTaskDAOWithQuery(q),
		workflowEngine: &withdrawProcEngineDouble{testEngineDouble{runtime: rs}, recallProcessFake{def: signTestDef}},
	}

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-wd-par", ProcessID: "proc-1", Name: "并行撤回单",
		Status: string(enums.InstanceStatusActive), TenantID: "t1",
		StartUserID: "starter", CreatedBy: "starter", CreatedAt: now,
	}))
	// 节点级撤回开关校验在实例行锁事务内读 wf_process（scope 连接），须落库
	// 定义行；引擎替身只服务锁外解析路径
	require.NoError(t, q.WfProcess.Create(&model.WfProcess{
		ID: "proc-1", ProcessKey: "sign-test", Name: "会签撤回", Version: 1,
		DefinitionJSON: signTestDef, Status: "active", PublishTime: now,
		TenantID: "t1", CreatedBy: "tester", CreatedAt: now,
	}))
	// 当前节点任务（撤回主目标）与并行分支另一节点任务同时在途
	for _, spec := range []struct{ id, defKey, assignee string }{
		{"t-cur", "a", "jia"},
		{"t-par", "b", "yi"},
	} {
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: spec.id, ProcessInstanceID: secFixStrPtr("inst-wd-par"), ProcessID: "proc-1",
			TaskDefKey: spec.defKey, Name: spec.defKey, TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusActive), Assignee: secFixStrPtr(spec.assignee),
			TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		}))
	}

	ctx := context.Background()
	require.NoError(t, taskSvc.WithdrawByInstance(ctx, Actor{UserID: "starter", TenantID: "t1"}, "inst-wd-par", "填错了"))

	// 并行分支任务归档 end_reason 带 withdrawn 前缀（撤回缘由透传），
	// 不再是固定文案「流程实例被终止」
	hiPar, err := q.WfHiTask.WithContext(ctx).Where(q.WfHiTask.ID.Eq("t-par")).First()
	require.NoError(t, err)
	require.NotNil(t, hiPar.EndReason)
	require.Equal(t, "withdrawn: 填错了", *hiPar.EndReason,
		"跨节点作废票应与同节点同口径（withdrawn 前缀 + 缘由）")
}

// 会签节点的配置审批人不能被普通参与人减光：减签只允许移除自己加签的子任务，
// 试图移除配置审批人按参数错误拒绝，节点与实例原样保持（不再支持减到 0 终止实例）。
func TestReduceSign_ConfiguredApproversCannotBeReduced(t *testing.T) {
	q := secFixDB(t)
	now := time.Now()

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &testEngineDouble{listener: func(_ context.Context, _ TaskEvent) {}},
	}
	svc := &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAOWithQuery(q),
		hiTaskDAO:       dao.NewHiTaskDAOWithQuery(q),
		taskAssigneeDAO: dao.NewTaskAssigneeDAOWithQuery(q),
		workflowEngine:  &withdrawProcEngineDouble{testEngineDouble{runtime: rs}, recallProcessFake{def: signTestDef}},
		idGenerator:     &testSeqIDGen{},
	}

	require.NoError(t, q.WfProcess.Create(&model.WfProcess{
		ID: "proc-1", ProcessKey: "sign-test", Name: "会签减签驳回单", Version: 1,
		DefinitionJSON: signTestDef, Status: "active", PublishTime: now,
		TenantID: "t1", CreatedBy: "tester", CreatedAt: now,
	}))
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-cs-zero", ProcessID: "proc-1", Name: "会签减签驳回单",
		Status: string(enums.InstanceStatusActive), TenantID: "t1",
		StartUserID: "wangqiang", CreatedBy: "wangqiang", CreatedAt: now,
	}))
	// 会签聚合行（approvalType=all）+ 两个无标记配置子任务
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-cs-zero", ProcessInstanceID: secFixStrPtr("inst-cs-zero"), ProcessID: "proc-1",
		TaskDefKey: "a", Name: "会签节点", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeCountersign),
		TenantID: "t1", CreatedBy: "system", CreatedAt: now,
	}))
	for _, uid := range []string{"alice", "bob"} {
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-cs-zero-" + uid, ProcessInstanceID: secFixStrPtr("inst-cs-zero"), ProcessID: "proc-1",
			TaskDefKey: "a", Name: "会签节点_" + uid, TaskType: constants.TaskTypeUserTask,
			ParentID: secFixStrPtr("t-cs-zero"), Status: string(enums.TaskStatusActive),
			Assignee: secFixStrPtr(uid), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		}))
	}

	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})
	err := svc.ReduceSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-cs-zero",
		[]string{"alice", "bob"}, "都退出会签")
	require.ErrorIs(t, err, ErrValidation, "配置审批人不能被减签")

	// 事务回滚：实例与两张子任务原样保留
	persisted, gerr := rs.instanceDAO.Get(ctx, "inst-cs-zero")
	require.NoError(t, gerr)
	require.NotNil(t, persisted, "减签被拒后实例应保持运行中")
	subs, gerr := svc.taskDAO.GetByParentID(ctx, "t-cs-zero")
	require.NoError(t, gerr)
	require.Len(t, subs, 2, "两张配置子任务都应保留")
}

// 加签子任务必须派发 assigned 事件：站内「等你审批」与飞书/钉钉/企微卡片扇出
// 都挂在 assigned 上，缺派发时被加签人收不到任何到达通知（只能靠待办列表发现）。
func TestAddSign_DispatchesAssignedEvents(t *testing.T) {
	svc, q := newSignTestSvc(t)
	var mu sync.Mutex
	var assignedTo [][]string
	svc.workflowEngine = &recallEngineDouble{
		testEngineDouble: testEngineDouble{
			listener: func(_ context.Context, evt TaskEvent) {
				if evt.Type == TaskEventAssigned {
					mu.Lock()
					assignedTo = append(assignedTo, append([]string(nil), evt.ToUsers...))
					mu.Unlock()
				}
			},
		},
		proc: recallProcessFake{def: signTestDef},
		q:    q,
	}
	signSeed(t, q, "inst-1")
	signSeedParentTask(t, q, "t-a", "inst-1", "alice", "")
	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "alice", TenantID: "t1", UserName: "甲"})

	require.NoError(t, svc.AddSign(ctx, Actor{UserID: "alice", TenantID: "t1"}, "t-a", []string{"carol", "dave"}, "补两位会审"))

	// DispatchTaskEvent 是 goroutine 异步派发，轮询等待两个事件落齐
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(assignedTo) == 2
	}, 2*time.Second, 10*time.Millisecond, "每位被加签人应各有一条 assigned 事件")

	mu.Lock()
	defer mu.Unlock()
	require.ElementsMatch(t, [][]string{{"carol"}, {"dave"}}, assignedTo)
}
