package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

// 全部出向路由悬空：switch 唯一分支 then 无出边，也没有 Default 边。
const danglingSwitchDSL = `{"ruleChain":{"id":"p-bad","name":"bad","root":true},"metadata":{"nodes":[
 {"id":"start","type":"startTask","name":"发起人","configuration":{"nodeAssigneeList":[]}},
 {"id":"sw","type":"switch","name":"条件路由","configuration":{"cases":[{"case":"msg.Days <= 2","then":"missing_branch"}]}},
 {"id":"end","type":"end","name":"结束"}
],"connections":[{"fromId":"start","toId":"sw","type":"Success"}]}}`

// 部分悬空：同一条分支悬空，但 Default 边健康——变量不命中悬空分支时仍可推进。
const partialDanglingSwitchDSL = `{"ruleChain":{"id":"p-part","name":"part","root":true},"metadata":{"nodes":[
 {"id":"sw","type":"switch","name":"条件路由","configuration":{"cases":[{"case":"msg.Days <= 2","then":"missing_branch"}]}},
 {"id":"end","type":"end","name":"结束"}
],"connections":[{"fromId":"sw","toId":"end","type":"Default"}]}}`

func seedStuckInstance(t *testing.T, ctx context.Context, rs *RuntimeServiceImpl, procID, def string) {
	t.Helper()
	db := rs.processDAO.Underlying().WfProcess.WithContext(ctx).UnderlyingDB()
	require.NoError(t, db.Exec(`INSERT INTO wf_process (id, process_key, name, version, definition_json, status, tenant_id, created_by, process_type, icon) VALUES (?,?,?,1,?, 'active', 't1', 'sys', 'main', '')`,
		procID, procID, procID, def).Error)
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, name, status, variables, current_activity, tenant_id, created_by, start_user_id) VALUES (?,?,?,'active','{}',?,'t1','sys','u1')`,
		"inst-"+procID, procID, procID, "sw").Error)
}

func TestRouteHealthOf(t *testing.T) {
	// 全部悬空：case 无出边 + 无 Default 边 → 无论变量取值都推进不了
	h := routeHealthOf(chainFromDSL(t, danglingSwitchDSL), "sw")
	require.Equal(t, 2, h.total, "case 与 Default 各计一条路由")
	require.Equal(t, 2, h.dangling)
	require.Equal(t, "missing_branch", h.firstDangling)
	require.True(t, h.certainlyStuck())

	// 部分悬空：Default 边健康 → 仍可驱动
	h = routeHealthOf(chainFromDSL(t, partialDanglingSwitchDSL), "sw")
	require.Equal(t, 2, h.total)
	require.Equal(t, 1, h.dangling)
	require.False(t, h.certainlyStuck())

	// 健康分支 + 无 Default 边：Default 缺失记为悬空，但不止一条路由
	okDSL := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"sw","type":"switch","name":"分支","configuration":{"cases":[{"case":"msg.a > 1","then":"br"}]}},
	 {"id":"br","type":"end","name":"结束"}
	],"connections":[{"fromId":"sw","toId":"br","type":"br"}]}}`
	h = routeHealthOf(chainFromDSL(t, okDSL), "sw")
	require.Equal(t, 2, h.total)
	require.Equal(t, 1, h.dangling)
	require.Equal(t, "Default", h.firstDangling)
	require.False(t, h.certainlyStuck())

	// 两条分支一条悬空 + Default 边健康：三选一悬空，可驱动
	twoCase := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"sw","type":"inclusive","name":"包容","configuration":{"cases":[{"case":"msg.a > 1","then":"b1"},{"case":"msg.a <= 1","then":"b2"}]}},
	 {"id":"b1","type":"end","name":"结束1"},{"id":"b2","type":"end","name":"结束2"},{"id":"d","type":"end","name":"默认"}
	],"connections":[{"fromId":"sw","toId":"b1","type":"b1"},{"fromId":"sw","toId":"d","type":"Default"}]}}`
	h = routeHealthOf(chainFromDSL(t, twoCase), "sw")
	require.Equal(t, 3, h.total)
	require.Equal(t, 1, h.dangling, "b2 没有对应出边")
	require.Equal(t, "b2", h.firstDangling)
	require.False(t, h.certainlyStuck())

	// Default 边指向已删除节点同样计入悬空
	badDefault := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"sw","type":"switch","name":"分支","configuration":{"cases":[]}},
	 {"id":"b1","type":"end","name":"结束"}
	],"connections":[{"fromId":"sw","toId":"ghost","type":"Default"}]}}`
	h = routeHealthOf(chainFromDSL(t, badDefault), "sw")
	require.Equal(t, 1, h.total)
	require.Equal(t, 1, h.dangling)
	require.Equal(t, "ghost", h.firstDangling)
	require.True(t, h.certainlyStuck(), "无 case 的 switch 只剩悬空的 Default 边")

	// 非条件节点：逐条出边核对 toId
	connDSL := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"start","type":"startTask","name":"发起人"},
	 {"id":"end","type":"end","name":"结束"}
	],"connections":[{"fromId":"start","toId":"ghost","type":"Success"}]}}`
	h = routeHealthOf(chainFromDSL(t, connDSL), "start")
	require.Equal(t, 1, h.total)
	require.Equal(t, 1, h.dangling)
	require.Equal(t, "ghost", h.firstDangling)
	require.True(t, h.certainlyStuck(), "唯一出边悬空")

	// 健康出边；无出边节点不算悬空；jsSwitch 不按 cases 体检，只看出边
	healthy := `{"ruleChain":{"id":"p","name":"p"},"metadata":{"nodes":[
	 {"id":"start","type":"startTask","name":"发起人"},
	 {"id":"js","type":"jsSwitch","name":"脚本分支","configuration":{"cases":[{"case":"x","then":"nowhere"}]}},
	 {"id":"end","type":"end","name":"结束"}
	],"connections":[{"fromId":"start","toId":"js","type":"Success"},{"fromId":"js","toId":"end","type":"Success"}]}}`
	h = routeHealthOf(chainFromDSL(t, healthy), "start")
	require.Equal(t, 1, h.total)
	require.Zero(t, h.dangling)
	require.Empty(t, h.firstDangling)
	h = routeHealthOf(chainFromDSL(t, healthy), "js")
	require.Equal(t, 1, h.total, "jsSwitch 的 cases 不参与体检")
	require.Zero(t, h.dangling)
	h = routeHealthOf(chainFromDSL(t, healthy), "end")
	require.Zero(t, h.total)
	require.False(t, h.certainlyStuck(), "无出边不算全部悬空")

	require.Equal(t, nodeRouteHealth{}, routeHealthOf(nil, "sw"))
	require.Equal(t, nodeRouteHealth{}, routeHealthOf(chainFromDSL(t, healthy), ""))
}

// 出向路由全部悬空的重驱必须在驱动前拦下：返回 ErrReDriveNoProgress 且不落新任务。
func TestReDriveProcessInstance_DanglingCaseRejectedWithoutWrite(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rs := newDelayRescueRS(q)
	ctx := context.Background()
	seedStuckInstance(t, ctx, rs, "p-bad", danglingSwitchDSL)

	err := rs.ReDriveProcessInstance(ctx, Actor{UserID: "u1", TenantID: "t1"}, "inst-p-bad")
	require.ErrorIs(t, err, ErrReDriveNoProgress)
	require.Contains(t, err.Error(), "missing_branch")

	var cnt int64
	require.NoError(t, q.WfTask.WithContext(ctx).UnderlyingDB().
		Raw("SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ?", "inst-p-bad").Scan(&cnt).Error)
	require.Zero(t, cnt, "全部悬空拦截前不得执行驱动/新增任务行")
}

// 部分悬空不拦：预检放行，交给真实驱动判定（真实驱动见 test/e2e 的重驱用例）。
func TestRouteHealthForNode_PartialDanglingNotStuck(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rs := newDelayRescueRS(q)
	ctx := context.Background()
	seedStuckInstance(t, ctx, rs, "p-part", partialDanglingSwitchDSL)

	h, err := rs.routeHealthForNode(ctx, "p-part", "sw")
	require.NoError(t, err)
	require.False(t, h.certainlyStuck())
	require.Equal(t, "missing_branch", h.firstDangling, "悬空目标保留给驱动后的诊断文案")
}

// 进展判定：节点自身的切面临时行在窗口内不算进展（重驱落空时那行只存活几毫秒，
// 轮询撞上会把空转误判成进展）；重建的人工任务、下游任务、换节点、离开 active 照算。
func TestReDriveProgressed(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rs := newDelayRescueRS(q)
	ctx := context.Background()
	db := q.WfTask.WithContext(ctx).UnderlyingDB()
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, name, status, variables, current_activity, tenant_id, created_by, start_user_id) VALUES ('inst-1','p-1','n','active','{}','sw','t1','sys','u1')`).Error)
	taskDAO := dao.NewTaskDAOWithQuery(q)
	seed := func(id, defKey, taskType, status string) {
		t.Helper()
		iid := "inst-1"
		require.NoError(t, taskDAO.Create(ctx, &model.WfTask{
			ID: id, ProcessInstanceID: &iid, ProcessID: "p-1", TaskDefKey: defKey, TaskType: taskType,
			Name: id, Status: status, TenantID: "t1", CreatedBy: "sys",
		}))
	}

	progressed, err := rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.False(t, progressed, "无任务无变化")

	seed("t-own", "sw", "switch", string(enums.TaskStatusPending))
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.False(t, progressed, "节点自身的切面临时行不算进展")
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", true)
	require.NoError(t, err)
	require.True(t, progressed, "窗口结束仍在办（delay 计时/子流程/服务节点执行中）算进展")

	require.NoError(t, db.Exec(`DELETE FROM wf_task WHERE process_instance_id='inst-1'`).Error)
	seed("t-user", "sw", "userTask", string(enums.TaskStatusPending))
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.True(t, progressed, "重驱重建的人工待办算进展")

	require.NoError(t, db.Exec(`DELETE FROM wf_task WHERE process_instance_id='inst-1'`).Error)
	seed("t-down", "next", "switch", string(enums.TaskStatusPending))
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.True(t, progressed, "下游节点的任务行算进展")

	require.NoError(t, db.Exec(`DELETE FROM wf_task WHERE process_instance_id='inst-1'`).Error)
	require.NoError(t, db.Exec(`UPDATE wf_instance SET current_activity='next' WHERE id='inst-1'`).Error)
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.True(t, progressed, "当前节点变化视为有进展")

	require.NoError(t, db.Exec(`UPDATE wf_instance SET status='completed' WHERE id='inst-1'`).Error)
	progressed, err = rs.reDriveProgressed(ctx, "inst-1", "sw", false)
	require.NoError(t, err)
	require.True(t, progressed, "实例离开 active 视为有进展")
}

// verifyReDriveProgress 的轮询：无进展等满窗口返回 ErrReDriveNoProgress；下游待办
// 出现即返回；ctx 取消原样返回取消原因。
func TestVerifyReDriveProgress(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rs := newDelayRescueRS(q)
	ctx := context.Background()
	db := q.WfTask.WithContext(ctx).UnderlyingDB()
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, name, status, variables, current_activity, tenant_id, created_by, start_user_id) VALUES ('inst-1','p-1','n','active','{}','sw','t1','sys','u1')`).Error)

	start := time.Now()
	err := rs.verifyReDriveProgress(ctx, "inst-1", "sw")
	require.ErrorIs(t, err, ErrReDriveNoProgress)
	require.GreaterOrEqual(t, time.Since(start), reDriveSettleWindow, "无进展须等满窗口")

	iid := "inst-1"
	require.NoError(t, dao.NewTaskDAOWithQuery(q).Create(ctx, &model.WfTask{
		ID: "t-pending", ProcessInstanceID: &iid, ProcessID: "p-1", TaskDefKey: "u", TaskType: "userTask",
		Name: "审批", Status: string(enums.TaskStatusPending), TenantID: "t1", CreatedBy: "sys",
	}))
	start = time.Now()
	require.NoError(t, rs.verifyReDriveProgress(ctx, "inst-1", "sw"), "有待办视为有进展")
	require.Less(t, time.Since(start), reDriveSettleWindow, "快路径不必等满窗口")

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	err = rs.verifyReDriveProgress(cctx, "inst-1", "sw")
	require.ErrorIs(t, err, context.Canceled)
}

// hasPendingStarterResubmit 只认 active 的待修改任务，不应被同实例已完成任务干扰。
func TestHasPendingStarterResubmit(t *testing.T) {
	q := newDelayRescueTestDB(t)
	rs := newDelayRescueRS(q)
	ctx := context.Background()
	db := q.WfTask.WithContext(ctx).UnderlyingDB()
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, name, status, variables, current_activity, tenant_id, created_by, start_user_id) VALUES ('inst-2','p-1','n','active','{}','u','t1','sys','u1')`).Error)

	vars := `{"_starterResubmit":"退回原因"}`
	require.NoError(t, db.Exec(`INSERT INTO wf_task (id, process_instance_id, process_id, task_def_key, task_type, name, status, variables, tenant_id, created_by) VALUES ('t-done','inst-2','p-1','u','userTask','待修改','completed',?,'t1','sys')`, vars).Error)
	pending, err := rs.hasPendingStarterResubmit(ctx, "inst-2")
	require.NoError(t, err)
	require.False(t, pending, "completed 的待修改任务不算在办")

	require.NoError(t, db.Exec(`INSERT INTO wf_task (id, process_instance_id, process_id, task_def_key, task_type, name, status, variables, tenant_id, created_by) VALUES ('t-active','inst-2','p-1','u','userTask','待修改','active',?,'t1','sys')`, vars).Error)
	pending, err = rs.hasPendingStarterResubmit(ctx, "inst-2")
	require.NoError(t, err)
	require.True(t, pending)
}
