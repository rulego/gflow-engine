// analyzeForkResume 的决策用例：带内存库，按流程定义 + 任务行直接断言
// skip / single / multi 与恢复请求。驱动与合流的端到端行为见 test/e2e 的网关用例。
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/gflow-engine/utils/lock"
	"github.com/rulego/rulego/api/types"
)

var forkResumeDBSeq int64

// instanceDDL 实例表（运行表与归档表同构）
func instanceDDL(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		id TEXT PRIMARY KEY, process_id TEXT NOT NULL, business_key TEXT, name TEXT NOT NULL,
		start_user_id TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, variables TEXT, current_activity TEXT,
		priority INTEGER NOT NULL DEFAULT 50, parent_id TEXT, tenant_id TEXT NOT NULL, created_by TEXT NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_by TEXT, updated_at DATETIME,
		end_reason TEXT, duration INTEGER, ended_at DATETIME, UNIQUE (tenant_id, business_key))`, table)
}

// forkResumeFixture 流程定义落库的 analyzeForkResume 夹具，任务行按需播种
type forkResumeFixture struct {
	t         *testing.T
	db        *gorm.DB
	q         *query.Query
	rs        *RuntimeServiceImpl
	processID string
	instID    string
}

func newForkResumeFixture(t *testing.T, defJSON string) *forkResumeFixture {
	t.Helper()
	seq := atomic.AddInt64(&forkResumeDBSeq, 1)
	db := testdb.Open(t, fmt.Sprintf("file:fork_resume_%d?mode=memory&cache=shared&_busy_timeout=30000", seq),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	testdb.CreateTables(t, db, []string{
		`CREATE TABLE IF NOT EXISTS wf_task (
			id TEXT PRIMARY KEY, process_instance_id TEXT, process_id TEXT, parent_id TEXT,
			task_def_key TEXT, name TEXT, task_type TEXT, description TEXT, status TEXT,
			assignee TEXT, owner TEXT, due_date DATETIME, priority INTEGER, form_key TEXT,
			variables TEXT, claimed_at DATETIME, sequence_order INTEGER, approval_type TEXT,
			approval_rule TEXT, delegate_from TEXT, delegate_reason TEXT, delegate_time DATETIME,
			ended_at DATETIME, comment TEXT, end_reason TEXT, duration INTEGER,
			tenant_id TEXT, created_by TEXT, created_at DATETIME, updated_by TEXT, updated_at DATETIME
		)`,
		`CREATE TABLE IF NOT EXISTS wf_process (
			id TEXT PRIMARY KEY, process_key TEXT NOT NULL, name TEXT NOT NULL,
			version INTEGER NOT NULL DEFAULT 1, category TEXT, description TEXT,
			definition_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
			publish_time DATETIME, tenant_id TEXT NOT NULL, created_by TEXT,
			created_at DATETIME, updated_by TEXT, updated_at DATETIME, ext TEXT,
			process_type TEXT, icon TEXT
		)`,
		instanceDDL("wf_instance"),
		instanceDDL("wf_hi_instance"),
	}...)
	q := query.Use(db)
	f := &forkResumeFixture{t: t, db: db, q: q, processID: fmt.Sprintf("proc-%d", seq), instID: fmt.Sprintf("inst-%d", seq)}
	f.rs = &RuntimeServiceImpl{
		processDAO:    dao.NewProcessDAOWithQuery(q),
		taskDAO:       dao.NewTaskDAOWithQuery(q),
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
	}
	require.NoError(t, dao.NewProcessDAOWithQuery(q).Create(context.Background(), &model.WfProcess{
		ID: f.processID, ProcessKey: f.processID, Name: "t", Version: 1,
		DefinitionJSON: defJSON, Status: "active", TenantID: "t1", CreatedBy: "tester",
	}))
	InvalidateForkGraphCache(f.processID)
	return f
}

// completedRow 一张已完成的行
func completedRow() func(*model.WfTask) {
	approved := string(enums.ApprovalResultApproved)
	return func(task *model.WfTask) {
		task.Status = string(enums.TaskStatusCompleted)
		task.EndReason = &approved
	}
}

func statusRow(status string) func(*model.WfTask) {
	return func(task *model.WfTask) { task.Status = status }
}

func rejectedRow() func(*model.WfTask) {
	rejected := string(enums.ApprovalResultRejected)
	return func(task *model.WfTask) {
		task.Status = string(enums.TaskStatusCompleted)
		task.EndReason = &rejected
	}
}

func rowVars(vars string) func(*model.WfTask) {
	return func(task *model.WfTask) { task.Variables = strPtr(vars) }
}

// seed 播种一条任务行；mut 依次改写
func (f *forkResumeFixture) seed(id, defKey, taskType string, mut ...func(*model.WfTask)) {
	f.t.Helper()
	now := time.Now()
	instID := f.instID
	task := &model.WfTask{
		ID: f.instID + "-" + id, ProcessInstanceID: &instID, ProcessID: f.processID,
		TaskDefKey: defKey, Name: defKey, TaskType: taskType,
		Status: string(enums.TaskStatusActive), Variables: strPtr(`{}`),
		CreatedAt: now, UpdatedAt: &now, CreatedBy: "sys", TenantID: "t1",
	}
	for _, m := range mut {
		m(task)
	}
	require.NoError(f.t, dao.NewTaskDAOWithQuery(f.q).Create(context.Background(), task))
}

// approve 节点下一条已通过的审批行
func (f *forkResumeFixture) approve(defKey string) {
	f.seed("done-"+defKey, defKey, constants.TaskTypeUserTask, completedRow())
}

// settle 把 active 播种的在途行置为已通过（同一张票完成，不新增行）
func (f *forkResumeFixture) settle(defKey string) {
	f.t.Helper()
	approved := string(enums.ApprovalResultApproved)
	now := time.Now()
	require.NoError(f.t, dao.NewTaskDAOWithQuery(f.q).Update(context.Background(), &model.WfTask{
		ID: f.instID + "-active-" + defKey, Status: string(enums.TaskStatusCompleted), EndReason: &approved, EndedAt: &now,
	}))
}

// active 节点下一条在途审批行
func (f *forkResumeFixture) active(defKey string) {
	f.seed("active-"+defKey, defKey, constants.TaskTypeUserTask, statusRow(string(enums.TaskStatusActive)))
}

// done 非 userTask 节点执行完成留下的行
func (f *forkResumeFixture) done(defKey, taskType string) {
	f.seed("done-"+defKey, defKey, taskType, completedRow())
}

// subProcessChild 播种一个子流程定义（childKey 即节点 targetId）并登记映射，再按
// status 落一个归属 nodeKey 的子实例：空串在跑（运行表），否则为已归档的终态
func (f *forkResumeFixture) subProcessChild(nodeKey, childKey, status string) {
	f.t.Helper()
	ctx := context.Background()
	childProcID := f.processID + "-" + childKey
	require.NoError(f.t, dao.NewProcessDAOWithQuery(f.q).Create(ctx, &model.WfProcess{
		ID: childProcID, ProcessKey: childKey, Name: childKey, Version: 1,
		DefinitionJSON: "{}", Status: "active", TenantID: "t1", CreatedBy: "tester",
	}))
	f.rs.subProcessTargets.Store("t1|"+childKey, childProcID)
	if status == "" {
		status = string(enums.InstanceStatusActive)
	}
	vars, err := json.Marshal(map[string]interface{}{constants.VarsSubProcessParentNode: nodeKey})
	require.NoError(f.t, err)
	table := "wf_instance"
	if enums.IsTerminalInstanceStatus(enums.InstanceStatus(status)) {
		table = "wf_hi_instance"
	}
	require.NoError(f.t, f.db.Exec(fmt.Sprintf(
		"INSERT INTO %s (id, process_id, name, status, variables, parent_id, tenant_id, created_by) VALUES (?, ?, 'n', ?, ?, ?, 't1', 'u')", table),
		"child-"+childKey, childProcID, status, string(vars), f.instID).Error)
}

func (f *forkResumeFixture) analyze(startNodeId string) (*forkResumeOutcome, error) {
	f.t.Helper()
	inst := &model.WfInstance{ID: f.instID, ProcessID: f.processID, TenantID: "t1",
		CreatedBy: "starter", Variables: strPtr(`{}`)}
	InvalidateForkGraphCache(f.processID)
	return f.rs.analyzeForkResume(context.Background(), inst, startNodeId)
}

// reqOf 按 NodeId 取恢复请求
func reqOf(t *testing.T, outcome *forkResumeOutcome, nodeId string) types.NodeRequest {
	t.Helper()
	for _, r := range outcome.reqs {
		if r.NodeId == nodeId {
			return r
		}
	}
	t.Fatalf("no restore request for node %s in %+v", nodeId, outcome.reqs)
	return types.NodeRequest{}
}

// assertReentry 重入节点本体的请求：空关系切片（保住 LCA 父上下文）
func assertReentry(t *testing.T, req types.NodeRequest, nodeId string) {
	t.Helper()
	assert.Equal(t, nodeId, req.NodeId)
	assert.Equal(t, []string{}, req.RelationTypes, "re-entry must keep the empty (non-nil) relation slice")
	assert.Empty(t, req.Msg.GetMetadata().GetValue(constants.KeyForkResumeHop))
}

// assertHop 越过节点续流的请求
func assertHop(t *testing.T, req types.NodeRequest, nodeId string) {
	t.Helper()
	assert.Equal(t, nodeId, req.NodeId)
	assert.Equal(t, []string{types.Success}, req.RelationTypes)
	assert.Equal(t, nodeId, req.Msg.GetMetadata().GetValue(constants.KeyForkResumeHop))
}

// ---------------------------------------------------------------------------
// 基础两分支
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_TwoBranches(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	t.Run("both pending: skip", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.active("a")
		f.active("b")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"a", "b"}, outcome.pendingBranches, "both branches are unsettled")
	})

	t.Run("sibling pending: skip", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.active("b")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"b"}, outcome.pendingBranches)
	})

	t.Run("all settled: multi with per-branch re-entry", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 2)
		assertReentry(t, reqOf(t, outcome, "a"), "a")
		assertReentry(t, reqOf(t, outcome, "b"), "b")
		for _, r := range outcome.reqs {
			assert.Equal(t, f.instID, r.Msg.GetMetadata().GetValue(constants.KeyInstanceID))
			assert.Equal(t, "1", r.Msg.GetMetadata().GetValue(constants.KeyForkResume))
			assert.Empty(t, r.Msg.GetMetadata().GetValue(constants.KeyTaskID))
		}
	})
}

func TestAnalyzeForkResume_StartOutsideBranchIsSingle(t *testing.T) {
	// fork → [a, b] → join → tail → end：合流之后的节点不受网关管辖
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false},
			{"join1", "join", false}, {"tail", "userTask", false}, {"end", "end", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}, {"join1", "tail"}, {"tail", "end"}},
	)
	f := newForkResumeFixture(t, def)
	f.approve("a")
	f.approve("b")
	f.active("tail")
	outcome, err := f.analyze("tail")
	require.NoError(t, err)
	assert.Equal(t, forkResumeSingle, outcome.decision, "post-join node takes the plain single-node path")

	// join 之后还有在途任务不影响分支了结判定
	outcome, err = f.analyze("a")
	require.NoError(t, err)
	assert.Equal(t, forkResumeMulti, outcome.decision)
}

func TestAnalyzeForkResume_NestedGatewayRejected(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"fork2", "fork", false},
			{"c", "userTask", false}, {"d", "userTask", false}, {"join2", "join", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "fork2"}, {"fork2", "c"}, {"fork2", "d"},
			{"c", "join2"}, {"d", "join2"}, {"join2", "join1"}, {"a", "join1"}},
	)
	f := newForkResumeFixture(t, def)
	f.active("a")
	_, err := f.analyze("a")
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrUnsupportedForkTopology))
}

// ---------------------------------------------------------------------------
// 混用分支
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_MixedBranches(t *testing.T) {
	// fork → [a, cc] → join
	mixed := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"cc", "ccTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "cc"}, {"a", "join1"}, {"cc", "join1"}},
	)
	t.Run("sync branch is not pending", func(t *testing.T) {
		f := newForkResumeFixture(t, mixed)
		f.active("a")
		f.done("cc", constants.TaskTypeCCTask)
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"a"}, outcome.pendingBranches)
	})

	t.Run("approval settled: restore only the suspend branch", func(t *testing.T) {
		f := newForkResumeFixture(t, mixed)
		f.approve("a")
		f.done("cc", constants.TaskTypeCCTask)
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 1, "sync-only branch must not be re-driven")
		assertReentry(t, outcome.reqs[0], "a")
	})

	// 设计器允许留空分支：fork → join 直连
	t.Run("empty branch", func(t *testing.T) {
		empty := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "a"}, {"fork1", "join1"}, {"a", "join1"}},
		)
		f := newForkResumeFixture(t, empty)
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 1)
		assertReentry(t, outcome.reqs[0], "a")
	})

	t.Run("in-flight sync node keeps the branch pending", func(t *testing.T) {
		// fork → [x(异步 AI 在途) → a, b]：a 还没走到，但 x 没完成，分支未了结
		asyncAgent := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"x", "aiAgent", true}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "x"}, {"x", "a"}, {"a", "join1"}, {"fork1", "b"}, {"b", "join1"}},
		)
		f := newForkResumeFixture(t, asyncAgent)
		f.seed("run-x", "x", constants.NodeTypeAIAgent, statusRow(string(enums.TaskStatusPending)))
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"x"}, outcome.pendingBranches)
	})
}

// ---------------------------------------------------------------------------
// 起始节点自身要推进：只重入本节点
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_SequentialApprovalInBranch(t *testing.T) {
	// fork → [s(顺序审批), b] → join
	def := rawChainDef(
		[]string{chainNode("fork1", "fork", `{}`), chainNode("s", "userTask", `{"approveMode":"sequential"}`),
			chainNode("b", "userTask", `{"approveMode":"single"}`), chainNode("join1", "join", `{"timeout":1}`)},
		[][3]string{{"fork1", "s", "Success"}, {"fork1", "b", "Success"}, {"s", "join1", "Success"}, {"b", "join1", "Success"}},
	)
	twoApprovers := `{"_sequentialAssignees":["u1","u2"]}`

	t.Run("first approver done: single to create the next ticket", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.seed("u1", "s", constants.TaskTypeUserTask, completedRow(), rowVars(twoApprovers))
		f.active("b")
		outcome, err := f.analyze("s")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSingle, outcome.decision,
			"rows are settled but the node is not done: re-enter it instead of skipping")
	})

	t.Run("all approvers done, sibling pending: skip", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.seed("u1", "s", constants.TaskTypeUserTask, completedRow(), rowVars(twoApprovers))
		f.seed("u2", "s", constants.TaskTypeUserTask, completedRow(), rowVars(twoApprovers))
		f.active("b")
		outcome, err := f.analyze("s")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"b"}, outcome.pendingBranches)
	})

	t.Run("all approvers done, sibling settled: multi", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.seed("u1", "s", constants.TaskTypeUserTask, completedRow(), rowVars(twoApprovers))
		f.seed("u2", "s", constants.TaskTypeUserTask, completedRow(), rowVars(twoApprovers))
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertReentry(t, reqOf(t, outcome, "s"), "s")
	})

	t.Run("assignee cache missing: still re-enter", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.seed("u1", "s", constants.TaskTypeUserTask, completedRow())
		f.active("b")
		outcome, err := f.analyze("s")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSingle, outcome.decision)
	})

	t.Run("single-approval node with settled rows needs no re-entry", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.approve("b")
		f.active("s")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
	})
}

func TestSequentialApprovalPending(t *testing.T) {
	seq := &forkGraph{nodeType: map[string]string{"s": "userTask"}, nodeConfig: map[string]types.Configuration{
		"s": {"approveMode": "sequential"},
	}}
	single := &forkGraph{nodeType: map[string]string{"s": "userTask"}, nodeConfig: map[string]types.Configuration{
		"s": {"approveMode": "single"},
	}}
	u1 := &model.WfTask{Status: string(enums.TaskStatusCompleted), Variables: strPtr(`{"_sequentialAssignees":["u1","u2","u3"]}`)}
	u2 := &model.WfTask{Status: string(enums.TaskStatusCompleted), Variables: strPtr(`{"_sequentialAssignees":["u1","u2","u3"]}`)}
	subTask := &model.WfTask{Status: string(enums.TaskStatusActive), ParentID: strPtr("p1")}

	assert.False(t, sequentialApprovalPending(seq, "s", nil), "no rows: nothing completed yet")
	assert.False(t, sequentialApprovalPending(seq, "s", []*model.WfTask{u1, {Status: string(enums.TaskStatusActive)}}),
		"an active ticket means the node is simply waiting")
	assert.True(t, sequentialApprovalPending(seq, "s", []*model.WfTask{u1}), "2 approvers left")
	assert.True(t, sequentialApprovalPending(seq, "s", []*model.WfTask{u1, u2}), "1 approver left")
	assert.False(t, sequentialApprovalPending(seq, "s", []*model.WfTask{u1, u2, {Status: string(enums.TaskStatusCompleted),
		Variables: strPtr(`{"_sequentialAssignees":["u1","u2","u3"]}`)}}), "all approvers done")
	assert.True(t, sequentialApprovalPending(seq, "s", []*model.WfTask{u1, subTask}), "countersign-style sub rows are ignored")
	assert.False(t, sequentialApprovalPending(single, "s", []*model.WfTask{u1}), "not a sequential node")
	assert.True(t, sequentialApprovalPending(seq, "s", []*model.WfTask{{Status: string(enums.TaskStatusCompleted), Variables: strPtr(`not json`)}}),
		"unreadable cache falls back to re-entry")
}

func TestAnalyzeForkResume_RejectInBranchRunsImmediately(t *testing.T) {
	// fork → [a, b] → join：a 被驳回、b 仍在途。驳回策略（终止/回退）必须立即执行，
	// 不能等 b 审批后才处理。
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	f := newForkResumeFixture(t, def)
	f.seed("rej", "a", constants.TaskTypeUserTask, rejectedRow())
	f.active("b")
	outcome, err := f.analyze("a")
	require.NoError(t, err)
	assert.Equal(t, forkResumeSingle, outcome.decision)

	// 会签一票否决：驳回汇总在父聚合行上
	rejected := string(enums.ApprovalResultRejected)
	assert.True(t, rowsHaveRejected([]*model.WfTask{
		{Status: string(enums.TaskStatusCompleted), EndReason: &rejected},
		{Status: string(enums.TaskStatusActive)},
	}))
	assert.False(t, rowsHaveRejected([]*model.WfTask{
		{Status: string(enums.TaskStatusCompleted), EndReason: &rejected, ParentID: strPtr("parent")},
	}), "a sub-task row alone does not decide the node")
	approved := string(enums.ApprovalResultApproved)
	assert.False(t, rowsHaveRejected([]*model.WfTask{{Status: string(enums.TaskStatusCompleted), EndReason: &approved}}))
	assert.False(t, rowsHaveRejected(nil))
}

func TestAnalyzeForkResume_UnreachedSuspendReentersStartNode(t *testing.T) {
	// fork → [a → x, b] → join：a 审批通过后 x 才会创建。不重入 a，x 要等 b 也
	// 审批完才出现，并行分支退化成串行。
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"x", "userTask", false},
			{"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"a", "x"}, {"x", "join1"}, {"fork1", "b"}, {"b", "join1"}},
	)
	f := newForkResumeFixture(t, def)
	f.approve("a")
	f.active("b")
	outcome, err := f.analyze("a")
	require.NoError(t, err)
	assert.Equal(t, forkResumeSingle, outcome.decision, "re-drive a so the chain advances to x")

	// x 已创建且在途、b 也审完：分支未了结
	f.active("x")
	f.settle("b")
	outcome, err = f.analyze("b")
	require.NoError(t, err)
	assert.Equal(t, forkResumeSkip, outcome.decision)
	assert.Equal(t, []string{"x"}, outcome.pendingBranches)

	// 全部完成：从分支最后一个挂起节点 x 重入
	f.settle("x")
	outcome, err = f.analyze("x")
	require.NoError(t, err)
	assert.Equal(t, forkResumeMulti, outcome.decision)
	assertReentry(t, reqOf(t, outcome, "x"), "x")
}

// ---------------------------------------------------------------------------
// 分支内条件路由
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_ConditionalRoutingInBranch(t *testing.T) {
	// fork → [sw → {a1(case), a2(default)}, b] → join
	def := rawChainDef(
		[]string{chainNode("fork1", "fork", `{}`), chainNode("sw", "switch", `{"cases":[{"case":"msg.days > 3","then":"a1"}]}`),
			chainNode("a1", "userTask", `{"approveMode":"single"}`), chainNode("a2", "userTask", `{"approveMode":"single"}`),
			chainNode("b", "userTask", `{"approveMode":"single"}`), chainNode("join1", "join", `{"timeout":1}`)},
		[][3]string{{"fork1", "sw", "Success"}, {"fork1", "b", "Success"},
			{"sw", "a1", "a1"}, {"sw", "a2", "Default"},
			{"a1", "join1", "Success"}, {"a2", "join1", "Success"}, {"b", "join1", "Success"}},
	)
	t.Run("case branch taken", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.done("sw", constants.NodeTypeSwitch)
		f.approve("a1")
		f.active("b")
		outcome, err := f.analyze("a1")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"b"}, outcome.pendingBranches,
			"the untaken default branch has no rows and must not count as pending")

		f.settle("b")
		outcome, err = f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 2)
		assertReentry(t, reqOf(t, outcome, "a1"), "a1")
		assertReentry(t, reqOf(t, outcome, "b"), "b")
	})

	t.Run("default branch taken", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.done("sw", constants.NodeTypeSwitch)
		f.approve("a2")
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertReentry(t, reqOf(t, outcome, "a2"), "a2")
	})

	t.Run("sync-only route", func(t *testing.T) {
		// fork → [sw → {case: cc}, b] → join：条件分支里只有同步节点，整条分支按同步分支处理
		syncDef := rawChainDef(
			[]string{chainNode("fork1", "fork", `{}`), chainNode("sw", "switch", `{"cases":[{"case":"msg.days > 3","then":"cc"}]}`),
				chainNode("cc", "ccTask", `{"ccUserIds":["u"]}`), chainNode("b", "userTask", `{"approveMode":"single"}`),
				chainNode("join1", "join", `{"timeout":1}`)},
			[][3]string{{"fork1", "sw", "Success"}, {"fork1", "b", "Success"},
				{"sw", "cc", "cc"}, {"sw", "join1", "Default"},
				{"cc", "join1", "Success"}, {"b", "join1", "Success"}},
		)
		f := newForkResumeFixture(t, syncDef)
		f.done("sw", constants.NodeTypeSwitch)
		f.done("cc", constants.TaskTypeCCTask)
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 1, "the conditional sync branch is not re-driven")
		assertReentry(t, outcome.reqs[0], "b")
	})
}

// ---------------------------------------------------------------------------
// 恢复入口：不重跑已执行的节点
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_RestoreEntryNeverReexecutes(t *testing.T) {
	t.Run("delay tail already fired: hop over it", func(t *testing.T) {
		// fork → [a → d, b] → join：审批通过后分支自行推进，延时已经走完
		def := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"d", "delay", false},
				{"b", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "a"}, {"a", "d"}, {"d", "join1"}, {"fork1", "b"}, {"b", "join1"}},
		)
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.done("d", constants.TaskTypeDelay)
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertHop(t, reqOf(t, outcome, "d"), "d")
		assertReentry(t, reqOf(t, outcome, "b"), "b")
	})

	t.Run("sync tail already executed: hop over it", func(t *testing.T) {
		// fork → [a → d → svc, b] → join
		def := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"d", "delay", false},
				{"svc", "serviceTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "a"}, {"a", "d"}, {"d", "svc"}, {"svc", "join1"}, {"fork1", "b"}, {"b", "join1"}},
		)
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.done("d", constants.TaskTypeDelay)
		f.done("svc", constants.NodeTypeServiceTask)
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertHop(t, reqOf(t, outcome, "svc"), "svc")
	})

	t.Run("sync tail not executed: re-drive the last suspend node", func(t *testing.T) {
		// fork → [a → cc, b] → join：抄送要到合流时才发
		def := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"cc", "ccTask", false},
				{"b", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "a"}, {"a", "cc"}, {"cc", "join1"}, {"fork1", "b"}, {"b", "join1"}},
		)
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertReentry(t, reqOf(t, outcome, "a"), "a")
	})

	t.Run("delay still waiting: branch pending", func(t *testing.T) {
		def := buildChainJSON(t,
			[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"d", "delay", false},
				{"b", "userTask", false}, {"join1", "join", false}},
			[][2]string{{"fork1", "a"}, {"a", "d"}, {"d", "join1"}, {"fork1", "b"}, {"b", "join1"}},
		)
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.seed("wait-d", "d", constants.TaskTypeDelay, statusRow(string(enums.TaskStatusPending)))
		f.approve("b")
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"d"}, outcome.pendingBranches)
	})
}

// ---------------------------------------------------------------------------
// 包容分支
// ---------------------------------------------------------------------------

func TestAnalyzeForkResume_Inclusive(t *testing.T) {
	// inc → [a, b] → join
	def := buildChainJSON(t,
		[][3]interface{}{{"inc1", "inclusive", false}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"inc1", "a"}, {"inc1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	t.Run("single branch activated", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 1, "not-activated branch must not be executed by the restore")
		assertReentry(t, outcome.reqs[0], "a")
	})

	t.Run("both activated, one pending", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.approve("a")
		f.active("b")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"b"}, outcome.pendingBranches)
	})
}

// fork → [a, s(子流程)] → join：子流程节点挂起期间任务行一直是 pending，子实例结束后
// 也要等重入才由切面完成。了结与否按子实例状态判定，与是哪个节点触发分析无关。
func TestAnalyzeForkResume_SubProcessInBranch(t *testing.T) {
	def := rawChainDef(
		[]string{chainNode("fork1", "fork", `{}`), chainNode("a", "userTask", `{}`),
			chainNode("s", "subProcess", `{"targetId":"child-key"}`), chainNode("join1", "join", `{}`)},
		[][3]string{{"fork1", "a", "Success"}, {"fork1", "s", "Success"}, {"a", "join1", "Success"}, {"s", "join1", "Success"}},
	)
	withChild := func(t *testing.T, childStatus string) *forkResumeFixture {
		f := newForkResumeFixture(t, def)
		f.subProcessChild("s", "child-key", childStatus)
		f.seed("pending-s", "s", constants.NodeTypeSubProcess, statusRow(string(enums.TaskStatusPending)))
		return f
	}

	t.Run("child still running: branch unsettled", func(t *testing.T) {
		f := withChild(t, string(enums.InstanceStatusActive))
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"s"}, outcome.pendingBranches)
	})

	t.Run("child completed, approval still pending: wait for it", func(t *testing.T) {
		f := withChild(t, string(enums.InstanceStatusCompleted))
		f.active("a")
		outcome, err := f.analyze("s")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"a"}, outcome.pendingBranches, "the pending row of the finished sub-process is not a pending branch")
	})

	t.Run("child completed, triggered by the sibling approval: multi", func(t *testing.T) {
		f := withChild(t, string(enums.InstanceStatusCompleted))
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		require.Len(t, outcome.reqs, 2)
		assertReentry(t, reqOf(t, outcome, "a"), "a")
		subReq := reqOf(t, outcome, "s")
		assertReentry(t, subReq, "s")
		// 重入子流程沿用它在途的任务行，切面不再另建一行
		assert.Equal(t, f.instID+"-pending-s", subReq.Msg.GetMetadata().GetValue(constants.KeyTaskID))
	})

	t.Run("child terminated: never counted as settled", func(t *testing.T) {
		f := withChild(t, string(enums.InstanceStatusTerminated))
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"s"}, outcome.pendingBranches)
	})

	t.Run("no child instance resolvable: branch unsettled", func(t *testing.T) {
		f := newForkResumeFixture(t, def)
		f.seed("pending-s", "s", constants.NodeTypeSubProcess, statusRow(string(enums.TaskStatusPending)))
		f.approve("a")
		outcome, err := f.analyze("a")
		require.NoError(t, err)
		assert.Equal(t, forkResumeSkip, outcome.decision)
		assert.Equal(t, []string{"s"}, outcome.pendingBranches)
	})
}

// ---------------------------------------------------------------------------
// 引擎自己的 join 放行：分支里只有延时/同步节点时不做恢复
// ---------------------------------------------------------------------------

// fork → [a(延时), b(抄送)] → join：两条分支的消息都送到启动那一轮驱动里的 join，
// 再恢复会让 join 之后的节点重复执行。有审批/子流程（或同步 AI 转人工兜底）时 join
// 等不到它们的消息，才需要恢复。
func TestAnalyzeForkResume_NaturalJoin(t *testing.T) {
	def := rawChainDef(
		[]string{chainNode("fork1", "fork", `{}`), chainNode("a", "delay", `{}`), chainNode("b", "ccTask", `{}`),
			chainNode("join1", "join", `{}`)},
		[][3]string{{"fork1", "a", "Success"}, {"fork1", "b", "Success"}, {"a", "join1", "Success"}, {"b", "join1", "Success"}},
	)
	f := newForkResumeFixture(t, def)
	f.done("a", constants.TaskTypeDelay)
	f.done("b", constants.TaskTypeCCTask)
	outcome, err := f.analyze("a")
	require.NoError(t, err)
	assert.Equal(t, forkResumeNatural, outcome.decision, "a delay-only gateway is released by the running join")
	assert.Empty(t, outcome.reqs)

	aiDef := func(async bool) string {
		cfg := `{}`
		if async {
			cfg = `{"async":true}`
		}
		return rawChainDef(
			[]string{chainNode("fork1", "fork", `{}`), chainNode("ai", "aiAgent", cfg), chainNode("b", "delay", `{}`),
				chainNode("join1", "join", `{}`)},
			[][3]string{{"fork1", "ai", "Success"}, {"fork1", "b", "Success"}, {"ai", "join1", "Success"}, {"b", "join1", "Success"}},
		)
	}
	t.Run("sync ai without fallback resumes in the running drive", func(t *testing.T) {
		f := newForkResumeFixture(t, aiDef(false))
		f.done("ai", constants.NodeTypeAIAgent)
		f.done("b", constants.TaskTypeDelay)
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeNatural, outcome.decision)
	})
	t.Run("sync ai with a human fallback task needs the restore", func(t *testing.T) {
		f := newForkResumeFixture(t, aiDef(false))
		f.done("ai", constants.NodeTypeAIAgent)
		f.seed("fallback-ai", "ai", constants.TaskTypeUserTask, completedRow())
		f.done("b", constants.TaskTypeDelay)
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeMulti, outcome.decision)
		assertReentry(t, reqOf(t, outcome, "ai"), "ai")
	})
	t.Run("async ai never gates the branch", func(t *testing.T) {
		f := newForkResumeFixture(t, aiDef(true))
		f.done("ai", constants.NodeTypeAIAgent)
		f.seed("fallback-ai", "ai", constants.TaskTypeUserTask, completedRow())
		f.done("b", constants.TaskTypeDelay)
		outcome, err := f.analyze("b")
		require.NoError(t, err)
		assert.Equal(t, forkResumeNatural, outcome.decision)
	})
}

// natural-join 复核：每条已了结的分支都要有一条送进 join 的请求（join 按前驱收齐
// 才放行），只有同步节点的分支越过路径末节点；join 之后有没有节点执行过决定它是否
// 已放行。
func TestNaturalJoinCheck_RequestsAndRelease(t *testing.T) {
	def := rawChainDef(
		[]string{chainNode("fork1", "fork", `{}`), chainNode("a", "userTask", `{"approveMode":"single"}`),
			chainNode("b", "delay", `{}`), chainNode("c", "ccTask", `{}`), chainNode("join1", "join", `{}`),
			chainNode("end", "end", `{}`), chainNode("fx", "serviceTask", `{}`)},
		[][3]string{{"fork1", "a", "Success"}, {"fork1", "b", "Success"}, {"fork1", "c", "Success"},
			{"a", "join1", "Success"}, {"b", "join1", "Success"}, {"c", "join1", "Success"},
			{"join1", "end", "Success"}, {"join1", "fx", "Failure"}},
	)
	f := newForkResumeFixture(t, def)
	f.approve("a")
	f.done("b", constants.TaskTypeDelay)
	f.done("c", constants.TaskTypeCCTask)

	ctx := context.Background()
	graph, err := f.rs.loadForkGraph(ctx, f.processID)
	require.NoError(t, err)
	inst := &model.WfInstance{ID: f.instID, ProcessID: f.processID, TenantID: "t1",
		CreatedBy: "starter", Variables: strPtr(`{}`)}
	tasksOfInstance := func() map[string][]*model.WfTask {
		rows, err := f.rs.taskDAO.GetByProcessInstanceID(ctx, f.instID)
		require.NoError(t, err)
		return indexTasksByKey(rows)
	}
	tasksByKey := tasksOfInstance()

	req, ok := f.rs.settledBranchDelivery(inst, graph, "a", tasksByKey)
	require.True(t, ok)
	assertReentry(t, req, "a")
	req, ok = f.rs.settledBranchDelivery(inst, graph, "b", tasksByKey)
	require.True(t, ok)
	assertHop(t, req, "b")
	req, ok = f.rs.settledBranchDelivery(inst, graph, "c", tasksByKey)
	require.True(t, ok, "a sync-only branch delivers by hopping over its tail")
	assertHop(t, req, "c")

	assert.Equal(t, []string{"join1"}, graph.joinsOf("fork1"))
	assert.False(t, graph.joinReleased("fork1", tasksByKey), "nothing after the join has run")
	f.done("fx", constants.NodeTypeServiceTask)
	assert.True(t, graph.joinReleased("fork1", tasksOfInstance()), "a node on the join's Failure edge counts as released too")
	assert.True(t, graph.joinReleased("no-such-gateway", tasksByKey), "a gateway without a join is left alone")
}

// 合流恢复的派发去重：同一份分支任务行只登记一次；合流恢复自己改任务行状态不改行
// 集合，分支重走才会出现新的任务行。
func TestClaimForkRestore(t *testing.T) {
	def := buildChainJSON(t,
		[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false}, {"join1", "join", false}},
		[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"}},
	)
	f := newForkResumeFixture(t, def)
	f.approve("a")
	f.approve("b")
	outcome, err := f.analyze("a")
	require.NoError(t, err)
	require.Equal(t, forkResumeMulti, outcome.decision)
	assert.Equal(t, "fork1", outcome.forkID)
	assert.Equal(t, []string{f.instID + "-done-a", f.instID + "-done-b"}, outcome.rows)

	g := mustParseGraph(t, def)
	state := func(rows ...*model.WfTask) []string {
		return forkBranchRows(g, []string{"a", "b"}, indexTasksByKey(rows))
	}
	rowA := &model.WfTask{ID: "1", TaskDefKey: "a", Status: string(enums.TaskStatusCompleted)}
	rowB := &model.WfTask{ID: "2", TaskDefKey: "b", Status: string(enums.TaskStatusCompleted)}
	settled := state(rowA, rowB)
	assert.Equal(t, []string{"1", "2"}, settled, "the sorted row ids of the branch nodes")
	// 恢复把重入节点的行由 pending 置为 completed：仍是同一份状态
	assert.Equal(t, settled, state(&model.WfTask{ID: "1", TaskDefKey: "a", Status: string(enums.TaskStatusPending)}, rowB))

	key := outcome.forkID
	claim := func(rows []string) bool { return f.rs.claimForkRestore(context.Background(), f.instID, key, rows) }
	assert.True(t, claim(settled), "first dispatch is allowed")
	assert.False(t, claim(settled), "a second trigger on the same branch state must not dispatch again")
	assert.False(t, claim(settled[:1]), "rows archived by instance completion are still the same state")
	assert.True(t, claim(state(rowA, rowB,
		&model.WfTask{ID: "3", TaskDefKey: "b", Status: string(enums.TaskStatusCompleted)})),
		"a new task row is a new branch state")
	assert.True(t, f.rs.claimForkRestore(context.Background(), f.instID+"-other", key, settled), "another instance is independent")
	assert.True(t, f.rs.claimForkRestore(context.Background(), f.instID, "fork2", settled), "another gateway is independent")

	// 跨副本：部署了分布式锁时按任务行摘要占位，另一副本（进程内无登记）派发不了
	other := &RuntimeServiceImpl{workflowEngine: &fakeEngine{locker: lock.NewLocalLock()}}
	dist := func(rows []string) bool {
		return other.claimForkRestore(context.Background(), f.instID+"-dist", key, rows)
	}
	assert.True(t, dist(settled), "first replica dispatches")
	assert.False(t, dist(settled), "the same branch state is already claimed through the locker")
	assert.True(t, dist([]string{"1", "2", "9"}), "a changed branch state has its own claim")
	// 锁服务故障按派发处理
	assert.True(t, (&RuntimeServiceImpl{workflowEngine: &fakeEngine{locker: &failingLocker{}}}).claimForkRestore(
		context.Background(), f.instID+"-lockfail", key, settled), "locker failure must not block the dispatch")
}

// ---------------------------------------------------------------------------
// 部署期嵌套网关拦截
// ---------------------------------------------------------------------------

func TestValidateNestedGateways(t *testing.T) {
	t.Run("supported topologies pass", func(t *testing.T) {
		for _, def := range []string{
			// 两个并行块顺序串联
			buildChainJSON(t,
				[][3]interface{}{{"fork1", "fork", false}, {"a", "userTask", false}, {"b", "userTask", false},
					{"join1", "join", false}, {"fork2", "fork", false}, {"c", "userTask", false}, {"d", "userTask", false}, {"join2", "join", false}},
				[][2]string{{"fork1", "a"}, {"fork1", "b"}, {"a", "join1"}, {"b", "join1"},
					{"join1", "fork2"}, {"fork2", "c"}, {"fork2", "d"}, {"c", "join2"}, {"d", "join2"}},
			),
			// 分支里的条件路由不是分支网关
			rawChainDef(
				[]string{chainNode("fork1", "fork", `{}`), chainNode("sw", "switch", `{"cases":[{"case":"msg.a > 1","then":"t1"}]}`),
					chainNode("t1", "userTask", `{}`), chainNode("b", "userTask", `{}`), chainNode("join1", "join", `{}`)},
				[][3]string{{"fork1", "sw", "Success"}, {"fork1", "b", "Success"},
					{"sw", "t1", "t1"}, {"sw", "join1", "Default"}, {"t1", "join1", "Success"}, {"b", "join1", "Success"}},
			),
			// 线性流程
			buildChainJSON(t,
				[][3]interface{}{{"a", "userTask", false}, {"b", "userTask", false}},
				[][2]string{{"a", "b"}},
			),
		} {
			chain, err := (&model.WfProcess{DefinitionJSON: def}).ToRuleChain()
			require.NoError(t, err)
			assert.Empty(t, ValidateNestedGateways(chain))
		}
	})

	t.Run("nested gateways are rejected with the node located", func(t *testing.T) {
		def := rawChainDef(
			[]string{chainNode("outer", "fork", `{}`), chainNode("task_a", "userTask", `{"approveMode":"single"}`),
				chainNode("inner", "inclusive", `{"cases":[]}`), chainNode("c", "userTask", `{}`),
				chainNode("j2", "join", `{}`), chainNode("j1", "join", `{}`)},
			[][3]string{{"outer", "task_a", "Success"}, {"outer", "inner", "Success"},
				{"inner", "c", "Success"}, {"c", "j2", "Success"}, {"j2", "j1", "Success"}, {"task_a", "j1", "Success"}},
		)
		chain, err := (&model.WfProcess{DefinitionJSON: def}).ToRuleChain()
		require.NoError(t, err)
		issues := ValidateNestedGateways(chain)
		require.Len(t, issues, 1)
		assert.Contains(t, issues[0], "node outer(")
		assert.Contains(t, issues[0], "node inner")
		assert.Contains(t, issues[0], "subProcess")
	})
}
