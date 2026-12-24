package e2e

// 指派期改投 e2e：建任务时对解析出的办理人逐个询问改投策略，命中即换手。
// 换手走管理员改派的系统路径，改派轨迹行、reassign_* 变量、系统评论等留痕
// 与宿主调 Reassign 补偿的产物同形，原办理人凭 prev_assignee 在时间轴看到改投。

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// e2eRedirectStub 改投解析器的可替换桩：用例按需配置一跳映射，用例结束复位。
// consulted 记录每次被询问的办理人，供"候选任务不询问"断言使用。
type e2eRedirectStub struct {
	mu        sync.Mutex
	routes    map[string]string
	consulted []string
}

func (s *e2eRedirectStub) ResolveRedirect(in components.AssigneeRedirectInput) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.consulted = append(s.consulted, in.Assignee)
	return s.routes[in.Assignee], nil
}

func (s *e2eRedirectStub) set(routes map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.routes = routes
	s.consulted = nil
}

func (s *e2eRedirectStub) asked() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.consulted...)
}

var e2eRedirect = &e2eRedirectStub{}

var e2eRedirectOnce sync.Once

// useRedirect 装入本次用例的改投映射，用例结束时复位。
func useRedirect(t *testing.T, routes map[string]string) {
	t.Helper()
	e2eRedirectOnce.Do(func() {
		_ = components.RegisterAssigneeRedirectResolver(e2eRedirect)
	})
	e2eRedirect.set(nil)
	t.Cleanup(func() { e2eRedirect.set(nil) })
	e2eRedirect.set(routes)
}

// reassignTraceRows 查某实例的改派轨迹行（task_type=reassign）。
func (e *e2eTestEnv) reassignTraceRows(instanceID string) []*model.WfTask {
	e.t.Helper()
	var rows []*model.WfTask
	require.NoError(e.t, e.db.Raw(
		"SELECT * FROM wf_hi_task WHERE process_instance_id = ? AND task_type = ?",
		instanceID, constants.TaskTypeReassign).Scan(&rows).Error)
	return rows
}

// commentRows 查某实例的审批意见账本行。
func (e *e2eTestEnv) commentRows(instanceID string) []struct {
	TaskID  string
	Content string
} {
	e.t.Helper()
	var rows []struct {
		TaskID  string
		Content string
	}
	require.NoError(e.t, e.db.Raw(
		"SELECT task_id, content FROM wf_task_comment WHERE process_instance_id = ?",
		instanceID).Scan(&rows).Error)
	return rows
}

// TestE2E_AssigneeRedirect_ReplacesAssigneeWithTrace 单人审批改投生效 + 时间轴留痕：
// 任务直接落在改投目标名下，改派轨迹行 prev_assignee 记原办理人，系统评论与
// reassign_* 变量齐备，原办理人不再持有任何待办。
func TestE2E_AssigneeRedirect_ReplacesAssigneeWithTrace(t *testing.T) {
	env := newE2EEnv(t)
	useRedirect(t, map[string]string{"redir_from": "redir_to"})
	env.deploySimpleProcess("redir_single", "Redirect Single", "single", []string{"redir_from"}, nil)

	instID := env.startInstance("redir_single", "redir_starter")

	// 任务直接落在改投目标名下，原办理人无待办
	task := waitSoleActiveTask(t, env, instID, "redir_to")
	assert.Empty(t, env.activeTasksFor(instID, "redir_from"), "原办理人不得持有待办")
	assert.Equal(t, constants.UserSystem, task.CreatedBy)

	// 改派轨迹行：prev_assignee 记原办理人，操作人为系统；原办理人凭该行在时间轴看到改投
	require.Eventually(t, func() bool {
		return len(env.reassignTraceRows(instID)) == 1
	}, 2*time.Second, 20*time.Millisecond, "改派轨迹行应随建任务落库")
	trace := env.reassignTraceRows(instID)[0]
	require.NotNil(t, trace.PrevAssignee)
	assert.Equal(t, "redir_from", *trace.PrevAssignee)
	assert.Equal(t, constants.UserSystem, trace.CreatedBy)
	vars := taskVariables(t, trace)
	assert.Equal(t, "redir_from", vars[constants.VarsReassignFrom])
	assert.Equal(t, "redir_to", vars[constants.VarsTraceTarget])

	// 活任务变量带改投五件套（归档后随任务行保留）
	live := env.taskByID(task.ID)
	require.NotNil(t, live)
	liveVars := taskVariables(t, live)
	assert.Equal(t, "redir_from", liveVars[constants.VarsReassignFrom])
	assert.Equal(t, "redir_to", liveVars[constants.VarsReassignTo])
	assert.Equal(t, constants.UserSystem, liveVars[constants.VarsReassignOperator])

	// 系统评论留痕：改派缘由与双方用户可见
	comments := env.commentRows(instID)
	require.NotEmpty(t, comments, "改投应落系统评论")
	found := false
	for _, c := range comments {
		if c.TaskID == task.ID && strings.Contains(c.Content, "强制改派") &&
			strings.Contains(c.Content, "redir_from") && strings.Contains(c.Content, "redir_to") {
			found = true
		}
	}
	assert.True(t, found, "应存在记录改投双方的系统评论, got %+v", comments)

	// 改投目标审批即推进到完成
	env.approveAs(task.ID, "redir_to", "代理人同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_AssigneeRedirect_ChainCollapsesToFinalTarget 链式改投 a→b→c 在内存内
// 跟随到终点，任务直接落在 c 名下，单条轨迹行记 a→c。
func TestE2E_AssigneeRedirect_ChainCollapsesToFinalTarget(t *testing.T) {
	env := newE2EEnv(t)
	useRedirect(t, map[string]string{"chain_a": "chain_b", "chain_b": "chain_c"})
	env.deploySimpleProcess("redir_chain", "Redirect Chain", "single", []string{"chain_a"}, nil)

	instID := env.startInstance("redir_chain", "chain_starter")

	task := waitSoleActiveTask(t, env, instID, "chain_c")
	assert.Empty(t, env.activeTasksFor(instID, "chain_a"))
	assert.Empty(t, env.activeTasksFor(instID, "chain_b"), "中间环不得产生待办")

	require.Eventually(t, func() bool {
		return len(env.reassignTraceRows(instID)) == 1
	}, 2*time.Second, 20*time.Millisecond)
	trace := env.reassignTraceRows(instID)[0]
	require.NotNil(t, trace.PrevAssignee)
	assert.Equal(t, "chain_a", *trace.PrevAssignee, "链式改投折叠为一次换手，轨迹记起点→终点")
	vars := taskVariables(t, trace)
	assert.Equal(t, "chain_c", vars[constants.VarsTraceTarget])

	env.approveAs(task.ID, "chain_c", "同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_AssigneeRedirect_ClaimTasksNotConsulted 候选池认领型任务不过改投：
// 没有指定办理人可替换，解析器不被询问，任务保持待认领。
func TestE2E_AssigneeRedirect_ClaimTasksNotConsulted(t *testing.T) {
	env := newE2EEnv(t)
	useRedirect(t, map[string]string{"carol": "dave"})
	seedClaimIdentity(t, env)
	env.deployCandidateProcess("redir_claim", "Redirect Claim", "role", []string{"role-finance"})

	instID := env.startInstance("redir_claim", "alice")

	// 任务保持待认领（pending、无受理人），未发生任何改投询问
	require.Eventually(t, func() bool {
		var n int64
		require.NoError(t, env.db.Raw(
			"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND status = ?",
			instID, string(enums.TaskStatusPending)).Scan(&n).Error)
		return n == 1
	}, 2*time.Second, 20*time.Millisecond, "候选任务应保持待认领")
	assert.Empty(t, env.activeTasksFor(instID, "dave"), "候选任务不得被改投")
	assert.Empty(t, e2eRedirect.asked(), "候选池认领型任务不得询问改投解析器")

	// 原候选仍可认领并审批
	var taskID string
	require.NoError(t, env.db.Raw(
		"SELECT id FROM wf_task WHERE process_instance_id = ? AND status = ?",
		instID, string(enums.TaskStatusPending)).Scan(&taskID).Error)
	ctx := env.userCtxAs("carol")
	require.NoError(t, env.engine.GetTaskService().Claim(ctx, service.Actor{UserID: "carol", TenantID: e2eTenantID}, taskID), "carol 应可认领")
	env.approveAs(taskID, "carol", "认领后同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_AssigneeRedirect_SequentialLaterStepRedirected 顺序审批的后续办理人
// 同样过改投：首环不命中照常推进，第二环在建任务时刻命中换手。
func TestE2E_AssigneeRedirect_SequentialLaterStepRedirected(t *testing.T) {
	env := newE2EEnv(t)
	useRedirect(t, map[string]string{"seq_redir_b": "seq_redir_b2"})
	env.deploySimpleProcess("redir_seq", "Redirect Sequential", "sequential",
		[]string{"seq_redir_a", "seq_redir_b"}, nil)

	instID := env.startInstance("redir_seq", "seq_starter")

	first := waitSoleActiveTask(t, env, instID, "seq_redir_a")
	env.approveAs(first.ID, "seq_redir_a", "a 同意")

	// 第二环换手：b2 持有任务，b 无待办但轨迹行记 b→b2
	second := waitSoleActiveTask(t, env, instID, "seq_redir_b2")
	assert.Empty(t, env.activeTasksFor(instID, "seq_redir_b"), "原办理人不得持有待办")
	require.Eventually(t, func() bool {
		return len(env.reassignTraceRows(instID)) == 1
	}, 2*time.Second, 20*time.Millisecond)
	trace := env.reassignTraceRows(instID)[0]
	require.NotNil(t, trace.PrevAssignee)
	assert.Equal(t, "seq_redir_b", *trace.PrevAssignee)

	env.approveAs(second.ID, "seq_redir_b2", "b2 同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
}

// TestE2E_AssigneeRedirect_CountersignSubTasksRedirected 会签子任务名单过改投：
// 命中的子任务换手并留痕，未命中的照常，全员审批后完成。
func TestE2E_AssigneeRedirect_CountersignSubTasksRedirected(t *testing.T) {
	env := newE2EEnv(t)
	useRedirect(t, map[string]string{"cs_redir_b": "cs_redir_b2"})
	env.deploySimpleProcess("redir_cs", "Redirect Countersign", "all",
		[]string{"cs_redir_a", "cs_redir_b"}, nil)

	instID := env.startInstance("redir_cs", "cs_starter")

	a := waitSoleActiveTask(t, env, instID, "cs_redir_a")
	b2 := waitSoleActiveTask(t, env, instID, "cs_redir_b2")
	assert.Empty(t, env.activeTasksFor(instID, "cs_redir_b"), "被改投的原办理人不得持有子任务")

	// 只有 b 的子任务带改派轨迹行
	require.Eventually(t, func() bool {
		return len(env.reassignTraceRows(instID)) == 1
	}, 2*time.Second, 20*time.Millisecond)
	trace := env.reassignTraceRows(instID)[0]
	require.NotNil(t, trace.PrevAssignee)
	assert.Equal(t, "cs_redir_b", *trace.PrevAssignee)
	// 会签子票的轨迹行挂父任务，时间线嵌在子票列表渲染；换手对象看 trace 变量
	traceVars := taskVariables(t, trace)
	assert.Equal(t, "cs_redir_b", traceVars[constants.VarsReassignFrom])
	assert.Equal(t, "cs_redir_b2", traceVars[constants.VarsTraceTarget])

	env.approveAs(a.ID, "cs_redir_a", "a 同意")
	env.approveAs(b2.ID, "cs_redir_b2", "b2 同意")
	comboWaitStatus(env, instID, string(enums.InstanceStatusCompleted))
}
