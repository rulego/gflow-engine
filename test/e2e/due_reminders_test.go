// 到期前预警（due_soon）与重复提醒间隔的全链路测试：部署带提醒调度键的定义、
// 起实例、驱动巡检，断言事件载荷。逾期巡检回归在 overdue_actions_test.go。

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deployRemindProcess 部署带提醒调度配置的单审批节点流程并起一个实例，
// 返回实例上的审批任务行与实例 ID。
func deployRemindProcess(t *testing.T, env *e2eTestEnv, key string, timeout map[string]interface{}) (*model.WfTask, string) {
	t.Helper()
	env.deploySimpleProcess(key, "Remind "+key, "single", []string{"a_user"},
		map[string]interface{}{"timeout": timeout})
	instID := env.startInstance(key, "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	e2eEvents.reset()
	return task, instID
}

// eventsOfType 过滤记录器中指定类型的事件：waitFor 返回 reset 后的全部记录，
// 慢库（如达梦）上启动阶段的 assigned 事件可能异步落到 reset 之后，数量断言
// 必须按类型过滤才稳定。
func eventsOfType(evts []service.TaskEvent, typ service.TaskEventType) []service.TaskEvent {
	out := make([]service.TaskEvent, 0, len(evts))
	for _, e := range evts {
		if e.Type == typ {
			out = append(out, e)
		}
	}
	return out
}

// reminderEvents 只取提醒类事件（到期前预警 + 逾期提醒），用于"不派发"断言：
// 提醒巡检不应产生这两类之外的噪音事件，但其他异步事件不算违规。
func reminderEvents(evts []service.TaskEvent) []service.TaskEvent {
	out := make([]service.TaskEvent, 0, 2)
	for _, e := range evts {
		if e.Type == service.TaskEventDueSoon || e.Type == service.TaskEventOverdue {
			out = append(out, e)
		}
	}
	return out
}

func TestRunDueRemindersLeadWithinWindow(t *testing.T) {
	env := newE2EEnv(t)
	// due 6 小时后、提前量 2 小时：lead 点在 4 小时后……不在窗口内。
	// 直接把 due 改近，让 lead 点落进当前时刻。
	h, instID := deployRemindProcess(t, env, "due_lead_in", map[string]interface{}{
		"dueInMinutes": float64(360), "action": "remind", "remindLeadMinutes": float64(120)})
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", time.Now().Add(time.Hour), h.ID)

	stats, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 100)
	require.NoError(t, err)

	evts := eventsOfType(e2eEvents.waitFor(t, service.TaskEventDueSoon, 3*time.Second), service.TaskEventDueSoon)
	require.Len(t, evts, 1, "lead 点已过、未到期：恰好一条预警")
	evt := evts[0]
	assert.Equal(t, service.TaskEventDueSoon, evt.Type)
	assert.Equal(t, service.DueRemindKindLead, evt.DueRemindKind)
	assert.Equal(t, []string{"a_user"}, evt.ToUsers)
	assert.Equal(t, "remind", evt.TimeoutAction)
	require.NotNil(t, evt.DueTime)
	assert.Equal(t, instID, evt.InstanceID)
	assert.Equal(t, 1, stats.LeadReminded)
	assert.Equal(t, 0, stats.DailyReminded)
}

func TestRunDueRemindersLeadBeforeWindow(t *testing.T) {
	env := newE2EEnv(t)
	// due 6 小时后、提前量 1 小时：lead 点在 5 小时后，不进窗口。
	deployRemindProcess(t, env, "due_lead_far", map[string]interface{}{
		"dueInMinutes": float64(360), "remindLeadMinutes": float64(60)})

	stats, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 100)
	require.NoError(t, err)
	assert.Equal(t, 0, stats.LeadReminded+stats.DailyReminded)

	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, reminderEvents(e2eEvents.snapshot()), "未进提醒窗口不派发")
}

func TestRunDueRemindersDailyAtFires(t *testing.T) {
	env := newE2EEnv(t)
	// 每日定点 00:00：当天零点必已过、due 未到 → 派发 daily
	deployRemindProcess(t, env, "due_daily", map[string]interface{}{
		"dueInMinutes": float64(360), "remindDailyAt": "00:00"})

	stats, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 100)
	require.NoError(t, err)

	evts := eventsOfType(e2eEvents.waitFor(t, service.TaskEventDueSoon, 3*time.Second), service.TaskEventDueSoon)
	require.Len(t, evts, 1)
	assert.Equal(t, service.DueRemindKindDaily, evts[0].DueRemindKind)
	assert.Equal(t, []string{"a_user"}, evts[0].ToUsers)
	assert.Equal(t, 1, stats.DailyReminded)
}

func TestDeployRejectsLeadAndDailyTogether(t *testing.T) {
	env := newE2EEnv(t)
	// 提前量与每日定点互斥：配置期拦下，不留运行期歧义
	ctx := env.userCtx("admin")
	_, err := env.engine.GetProcessService().Deploy(ctx, service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}, &model.WfProcess{
		ProcessKey:     "due_both_mutex",
		Name:           "Remind mutex",
		DefinitionJSON: `{"ruleChain":{"id":"due_both_mutex","name":"Remind mutex","root":true},"metadata":{"firstNodeIndex":0,"nodes":[{"id":"approval_node","type":"userTask","name":"n","configuration":{"approver":{"type":"user","userIds":["a_user"]},"timeout":{"dueInMinutes":360,"remindLeadMinutes":120,"remindDailyAt":"00:00"}}},{"id":"end","type":"end","name":"End"}],"connections":[{"fromId":"approval_node","toId":"end","type":"Success"}]}}`,
		Status:         string(enums.ProcessStatusActive),
		TenantID:       e2eTenantID,
		CreatedBy:      "admin",
	}, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mutually exclusive")
}

func TestRunDueRemindersNoScheduleKeys(t *testing.T) {
	env := newE2EEnv(t)
	// 存量配置（只有 dueInMinutes）：行为不变，不派发预警
	deployRemindProcess(t, env, "due_plain", map[string]interface{}{
		"dueInMinutes": float64(360)})

	_, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 100)
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, reminderEvents(e2eEvents.snapshot()), "未配提醒调度的任务零行为变化")
}

func TestRemindRepeatCarriedOnOverdueEvent(t *testing.T) {
	env := newE2EEnv(t)
	h, _ := deployRemindProcess(t, env, "due_repeat", map[string]interface{}{
		"dueInMinutes": float64(360), "action": "remind", "remindRepeat": "4h"})
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", time.Now().Add(-time.Hour), h.ID)

	_, err := env.engine.GetTaskService().RunOverdueActions(context.Background(), 100)
	require.NoError(t, err)

	evts := eventsOfType(e2eEvents.waitFor(t, service.TaskEventOverdue, 3*time.Second), service.TaskEventOverdue)
	require.Len(t, evts, 1)
	assert.Equal(t, "4h", evts[0].RemindRepeat, "逾期事件携带节点配置的重复间隔")
	assert.Equal(t, "remind", evts[0].TimeoutAction)
}

func TestScanUpcomingDueTasksWindow(t *testing.T) {
	env := newE2EEnv(t)
	now := time.Now()
	upcoming, _ := deployRemindProcess(t, env, "scan_upcoming", map[string]interface{}{"dueInMinutes": float64(360)})
	inWindow, _ := deployRemindProcess(t, env, "scan_in", map[string]interface{}{"dueInMinutes": float64(360)})
	outHorizon, _ := deployRemindProcess(t, env, "scan_far", map[string]interface{}{"dueInMinutes": float64(70000)})
	// 窗口外（>30 天）与已到期的行直接改 due_date 验证扫描边界
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(45*24*time.Hour), outHorizon.ID)
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(-time.Hour), inWindow.ID)
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(6*time.Hour), upcoming.ID)

	tasks, err := env.engine.GetTaskService().ScanUpcomingDueTasks(context.Background(), 100, now)
	require.NoError(t, err)
	foundUpcoming := false
	for _, task := range tasks {
		assert.NotEqual(t, outHorizon.ID, task.ID, "窗口外不扫")
		assert.NotEqual(t, inWindow.ID, task.ID, "已到期行归逾期巡检")
		if task.ID == upcoming.ID {
			foundUpcoming = true
		}
	}
	assert.True(t, foundUpcoming, "窗口内未到期任务必须被扫描到")
}

// 未配置提醒的普通任务排在前面时，不能占满 limit 槽位让配置了提前预警的任务饿死。
func TestRunDueRemindersDoesNotStarveBehindPlainTasks(t *testing.T) {
	env := newE2EEnv(t)
	plain, _ := deployRemindProcess(t, env, "due_plain_first", map[string]interface{}{
		"dueInMinutes": float64(360)})
	sched, _ := deployRemindProcess(t, env, "due_sched_second", map[string]interface{}{
		"dueInMinutes": float64(360), "remindLeadMinutes": float64(120)})
	now := time.Now()
	// 普通任务到期更早（排序在前）；调度任务 due 在 1 小时后、lead 点已过
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(30*time.Minute), plain.ID)
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(time.Hour), sched.ID)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 1)
	require.NoError(t, err)
	assert.Equal(t, 1, stats.LeadReminded, "limit=1 也必须命中配置了提醒的调度任务")
	evts := eventsOfType(e2eEvents.waitFor(t, service.TaskEventDueSoon, 3*time.Second), service.TaskEventDueSoon)
	require.Len(t, evts, 1)
	assert.Equal(t, sched.ID, evts[0].TaskID)
}

// 普通任务超过单页上限（200）时，排在后续页的调度任务也必须被扫到（真分页遍历，
// 不因扫描上限停在前 200 行而永久饥饿）。
func TestRunDueRemindersScansBeyondFirstPage(t *testing.T) {
	env := newE2EEnv(t)
	plain, _ := deployRemindProcess(t, env, "due_plain_many", map[string]interface{}{
		"dueInMinutes": float64(360)})
	sched, _ := deployRemindProcess(t, env, "due_sched_page2", map[string]interface{}{
		"dueInMinutes": float64(360), "remindLeadMinutes": float64(120)})
	now := time.Now()
	// 先更新已有普通任务，再灌 205 条更早到期的普通任务铺满 2 页（每页 200）
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(5*time.Minute), plain.ID)
	due := now.Add(10 * time.Minute)
	created := now
	rows := make([]*model.WfTask, 0, 205)
	for i := 0; i < 205; i++ {
		clone := *plain
		clone.ID = fmt.Sprintf("due-plain-page-%03d", i)
		clone.DueDate = &due
		clone.CreatedAt = created
		rows = append(rows, &clone)
	}
	require.NoError(t, env.db.CreateInBatches(rows, 50).Error)
	// 调度任务 due 在 1 小时后、lead 点已过，按 due_date 排序落在第 2 页
	env.db.Exec("UPDATE wf_task SET due_date = ? WHERE id = ?", now.Add(time.Hour), sched.ID)
	e2eEvents.reset()

	stats, err := env.engine.GetTaskService().RunDueReminders(context.Background(), 1)
	require.NoError(t, err)
	assert.Equal(t, 1, stats.LeadReminded, "第 2 页的调度任务也必须被扫到")
	evts := eventsOfType(e2eEvents.waitFor(t, service.TaskEventDueSoon, 3*time.Second), service.TaskEventDueSoon)
	require.Len(t, evts, 1)
	assert.Equal(t, sched.ID, evts[0].TaskID)
}
