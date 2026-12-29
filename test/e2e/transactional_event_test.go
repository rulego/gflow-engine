package e2e

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// e2eTxListener 挂在共享单例引擎上的可替换事务内事件监听器：进入用例时 reset。
type e2eTxListener struct {
	mu   sync.Mutex
	next service.TransactionalTaskEventListener
}

func (c *e2eTxListener) onEvent(ctx context.Context, evt service.TaskEvent, tx *gorm.DB) error {
	c.mu.Lock()
	next := c.next
	c.mu.Unlock()
	if next == nil {
		return nil
	}
	return next(ctx, evt, tx)
}

func (c *e2eTxListener) set(l service.TransactionalTaskEventListener) {
	c.mu.Lock()
	c.next = l
	c.mu.Unlock()
}

func (c *e2eTxListener) reset() { c.set(nil) }

var e2eTxListeners = &e2eTxListener{}

// useTxListener 装入本次用例的事务内监听器，用例结束时复位。
func useTxListener(t *testing.T, l service.TransactionalTaskEventListener) {
	t.Helper()
	e2eTxListeners.reset()
	t.Cleanup(e2eTxListeners.reset)
	e2eTxListeners.set(l)
}

// resetE2EOutbox 重建用例用的 outbox 表。
// VARCHAR 而非 TEXT：达梦的 TEXT 是 CLOB，不能建主键/索引；VARCHAR 两库通用。
func resetE2EOutbox(t *testing.T, env *e2eTestEnv) {
	t.Helper()
	require.NoError(t, env.db.Exec(`DROP TABLE IF EXISTS e2e_tx_outbox`).Error)
	require.NoError(t, env.db.Exec(`CREATE TABLE e2e_tx_outbox (
		event_id VARCHAR(64) PRIMARY KEY, event_type VARCHAR(64) NOT NULL, in_tx INTEGER NOT NULL)`).Error)
}

func outboxCountByDelivery(env *e2eTestEnv, eventType service.TaskEventType, inTx bool) int64 {
	var n int64
	_ = env.db.Raw("SELECT COUNT(*) FROM e2e_tx_outbox WHERE event_type = ? AND in_tx = ?", eventType, inTx).Scan(&n).Error
	return n
}

func outboxCount(env *e2eTestEnv, eventType service.TaskEventType) int64 {
	return outboxCountByDelivery(env, eventType, true) + outboxCountByDelivery(env, eventType, false)
}

// outboxWriter 把事件写进 e2e_tx_outbox，模拟宿主的 outbox 落库，并记下送达时是否在
// 状态变更事务内。只能用传入的 tx 写：e2e 库 MaxOpenConns=1，另起连接会与持锁事务互等。
func outboxWriter() service.TransactionalTaskEventListener {
	return func(_ context.Context, evt service.TaskEvent, tx *gorm.DB) error {
		return tx.Exec("INSERT INTO e2e_tx_outbox(event_id, event_type, in_tx) VALUES (?, ?, ?)", evt.EventID, evt.Type, evt.InTx).Error
	}
}

func TestTransactionalListener_ApprovalEventCommitsWithStateChange(t *testing.T) {
	env := newE2EEnv(t)
	resetE2EOutbox(t, env)
	env.deploySimpleProcess("txe_approved", "Tx Event Approved", "single", []string{"a_user"}, nil)
	instID := env.startInstance("txe_approved", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	useTxListener(t, outboxWriter())
	e2eEvents.reset()

	ctx := env.userCtxAs("a_user")
	require.NoError(t, env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil))

	var outboxID string
	require.NoError(t, env.db.Raw("SELECT event_id FROM e2e_tx_outbox WHERE event_type = ?", service.TaskEventApproved).Scan(&outboxID).Error)
	require.NotEmpty(t, outboxID, "approved 事件应与审批同一事务落库")
	// completed 由提交后异步驱动的 end 节点在自己的行锁事务里发出，不与 approve 调用同步
	assert.Eventually(t, func() bool {
		return outboxCount(env, service.TaskEventCompleted) == 1
	}, 3*time.Second, 20*time.Millisecond, "completed 事件同样事务内落库")

	var asyncID string
	for _, evt := range e2eEvents.waitFor(t, service.TaskEventApproved, 3*time.Second) {
		if evt.Type == service.TaskEventApproved && evt.TaskID == task.ID {
			asyncID = evt.EventID
		}
	}
	assert.Equal(t, outboxID, asyncID, "outbox 行与异步通知共用 EventID，宿主据此去重")
}

func TestTransactionalListener_ErrorRollsBackApproval(t *testing.T) {
	env := newE2EEnv(t)
	resetE2EOutbox(t, env)
	env.deploySimpleProcess("txe_rollback", "Tx Event Rollback", "single", []string{"a_user"}, nil)
	instID := env.startInstance("txe_rollback", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	useTxListener(t, func(_ context.Context, evt service.TaskEvent, tx *gorm.DB) error {
		if evt.Type != service.TaskEventApproved {
			return nil
		}
		_ = tx.Exec("INSERT INTO e2e_tx_outbox(event_id, event_type, in_tx) VALUES (?, ?, ?)", evt.EventID, evt.Type, evt.InTx).Error
		return errors.New("outbox unavailable")
	})

	ctx := env.userCtxAs("a_user")
	err := env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "outbox unavailable")
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1, "审批随事务回滚，任务保持待审")
	assert.Zero(t, outboxCount(env, service.TaskEventApproved), "已写的事件行随事务回滚")
}

func TestTransactionalListener_PanicRollsBackApproval(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("txe_panic", "Tx Event Panic", "single", []string{"a_user"}, nil)
	instID := env.startInstance("txe_panic", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")
	useTxListener(t, func(_ context.Context, evt service.TaskEvent, _ *gorm.DB) error {
		if evt.Type == service.TaskEventApproved {
			panic("listener bug")
		}
		return nil
	})

	ctx := env.userCtxAs("a_user")
	err := env.engine.GetTaskService().Approve(ctx, service.Actor{UserID: "a_user", TenantID: e2eTenantID}, task.ID, "同意", nil)

	require.Error(t, err, "监听器 panic 应转为错误，不得抛出")
	assert.Contains(t, err.Error(), "panicked")
	assert.Len(t, env.activeTasksFor(instID, "a_user"), 1)
}

func TestTransactionalListener_NodeLayerEventArrivesAfterCommit(t *testing.T) {
	env := newE2EEnv(t)
	resetE2EOutbox(t, env)
	// 节点层的 assigned 在建任务事务提交后送达：不与状态变更同事务，但监听器仍拿到可写的句柄
	useTxListener(t, outboxWriter())

	env.deploySimpleProcess("txe_assigned", "Tx Event Assigned", "single", []string{"a_user"}, nil)
	env.startInstance("txe_assigned", "starter")

	require.Eventually(t, func() bool {
		return outboxCountByDelivery(env, service.TaskEventAssigned, false) >= 1
	}, 3*time.Second, 20*time.Millisecond, "提交后送达的事件也应能经句柄落库")
	assert.Zero(t, outboxCountByDelivery(env, service.TaskEventAssigned, true), "节点层的 assigned 不在事务内")
}

// txEventsOf 收集动作执行期间事务内送达的指定类型事件。
func txEventsOf(t *testing.T, typ service.TaskEventType, act func()) []service.TaskEvent {
	t.Helper()
	got := make(chan service.TaskEvent, 64)
	useTxListener(t, func(_ context.Context, evt service.TaskEvent, tx *gorm.DB) error {
		if evt.Type == typ && evt.InTx && tx != nil {
			got <- evt
		}
		return nil
	})
	act()
	var out []service.TaskEvent
	for {
		select {
		case evt := <-got:
			out = append(out, evt)
		case <-time.After(300 * time.Millisecond):
			return out
		}
	}
}

func TestTransactionalListener_TaskActionEventsInTx(t *testing.T) {
	env := newE2EEnv(t)
	aUser := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	admin := service.Actor{UserID: "admin", TenantID: e2eTenantID, WorkflowAdmin: true}
	ts := env.engine.GetTaskService()
	rs := env.engine.GetRuntimeService()
	deploy := func(key string) (string, string) {
		env.deploySimpleProcess(key, "Tx "+key, "single", []string{"a_user"}, nil)
		instID := env.startInstance(key, "starter")
		return instID, waitSoleActiveTask(t, env, instID, "a_user").ID
	}
	cases := []struct {
		key    string // 流程键只用 ASCII，部署对键有格式校验
		name   string
		typ    service.TaskEventType
		action func(instID, taskID string)
	}{
		{"txe_transfer", "转办", service.TaskEventForwarded, func(_, taskID string) {
			require.NoError(t, ts.Transfer(env.userCtx("a_user"), aUser, taskID, "b_user", "转办"))
		}},
		{"txe_delegate", "委派", service.TaskEventDelegated, func(_, taskID string) {
			require.NoError(t, ts.Delegate(env.userCtx("a_user"), aUser, taskID, "b_user", "委派"))
		}},
		{"txe_addsign", "加签", service.TaskEventAddSign, func(_, taskID string) {
			require.NoError(t, ts.AddSign(env.userCtx("a_user"), aUser, taskID, []string{"b_user"}, "加签"))
		}},
		{"txe_suspend", "挂起", service.TaskEventSuspended, func(instID, _ string) {
			require.NoError(t, rs.SuspendProcessInstance(env.userCtx("admin"), admin, instID))
		}},
		{"txe_terminate", "终止", service.TaskEventTerminated, func(instID, _ string) {
			require.NoError(t, rs.TerminateProcessInstance(env.userCtx("admin"), admin, instID, "不需要了"))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			instID, taskID := deploy(tc.key)
			require.NotEmpty(t, txEventsOf(t, tc.typ, func() { tc.action(instID, taskID) }),
				"%s 事件应在事务内送达", tc.typ)
		})
	}
}

func TestTransactionalListener_ResolvedInTx(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("txe_resolved", "Tx Resolved", "single", []string{"a_user"}, nil)
	instID := env.startInstance("txe_resolved", "starter")
	task := waitSoleActiveTask(t, env, instID, "a_user")

	aUser := service.Actor{UserID: "a_user", TenantID: e2eTenantID}
	bUser := service.Actor{UserID: "b_user", TenantID: e2eTenantID}
	require.NoError(t, env.engine.GetTaskService().Delegate(env.userCtx("a_user"), aUser, task.ID, "b_user", "委派"))
	delegated := waitSoleActiveTask(t, env, instID, "b_user")

	require.NotEmpty(t, txEventsOf(t, service.TaskEventResolved, func() {
		require.NoError(t, env.engine.GetTaskService().Resolve(env.userCtx("b_user"), bUser, delegated.ID))
	}), "resolved 事件应在事务内送达")
}

func TestTransactionalListener_CountersignAssignedInTx(t *testing.T) {
	env := newE2EEnv(t)
	env.deploySimpleProcess("txe_cs", "Tx Countersign", "all", []string{"a_user", "b_user"}, nil)

	// 监听器须在发起前装好：发起的链驱动是异步的，先 startInstance 再装监听器会漏事件。
	var instID string
	evts := txEventsOf(t, service.TaskEventAssigned, func() {
		instID = env.startInstance("txe_cs", "starter")
		require.Eventually(t, func() bool {
			return len(env.activeTasksFor(instID, "b_user")) == 1
		}, 2*time.Second, 20*time.Millisecond, "b_user 应有会签子任务")
	})
	require.NotEmpty(t, evts, "会签子任务的 assigned 事件应在事务内送达")
}

func TestTransactionalListener_ClaimInTx(t *testing.T) {
	env := newE2EEnv(t)
	// 部门候选任务才能走 claim/unclaim；alice 在 dept-tech，名单见 seedClaimIdentity
	seedClaimIdentity(t, env)
	env.deployCandidateProcess("txe_claim", "Tx Claim", "dept", []string{"dept-tech"})
	instID := env.startClaimInstance("txe_claim", "eve")
	env.waitClaimableContains("alice", instID) // 候选池行由引擎异步补写，先等池就绪
	taskID := env.pendingClaimTaskID(instID)
	aUser := service.Actor{UserID: "alice", TenantID: e2eTenantID}

	require.NoError(t, env.engine.GetTaskService().Claim(env.userCtx("alice"), aUser, taskID))
	unclaimed := txEventsOf(t, service.TaskEventUnclaimed, func() {
		require.NoError(t, env.engine.GetTaskService().Unclaim(env.userCtx("alice"), aUser, taskID))
	})
	require.NotEmpty(t, unclaimed, "unclaimed 事件应在事务内送达")
	require.Equal(t, "Tx Claim", unclaimed[0].ProcessName, "事件应带实例名，宿主通知标题取流程名")
	require.Equal(t, "eve", unclaimed[0].StartUserID)
}
