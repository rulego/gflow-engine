package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type txEventRecord struct {
	InTx  bool
	HasTx bool
	ID    string
}

func engineWithTxListener(t *testing.T, async TaskEventListener, tx TransactionalTaskEventListener) WorkflowEngine {
	t.Helper()
	b := NewWorkflowEngineBuilder().SetName("tx-event-test")
	if async != nil {
		b = b.SetTaskEventListener(async)
	}
	if tx != nil {
		b = b.AddTransactionalTaskEventListener(tx)
	}
	eng, err := b.Build()
	require.NoError(t, err)
	return eng
}

func openTxEventTestDB(t *testing.T) (*gorm.DB, *query.Query) {
	t.Helper()
	db := testdb.Open(t, "file:tx_event_test?mode=memory&cache=shared&_busy_timeout=30000", &gorm.Config{})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	// VARCHAR 而非 TEXT：达梦的 TEXT 是 CLOB，不能建主键/索引；VARCHAR(64) 两库通用。
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS tx_event_outbox (
		event_id VARCHAR(64) PRIMARY KEY, in_tx INTEGER NOT NULL)`).Error)
	// 达梦共享 schema 上表跨用例常驻，用例前清空（sqlite 内存库天然为空，清空无害）。
	require.NoError(t, db.Exec(`DELETE FROM tx_event_outbox`).Error)
	return db, query.Use(db)
}

// runInRealTx 在真实事务里执行 fn，对应 WithInstanceTx 的事务段（不含行锁与提交后钩子）。
func runInRealTx(t *testing.T, db *gorm.DB, q *query.Query, fn func(scope *InstanceScope) error) error {
	t.Helper()
	return db.Transaction(func(gtx *gorm.DB) error {
		return fn(&InstanceScope{tx: q.ReplaceDB(gtx)})
	})
}

func waitTxEventRecord(t *testing.T, ch <-chan txEventRecord) txEventRecord {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(time.Second):
		t.Fatal("未收到事务内监听器的事件")
		return txEventRecord{}
	}
}

func TestEmitTaskEvent_NoTxListenerOnlySchedulesAsync(t *testing.T) {
	asyncCalls := atomic.Int32{}
	eng := engineWithTxListener(t, func(context.Context, TaskEvent) { asyncCalls.Add(1) }, nil)
	scope := &InstanceScope{}
	evt := TaskEvent{Type: TaskEventApproved}

	err := emitTaskEvent(eng, scope, context.Background(), evt)

	require.NoError(t, err)
	require.Len(t, scope.postCommit, 1, "只登记一个提交后钩子")
	assert.Zero(t, asyncCalls.Load(), "提交前不派发")
	assert.False(t, evt.InTx)
}

func TestEmitTaskEvent_InTxSeesTransaction(t *testing.T) {
	db, q := openTxEventTestDB(t)
	seen := make(chan txEventRecord, 4)
	asyncIDs := make(chan string, 4)
	eng := engineWithTxListener(t,
		func(_ context.Context, evt TaskEvent) { asyncIDs <- evt.EventID },
		func(_ context.Context, evt TaskEvent, tx *gorm.DB) error {
			seen <- txEventRecord{InTx: evt.InTx, HasTx: tx != nil, ID: evt.EventID}
			return tx.Exec("INSERT INTO tx_event_outbox(event_id, in_tx) VALUES (?, ?)", evt.EventID, true).Error
		})
	var scope *InstanceScope

	err := runInRealTx(t, db, q, func(s *InstanceScope) error {
		scope = s
		return emitTaskEvent(eng, s, context.Background(), TaskEvent{Type: TaskEventApproved})
	})

	require.NoError(t, err)
	rec := waitTxEventRecord(t, seen)
	assert.True(t, rec.InTx)
	assert.True(t, rec.HasTx, "事务内派发带事务句柄")
	assert.NotEmpty(t, rec.ID)
	var n int64
	require.NoError(t, db.Table("tx_event_outbox").Where("in_tx = ?", true).Count(&n).Error)
	assert.Equal(t, int64(1), n, "outbox 行随事务提交")
	require.Len(t, scope.postCommit, 1, "事务内送达之外仍登记一次提交后异步派发")
	for _, hook := range scope.postCommit {
		require.NoError(t, hook())
	}
	select {
	case id := <-asyncIDs:
		assert.Equal(t, rec.ID, id, "两条渠道共用 EventID")
	case <-time.After(time.Second):
		t.Fatal("异步监听器应收到同一事件")
	}
}

// 代审出票的 approved/rejected/terminated 事件带被代审人；宿主按 EventID 去重，
// 事务内与提交后两条渠道都要带上。
func TestEmitTaskEvent_InTxCarriesOnBehalfOf(t *testing.T) {
	cases := []struct {
		name string
		evt  TaskEventType
		want string
	}{
		{"approved", TaskEventApproved, "absent"},
		{"rejected", TaskEventRejected, "absent"},
		{"terminated", TaskEventTerminated, "absent"},
		{"assigned 不带被代审人", TaskEventAssigned, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, q := openTxEventTestDB(t)
			inTx := make(chan string, 1)
			async := make(chan string, 1)
			eng := engineWithTxListener(t,
				func(_ context.Context, evt TaskEvent) { async <- evt.OnBehalfOf },
				func(_ context.Context, evt TaskEvent, _ *gorm.DB) error {
					inTx <- evt.OnBehalfOf
					return nil
				})
			var scope *InstanceScope

			err := runInRealTx(t, db, q, func(s *InstanceScope) error {
				scope = s
				return emitTaskEvent(eng, s, WithOnBehalfOf(context.Background(), "absent"), TaskEvent{Type: tc.evt})
			})

			require.NoError(t, err)
			select {
			case got := <-inTx:
				assert.Equal(t, tc.want, got, "事务内渠道的被代审人")
			case <-time.After(time.Second):
				t.Fatal("未收到事务内监听器的事件")
			}
			for _, hook := range scope.postCommit {
				require.NoError(t, hook())
			}
			select {
			case got := <-async:
				assert.Equal(t, tc.want, got, "提交后渠道的被代审人")
			case <-time.After(time.Second):
				t.Fatal("未收到异步监听器的事件")
			}
		})
	}
}

func TestEmitTaskEvent_ListenerErrorRollsBack(t *testing.T) {
	db, q := openTxEventTestDB(t)
	boom := errors.New("outbox unavailable")
	eng := engineWithTxListener(t, nil, func(_ context.Context, evt TaskEvent, tx *gorm.DB) error {
		_ = tx.Exec("INSERT INTO tx_event_outbox(event_id, in_tx) VALUES (?, ?)", evt.EventID, true).Error
		return boom
	})

	err := runInRealTx(t, db, q, func(s *InstanceScope) error {
		return emitTaskEvent(eng, s, context.Background(), TaskEvent{Type: TaskEventCompleted})
	})

	require.ErrorIs(t, err, boom)
	var n int64
	require.NoError(t, db.Table("tx_event_outbox").Count(&n).Error)
	assert.Zero(t, n, "监听器失败时已写的 outbox 行随事务回滚")
}

func TestEmitTaskEvent_ListenerPanicBecomesError(t *testing.T) {
	db, q := openTxEventTestDB(t)
	eng := engineWithTxListener(t, nil, func(context.Context, TaskEvent, *gorm.DB) error { panic("boom") })

	err := runInRealTx(t, db, q, func(s *InstanceScope) error {
		return emitTaskEvent(eng, s, context.Background(), TaskEvent{Type: TaskEventApproved})
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "panicked")
}

func TestEmitTaskEvent_BareScopeUsesPostCommitPath(t *testing.T) {
	_, q := openTxEventTestDB(t)
	got := make(chan txEventRecord, 4)
	eng := engineWithTxListener(t, nil, func(_ context.Context, evt TaskEvent, tx *gorm.DB) error {
		got <- txEventRecord{InTx: evt.InTx, HasTx: tx != nil}
		return nil
	})

	err := emitTaskEvent(eng, bareScope(q), context.Background(), TaskEvent{Type: TaskEventClaimed})

	require.NoError(t, err)
	rec := waitTxEventRecord(t, got)
	assert.False(t, rec.InTx, "bare 路径不走事务内派发")
}

func TestGetTaskEventListener_WrapsTransactionalListener(t *testing.T) {
	got := make(chan txEventRecord, 4)
	asyncCalls := atomic.Int32{}
	eng := engineWithTxListener(t,
		func(context.Context, TaskEvent) { asyncCalls.Add(1) },
		func(_ context.Context, evt TaskEvent, tx *gorm.DB) error {
			got <- txEventRecord{InTx: evt.InTx, HasTx: tx != nil}
			return nil
		})
	listener := eng.GetTaskEventListener()
	require.NotNil(t, listener)

	// 事务外产生的事件：交给事务内监听器。这里的引擎未连库，句柄为 nil；已连库的引擎
	// 会给一个独立短事务，见 e2e 的 NodeLayerEventArrivesAfterCommit
	DispatchTaskEvent(listener, TaskEvent{Type: TaskEventAssigned}, context.Background())
	rec := waitTxEventRecord(t, got)
	assert.False(t, rec.InTx)
	assert.False(t, rec.HasTx)

	// 已在事务内送达的事件：不再交给事务内监听器
	DispatchTaskEvent(listener, TaskEvent{Type: TaskEventApproved, InTx: true}, context.Background())
	select {
	case r := <-got:
		t.Fatalf("事务内已送达的事件不应重复送达: %+v", r)
	case <-time.After(200 * time.Millisecond):
	}
	assert.Eventually(t, func() bool { return asyncCalls.Load() == 2 }, time.Second, 10*time.Millisecond,
		"异步监听器两个事件都照常收到")
}

func TestGetTaskEventListener_NilWhenNothingRegistered(t *testing.T) {
	eng := engineWithTxListener(t, nil, nil)
	assert.Nil(t, eng.GetTaskEventListener(), "都未注册时保持 nil")

	eng = engineWithTxListener(t, nil, func(context.Context, TaskEvent, *gorm.DB) error { return nil })
	assert.NotNil(t, eng.GetTaskEventListener(), "只注册事务内监听器时派发点不得因 nil 守卫跳过")
}
