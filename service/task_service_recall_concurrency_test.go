package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

func newRecallConcurrentFixture(t *testing.T, instanceID string) (*TaskServiceImpl, *recallEngineDouble, *model.WfInstance, Actor) {
	t.Helper()
	q := secFixDB(t)
	singleConnPool(t, q.RawDB())
	def := recallDefinition(true,
		[]string{recallNode("a", "userTask"), recallNode("b", "userTask")},
		[]string{recallConn("a", "b")})
	recallSeedHiInstance(t, q, instanceID, string(enums.InstanceStatusCompleted), time.Now().Add(-24*time.Hour))
	recallSeedHiTask(t, q, "ht-"+instanceID+"-b", instanceID, "b", "yi", time.Now().Add(-22*time.Hour))
	svc, eng := newRecallSvc(q, def, nil)
	actor := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}
	ctx := SetUserToCtx(context.Background(), &actor)
	hi, err := eng.GetRuntimeService().GetProcessInstance(ctx, actor, instanceID)
	require.NoError(t, err)
	require.NotNil(t, hi)
	return svc, eng, hi, actor
}

// 并发双收回：归档行锁 + 事务内状态复核保证只有一个请求复活实例，
// 另一个请求因归档行已不存在被拒，不得出现双活实例或重复轨迹行。
func TestRecallCompleted_ConcurrentDoubleRecall(t *testing.T) {
	const instID = "inst-term-race-double"
	svc, eng, hi, actor := newRecallConcurrentFixture(t, instID)
	q := svc.taskDAO.Underlying()
	ctx := SetUserToCtx(context.Background(), &actor)
	const workers = 2
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- svc.recallCompleted(ctx, actor, hi, instID, "并发双收回")
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	success, failed := 0, 0
	for err := range errs {
		if err == nil {
			success++
		} else {
			failed++
		}
	}
	require.Equal(t, 1, success, "并发双收回应恰好一个成功")
	require.Equal(t, 1, failed, "并发双收回应恰好一个被拒")

	live, err := q.WfInstance.WithContext(ctx).Where(q.WfInstance.ID.Eq(instID)).Find()
	require.NoError(t, err)
	require.Len(t, live, 1, "应只有一个运行实例")
	require.Equal(t, string(enums.InstanceStatusActive), live[0].Status)

	hiLeft, err := q.WfHiInstance.WithContext(ctx).Where(q.WfHiInstance.ID.Eq(instID)).Count()
	require.NoError(t, err)
	require.EqualValues(t, 0, hiLeft, "归档行应已移除")

	markers, err := q.WfHiTask.WithContext(ctx).
		Where(q.WfHiTask.ProcessInstanceID.Eq(instID), q.WfHiTask.TaskType.Eq(constants.TaskTypeRecall)).
		Count()
	require.NoError(t, err)
	require.EqualValues(t, 1, markers, "只应落一条收回轨迹行")
	require.Equal(t, "b", eng.internal.execNextNode)
}

// 终态收回与归档删除并发：归档行锁把两者串行化，结果必须一致——
// 「实例已复活且无归档行」或「实例保持删除态且无运行行」，不得两边同时成功留脏数据。
func TestRecallCompleted_ConcurrentWithArchivedDelete(t *testing.T) {
	const instID = "inst-term-race-delete"
	svc, _, hi, actor := newRecallConcurrentFixture(t, instID)
	q := svc.taskDAO.Underlying()
	ctx := SetUserToCtx(context.Background(), &actor)
	history := &HistoryServiceImpl{hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q)}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var recallErr, deleteErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		recallErr = svc.recallCompleted(ctx, actor, hi, instID, "与归档删除并发")
	}()
	go func() {
		defer wg.Done()
		<-start
		deleteErr = history.DeleteHistoricProcessInstance(context.Background(),
			Actor{UserID: "starter", TenantID: "t1"}, instID)
	}()
	close(start)
	wg.Wait()

	liveCount, err := q.WfInstance.WithContext(ctx).Where(q.WfInstance.ID.Eq(instID)).Count()
	require.NoError(t, err)
	hiCount, err := q.WfHiInstance.WithContext(ctx).Where(q.WfHiInstance.ID.Eq(instID)).Count()
	require.NoError(t, err)

	if recallErr == nil {
		require.EqualValues(t, 1, liveCount, "收回成功时运行行必须存在")
		require.EqualValues(t, 0, hiCount, "收回成功时归档行必须已移除")
	} else {
		require.EqualValues(t, 0, liveCount, "收回失败时不得留下运行行")
	}
	require.False(t, liveCount > 0 && hiCount > 0, "不得同时存在运行行与归档行")
	_ = deleteErr // 两种先后顺序下删除可能成功（删 0 行或删归档行）或被拒（归档行已不在）
}
