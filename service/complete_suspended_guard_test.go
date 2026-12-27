package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

// staleStatusInstanceStore 第一次 Get 返回 Active 快照（模拟锁外预读），
// 之后返回真实行，用于覆盖 CompleteProcessInstance 锁内复核分支。
type staleStatusInstanceStore struct {
	InstanceStore
	returnedStale bool
}

func (s *staleStatusInstanceStore) Get(ctx context.Context, id string) (*model.WfInstance, error) {
	inst, err := s.InstanceStore.Get(ctx, id)
	if err != nil || inst == nil {
		return inst, err
	}
	if !s.returnedStale {
		s.returnedStale = true
		stale := *inst
		stale.Status = string(enums.InstanceStatusActive)
		return &stale, nil
	}
	return inst, nil
}

func TestCompleteProcessInstanceInternal_ReportsCompletedNow(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	if err := q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-complete-once",
		ProcessID:   "proc-1",
		Name:        "complete_once",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}); err != nil {
		t.Fatalf("seed instance: %v", err)
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}
	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	completed, err := rs.completeProcessInstanceInternal(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-complete-once", "done")
	if err != nil || !completed {
		t.Fatalf("first complete: completed=%v err=%v, want true nil", completed, err)
	}
	completed, err = rs.completeProcessInstanceInternal(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-complete-once", "done")
	if err != nil || completed {
		t.Fatalf("second complete (idempotent): completed=%v err=%v, want false nil", completed, err)
	}
}

func TestCompleteProcessInstance_LockedStatusRecheckRejectsSuspended(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	if err := q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-suspended-race",
		ProcessID:   "proc-1",
		Name:        "suspended_race",
		Status:      string(enums.InstanceStatusSuspended),
		StartUserID: "userA",
		TenantID:    "t1",
		CreatedBy:   "userA",
		CreatedAt:   time.Now(),
	}); err != nil {
		t.Fatalf("seed instance: %v", err)
	}

	instanceDAO := &staleStatusInstanceStore{InstanceStore: dao.NewInstanceDAOWithQuery(q)}
	rs := &RuntimeServiceImpl{
		instanceDAO:    instanceDAO,
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}

	aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
	err := rs.CompleteProcessInstance(aCtx, Actor{UserID: "userA", TenantID: "t1"}, "inst-suspended-race", "done")
	if !errors.Is(err, ErrValidation) {
		t.Fatalf("error = %v, want ErrValidation", err)
	}

	live, err := q.WfInstance.WithContext(ctx).Where(q.WfInstance.ID.Eq("inst-suspended-race")).First()
	if err != nil {
		t.Fatalf("instance should still exist: %v", err)
	}
	if live.Status != string(enums.InstanceStatusSuspended) {
		t.Fatalf("instance status = %s, want suspended", live.Status)
	}
	hi, err := q.WfHiInstance.WithContext(ctx).Where(q.WfHiInstance.ID.Eq("inst-suspended-race")).First()
	if err == nil && hi != nil {
		t.Fatal("suspended instance must not be archived as completed")
	}
}

// 强制完成补属主/管理员鉴权：同租户非发起人知道实例 ID 也不能强完；管理员照常放行。
func TestCompleteProcessInstance_RejectsSameTenantNonOwner(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()

	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID:          "inst-authz",
		ProcessID:   "proc-1",
		Name:        "complete_authz",
		Status:      string(enums.InstanceStatusActive),
		StartUserID: "starter",
		TenantID:    "t1",
		CreatedBy:   "starter",
		CreatedAt:   time.Now(),
	}))

	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: &secFixEngine{taskSvc: &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}},
	}

	otherActor := Actor{UserID: "other", TenantID: "t1", UserName: "other"}
	otherCtx := SetUserToCtx(ctx, &Actor{UserID: "other", TenantID: "t1", UserName: "other"})
	err := rs.CompleteProcessInstance(otherCtx, otherActor, "inst-authz", "强完")
	require.Error(t, err, "同租户非发起人强制完成必须拒绝")
	require.True(t, errors.Is(err, ErrPermissionDenied), "期望 ErrPermissionDenied，got %v", err)

	live, gerr := rs.instanceDAO.Get(ctx, "inst-authz")
	require.NoError(t, gerr)
	require.NotNil(t, live, "实例应保持 active 未被强制完成")
	require.Equal(t, string(enums.InstanceStatusActive), live.Status)

	adminActor := Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}
	adminCtx := SetUserToCtx(ctx, &Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true})
	require.NoError(t, rs.CompleteProcessInstance(adminCtx, adminActor, "inst-authz", "管理员强完"))
}
