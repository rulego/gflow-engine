package service

import (
	"context"
	"errors"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestWithInstanceTx_DeadlockRetriesAndSucceeds(t *testing.T) {
	db := newTestDB(t)
	q := insertTestInstance(t, db, "inst-deadlock-retry", "active")

	calls := 0
	hooks := 0
	err := WithInstanceTx(context.Background(), q, "inst-deadlock-retry", func(scope *InstanceScope) error {
		calls++
		scope.AfterCommit(func() error {
			hooks++
			return nil
		})
		if calls <= 2 {
			return &mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}
		}
		if _, e := scope.Tx().WfInstance.WithContext(context.Background()).
			Where(scope.Tx().WfInstance.ID.Eq("inst-deadlock-retry")).First(); e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		t.Fatalf("deadlock retry should succeed, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("fn calls = %d, want 3", calls)
	}
	if hooks != 1 {
		t.Fatalf("post-commit hooks ran %d times, want 1", hooks)
	}
}

func TestWithInstanceTx_DeadlockExhausted(t *testing.T) {
	db := newTestDB(t)
	q := insertTestInstance(t, db, "inst-deadlock-exhaust", "active")

	calls := 0
	hooks := 0
	err := WithInstanceTx(context.Background(), q, "inst-deadlock-exhaust", func(scope *InstanceScope) error {
		calls++
		scope.AfterCommit(func() error {
			hooks++
			return nil
		})
		return &mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}
	})
	if !errors.Is(err, ErrInstanceDeadlock) {
		t.Fatalf("error = %v, want ErrInstanceDeadlock", err)
	}
	if calls != 1+instanceTxMaxDeadlockRetries {
		t.Fatalf("fn calls = %d, want %d", calls, 1+instanceTxMaxDeadlockRetries)
	}
	if hooks != 0 {
		t.Fatalf("post-commit hooks must not run on failed tx, ran %d", hooks)
	}
}
