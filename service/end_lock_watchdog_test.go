package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rulego/gflow-engine/utils/lock"
)

type extendTestLocker struct {
	extends atomic.Int32
	first   chan struct{}
}

func (l *extendTestLocker) Lock(context.Context, string, time.Duration) (string, error) {
	return "", nil
}
func (l *extendTestLocker) Unlock(context.Context, string, string) error { return nil }
func (l *extendTestLocker) TryLock(context.Context, string, time.Duration) (string, bool, error) {
	return "", true, nil
}
func (l *extendTestLocker) LockWithRetry(context.Context, string, time.Duration, time.Duration, int) (string, error) {
	return "", nil
}
func (l *extendTestLocker) Extend(context.Context, string, string, time.Duration) (bool, error) {
	if l.extends.Add(1) == 1 && l.first != nil {
		close(l.first)
	}
	return true, nil
}

var _ lock.LockExtender = (*extendTestLocker)(nil)

func TestEndLockWatchdog_ExtendsAndStops(t *testing.T) {
	l := &extendTestLocker{first: make(chan struct{})}
	stop := startEndLockWatchdog(l, "k", "v", 30*time.Millisecond)
	select {
	case <-l.first:
	case <-time.After(time.Second):
		t.Fatal("watchdog did not extend lock")
	}
	stop()
	stop() // 幂等
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		before := l.extends.Load()
		time.Sleep(25 * time.Millisecond)
		if l.extends.Load() != before {
			t.Fatal("watchdog kept extending after stop")
		}
	}
}
