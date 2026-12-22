package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rulego/gflow-engine/utils/lock"
	"github.com/sirupsen/logrus"
)

// 跨副本链驱动门闩：ExecuteNext / Restore / ForceResume / Start 初始驱动在进程内
// execGate（runtime_exec_gate.go）之上再加一层分布式互斥。多副本共享同一数据库时，
// 两副本可能同时判定 fork-join 已收齐而各自 multi-restore，产生重复下游任务与
// 重复 end 执行；userTask 查-建去重与 end 去重锁同样只在本进程生效，跨副本互斥
// 只能由 Locker 承担——宿主多副本部署时注入 Redis 锁，单机默认 LocalLock（execGate
// 已串行化本进程驱动，LocalLock 恒可立即获得，无额外开销）。
//
// 可用性优先：等待预算耗尽或锁服务异常时放行执行，重复驱动由 userTask 查-建幂等、
// end 去重与 suspend 节点重入幂等兜底，不因锁故障卡死流程；持锁方崩溃由 TTL 兜底。
//
// var 而非 const：测试需要缩短重试预算。
var (
	distExecGateTTL      = 3 * time.Minute
	distExecGateInterval = 100 * time.Millisecond
	distExecGateRetries  = 150 // 100ms × 150 ≈ 15s 等待预算，与 WithInstanceTx 锁超时同量级

	// distExecGateExtendInterval 持锁期间的续期周期，须小于 distExecGateTTL：
	// 含大模型调用的驱动可能超过 TTL，靠续期保持互斥。
	distExecGateExtendInterval = 60 * time.Second
)

func distExecGateKey(instanceID string) string {
	return "bpm:exec-gate:" + instanceID
}

// ErrExecGateBusy 表示实例的跨副本执行门闩被其他持有者占用。救援类驱动
// （卡死重驱/超期 delay 救援）撞上该错误说明实例正被某个存活副本驱动，
// 调用方应跳过本轮而不是重试。
var ErrExecGateBusy = errors.New("process instance is being driven by another holder")

// ErrExecGateUnavailable 表示门闩后端（如 Redis）一时不可用。救援类驱动应跳过
// 本轮且不计入连续失败，避免一次短暂抖动把任务锁死 24 小时。
var ErrExecGateUnavailable = errors.New("distributed exec gate unavailable")

// acquireDistExecGate 获取实例级跨副本驱动门闩。返回 nil 表示未持锁（放行执行，
// 调用方无须释放）；返回非 nil 时驱动完成后须调用释放函数（幂等）。同 goroutine
// 重入由上层 execGate 的 reentrant 标记跳过，此处不做重入计数。
func (s *RuntimeServiceImpl) acquireDistExecGate(ctx context.Context, instanceID string) func() {
	if instanceID == "" {
		return nil
	}
	if s.workflowEngine == nil {
		return nil
	}
	locker := s.workflowEngine.GetLocker()
	if locker == nil {
		return nil
	}
	key := distExecGateKey(instanceID)
	value, err := locker.LockWithRetry(ctx, key, distExecGateTTL, distExecGateInterval, distExecGateRetries)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", instanceID).
			Warn("dist exec gate: acquire failed, proceed without cross-replica mutual exclusion")
		return nil
	}
	stopWatchdog := s.startGateWatchdog(locker, key, value, instanceID)
	return func() {
		stopWatchdog()
		if err := locker.Unlock(context.Background(), key, value); err != nil {
			logrus.WithError(err).WithField("instanceId", instanceID).Debug("dist exec gate: unlock failed")
		}
	}
}

// tryAcquireDistExecGate 严格模式获取门闩：单次 TryLock，不等待不重试。
// 拿不到（被其他副本的驱动持有）返回 ErrExecGateBusy，调用方据此跳过本轮；
// 后端故障同样报错，等下一拍巡检再试，不无锁驱动。拿到后与
// acquireDistExecGate 相同：看门狗续期、返回释放函数。
func (s *RuntimeServiceImpl) tryAcquireDistExecGate(ctx context.Context, instanceID string) (func(), error) {
	if instanceID == "" {
		return nil, nil
	}
	if s.workflowEngine == nil {
		return nil, nil
	}
	locker := s.workflowEngine.GetLocker()
	if locker == nil {
		return nil, nil
	}
	key := distExecGateKey(instanceID)
	value, ok, err := locker.TryLock(ctx, key, distExecGateTTL)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrExecGateUnavailable, err)
	}
	if !ok {
		return nil, ErrExecGateBusy
	}
	stopWatchdog := s.startGateWatchdog(locker, key, value, instanceID)
	return func() {
		stopWatchdog()
		if err := locker.Unlock(context.Background(), key, value); err != nil {
			logrus.WithError(err).WithField("instanceId", instanceID).Debug("dist exec gate: unlock failed")
		}
	}, nil
}

// strictDistGateCtxKey 救援类驱动的严格门闩标记：ExecuteNext 取门闩时改用
// tryAcquireDistExecGate，拿不到即返回 ErrExecGateBusy，不再放行无锁驱动。
type strictDistGateCtxKey struct{}

// WithStrictDistGate 标记本次调用走严格门闩（卡死重驱等救援路径用）。
func WithStrictDistGate(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, strictDistGateCtxKey{}, true)
}

func strictDistGate(ctx context.Context) bool {
	v, _ := ctx.Value(strictDistGateCtxKey{}).(bool)
	return v
}

// startGateWatchdog 持锁期间周期性续期；锁实现不支持续期（如进程内锁）时无操作。
// 返回停止函数（幂等）。续期失败记警告下轮重试；凭证不匹配说明持有权已被
// TTL 兜底转交，记错误后退出。
func (s *RuntimeServiceImpl) startGateWatchdog(locker lock.Locker, key, value, instanceID string) func() {
	extender, ok := locker.(lock.LockExtender)
	if !ok {
		return func() {}
	}
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(distExecGateExtendInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				renewed, err := extender.Extend(ctx, key, value, distExecGateTTL)
				cancel()
				if err != nil {
					logrus.WithError(err).WithField("instanceId", instanceID).
						Warn("dist exec gate: extend failed, will retry next tick")
					continue
				}
				if !renewed {
					logrus.WithField("instanceId", instanceID).
						Error("dist exec gate: lock ownership lost, stop extending")
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(stop) }) }
}
