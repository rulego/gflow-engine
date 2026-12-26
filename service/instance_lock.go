package service

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/gflow-engine/utils/dialect"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// terminalInstanceStatuses are instance statuses that no longer accept mutations.
// Once an instance reaches any of these, the row is considered frozen; all
// further task/instance writes are rejected so we never resurrect a finished
// workflow or duplicate its terminal side effects.
var terminalInstanceStatuses = map[string]bool{
	string(enums.InstanceStatusCompleted):  true,
	string(enums.InstanceStatusTerminated): true,
	string(enums.InstanceStatusCancelled):  true,
	string(enums.InstanceStatusFailed):     true,
}

// IsTerminalInstanceStatus reports whether the status is terminal.
// Exposed as a package-level function so callers (and tests) can reason about
// the same set of frozen statuses the helper enforces.
func IsTerminalInstanceStatus(status string) bool {
	return terminalInstanceStatuses[status]
}

// ErrInstanceNotFound is returned by WithInstanceTx when the instance row
// cannot be located. Exposed so callers can distinguish "missing" from other
// transaction failures without relying on string matching.
var ErrInstanceNotFound = errors.New("instance not found")

// ErrInstanceTerminal is returned by WithInstanceTx when the instance row is
// present but is already in a terminal status (completed/terminated/cancelled/failed).
var ErrInstanceTerminal = errors.New("instance is in terminal state")

// ErrProcessDefinitionNotFound 流程定义不存在（如草稿实例的定义已被删除）。
// 独立哨兵便于调用方用 errors.Is 区分"定义已删"与其他激活失败，映射成
// 可操作的提示而非泛化 500。
var ErrProcessDefinitionNotFound = errors.New("process definition not found")

// ErrInstanceLockTimeout is returned by WithInstanceTx when acquiring the
// instance row lock or running the transaction exceeds the application-level
// timeout. Exposed so callers can distinguish lock-contention timeouts from
// other failures (and retry or surface a clear message to the user).
var ErrInstanceLockTimeout = errors.New("instance lock acquisition timed out")

// ErrInstanceDeadlock 表示实例事务遇到数据库死锁且重试耗尽。事务已完全回滚，
// 消费方可按可重试的服务端错误映射（503/429）。
var ErrInstanceDeadlock = errors.New("instance transaction deadlocked")

// ErrInstanceStateUnavailable 实例状态不可判读（读取失败）：与终态拒绝不同，
// 实例可能仍健康，服务端可重试——链驱动节点据此重试落库，而不是把健康实例
// 拖进失败终止。
var ErrInstanceStateUnavailable = errors.New("instance state unavailable")

// defaultInstanceLockTimeout 是 WithInstanceTx 的应用层超时上限。
//
// 作用：调用方常直接传 HTTP/引擎的原始 ctx 而没有 deadline，FOR UPDATE 的锁
// 等待会一直撑到数据库的 lock_wait_timeout（MySQL 默认 50s），慢的级联操作
// 会卡住同实例的所有并发审批。本上限仅当传入 ctx 没有 deadline 时生效——
// 调用方显式设置的更短 deadline 会被尊重（context.WithDeadline 自动取较早者）。
// 30s 覆盖最慢的内部级联路径（如会签父任务更新 + ExecuteNext 链）。
const defaultInstanceLockTimeout = 30 * time.Second

// lockWaitSeconds 距上下文截止还有几秒，至少 1 秒。
func lockWaitSeconds(ctx context.Context) int {
	deadline, ok := ctx.Deadline()
	if !ok {
		return int(defaultInstanceLockTimeout / time.Second)
	}
	seconds := int(time.Until(deadline) / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	return seconds
}

// rowLockClause 构造 SELECT ... FOR UPDATE；等锁不响应 ctx 取消的方言（如达梦）
// 把等待上限写进语句，避免子行加锁无期限阻塞，连带卡住外层实例行锁。
func rowLockClause(ctx context.Context, db *gorm.DB) clause.Locking {
	locking := clause.Locking{Strength: "UPDATE"}
	if dialect.Of(db).RowLockWaitByDB {
		locking.Options = "WAIT " + strconv.Itoa(lockWaitSeconds(ctx))
	}
	return locking
}

// instanceTxMaxDeadlockRetries 死锁重试次数：数据库已回滚整个事务；
// 回调内只做事务内操作、副作用放 AfterCommit，可安全重跑。
const instanceTxMaxDeadlockRetries = 2

// WithInstanceTx acquires a row-level lock (SELECT ... FOR UPDATE) on the
// wf_instance row identified by instanceID, then runs fn inside that
// transaction with an InstanceScope handle.
//
// 设计目的：把"持锁事务内的状态修改"和"提交后的副作用"在 API 层强制分开。
// 通过 scope 只暴露 tx-bound 的 DAO accessor，让 tx 逃逸（在事务里走默认连接
// 起新 query）这类 bug 在编译期不可能发生。副作用通过 scope.AfterCommit
// 注册，事务提交后才执行——避开了 rulego OnMsg 同步重入 WithInstanceTx 抢
// 同一行 FOR UPDATE 锁的死锁。
//
// 三条铁律（编译器 + code review 都能查）：
//  1. 回调内只允许 scope.* 访问 DB——s.taskDAO.X 是 bug 信号
//  2. AfterCommit 回调里禁止使用 scope（tx 已关），必须从 tx 阶段拷贝数据
//  3. ExecuteNext / 发通知 / 调外部服务一律 AfterCommit
//
// Lock timeout: 如果传入的 ctx 没有 deadline，会自动套一个
// defaultInstanceLockTimeout 上限（避免无限阻塞）。调用方显式设置的更短
// deadline 会被尊重。超时返回 ErrInstanceLockTimeout（包装底层 DB 错误）。
func WithInstanceTx(
	ctx context.Context,
	q *query.Query,
	instanceID string,
	fn func(scope *InstanceScope) error,
) error {
	return withInstanceTxObserved(ctx, q, instanceID, nil, fn)
}

// withInstanceTxObserved 是 WithInstanceTx 的带观测版本：listener 非 nil 时在返回前
// 派发一条 MetricKindInstanceTx 样本（字段语义见该常量注释）。
func withInstanceTxObserved(
	ctx context.Context,
	q *query.Query,
	instanceID string,
	listener MetricsListener,
	fn func(scope *InstanceScope) error,
) (retErr error) {
	if instanceID == "" {
		return fmt.Errorf("WithInstanceTx: instanceID is required")
	}
	if q == nil {
		return fmt.Errorf("WithInstanceTx: query is nil")
	}
	if fn == nil {
		return fmt.Errorf("WithInstanceTx: fn is required")
	}

	var (
		start    time.Time
		lockWait time.Duration
		tenantID string
	)
	if listener != nil {
		start = time.Now()
		defer func() {
			emitMetric(listener, ctx, MetricEvent{
				Kind:       MetricKindInstanceTx,
				InstanceID: instanceID,
				TenantID:   tenantID,
				Duration:   time.Since(start),
				Wait:       lockWait,
				Err:        retErr,
			})
		}()
		// fn panic 时事务回滚但 panic 不走正常 return，retErr 仍是 nil，指标会把
		// 这次失败记成成功；先在此把样本置为失败，再把 panic 原样放行。
		// （后注册先执行：本 defer 先于上面的指标 defer 运行）
		defer func() {
			if r := recover(); r != nil {
				retErr = fmt.Errorf("instance tx panicked: %v", r)
				panic(r)
			}
		}()
	}

	// 应用层超时保护：仅在 ctx 没有 deadline 时套一个默认上限。
	// 调用方已设置 deadline 的（更短或更长）都会被保留——context.WithDeadline
	// 取父 ctx 和新 deadline 的较早者，不会把调用方的短 deadline 拉长。
	lockCtx := ctx
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		lockCtx, cancel = context.WithTimeout(ctx, defaultInstanceLockTimeout)
		defer cancel()
	}

	// 把 lockCtx 绑到事务连接上：BEGIN/COMMIT 与锁等待都受超时约束，
	// 慢级联不会无限占着实例行锁（锁等待超时经下方映射为 ErrInstanceLockTimeout）。
	// 驱动被锁挡住时不响应上下文取消的库，等锁上限写进语句，由数据库掐断。
	for attempt := 0; ; attempt++ {
		if listener != nil {
			// 每次尝试重新记录：重试后若未取到锁就失败，样本按未取到锁上报。
			lockWait, tenantID = 0, ""
		}
		scope := &InstanceScope{}
		err := q.ReplaceDB(q.RawDB().WithContext(lockCtx)).Transaction(func(tx *query.Query) error {
			// SELECT FOR UPDATE serializes concurrent mutations on this instance.
			db := tx.WfInstance.WithContext(lockCtx).
				Where(tx.WfInstance.ID.Eq(instanceID)).
				UnderlyingDB()
			db = db.Clauses(rowLockClause(lockCtx, db))

			var inst model.WfInstance
			if err := db.First(&inst).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return fmt.Errorf("%w: %s", ErrInstanceNotFound, instanceID)
				}
				return fmt.Errorf("acquire instance lock: %w", err)
			}
			if listener != nil {
				tenantID = inst.TenantID
				lockWait = time.Since(start)
			}
			if IsTerminalInstanceStatus(inst.Status) {
				return fmt.Errorf("%w: instance %s status=%s", ErrInstanceTerminal, instanceID, inst.Status)
			}
			scope.tx = tx
			return fn(scope)
		})
		if err != nil {
			if dialect.IsDeadlock(err) && attempt < instanceTxMaxDeadlockRetries && lockCtx.Err() == nil {
				// 死锁后数据库已回滚；退避后重跑事务，失败尝试的 AfterCommit 随旧 scope 丢弃。
				select {
				case <-lockCtx.Done():
					return fmt.Errorf("%w: instance %s (%w)", ErrInstanceLockTimeout, instanceID, err)
				case <-time.After(time.Duration(attempt+1) * 10 * time.Millisecond):
				}
				continue
			}
			if dialect.IsDeadlock(err) {
				return fmt.Errorf("%w: instance %s (%w)", ErrInstanceDeadlock, instanceID, err)
			}
			// 区分超时错误：ctx 超时会导致 DB 操作返回 context 相关错误，
			// 包装成 ErrInstanceLockTimeout 便于调用方识别和重试。
			if errors.Is(err, context.DeadlineExceeded) || dialect.IsLockTimeout(err) {
				return fmt.Errorf("%w: instance %s (%w)", ErrInstanceLockTimeout, instanceID, err)
			}
			return err
		}
		// 事务已提交，按注册顺序执行 post-commit hooks。
		// 任一 hook 出错，后续跳过，错误向上传播。
		for _, hook := range scope.postCommit {
			if err := hook(); err != nil {
				return err
			}
		}
		return nil
	}
}

// withInstanceTx 是 TaskServiceImpl 进入实例行锁事务的统一入口：接上引擎指标监听器
// 后转交 WithInstanceTx。
func (s *TaskServiceImpl) withInstanceTx(ctx context.Context, instanceID string, fn func(scope *InstanceScope) error) error {
	return withInstanceTxObserved(ctx, s.taskDAO.Underlying(), instanceID, metricsListenerOf(s.workflowEngine), fn)
}

// withInstanceTx 同上，RuntimeServiceImpl 版。
func (s *RuntimeServiceImpl) withInstanceTx(ctx context.Context, instanceID string, fn func(scope *InstanceScope) error) error {
	return withInstanceTxObserved(ctx, s.instanceDAO.Underlying(), instanceID, metricsListenerOf(s.workflowEngine), fn)
}
