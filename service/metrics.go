package service

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
)

// MetricKind 引擎内部运行指标样本类型（MetricEvent.Kind）。
type MetricKind string

const (
	// MetricKindInstanceTx 实例行锁事务（WithInstanceTx）结束。
	// 字段：InstanceID、TenantID（取到实例行时填充）、Duration（总耗时，含死锁重试、
	// 事务体与提交后钩子）、Wait（取得实例行锁的耗时，含重试退避；未取到锁为 0）、Err。
	MetricKindInstanceTx MetricKind = "instance_tx"
	// MetricKindExecGateWait 获取实例驱动门闩（本进程可重入门闩 + 跨副本 Locker）结束。
	// 字段：InstanceID、Name（normal 正常等待 / strict 单次 TryLock / reentrant 同
	// goroutine 重入免取）、Wait（等待耗时）、Err（取闩失败）。
	MetricKindExecGateWait MetricKind = "exec_gate_wait"
	// MetricKindEnginePool 流程定义规则链在引擎池的装载/对账动作。
	// 字段：ProcessID、TenantID（load 时填充）、Name（load 装载 / reload 热重载 /
	// evict 定义已删硬驱逐）、Duration、Err（reload 有链失败时非 nil，旧链保留）。
	MetricKindEnginePool MetricKind = "engine_pool"
	// MetricKindDriveError 链驱动失败终态（空链、节点装载失败、TellFailure 等）。
	// 字段：InstanceID、Name（驱动入口：start / execute-next / activate-draft /
	// force-resume / restore / redrive / subprocess / fork-resume）、Relation（rulego
	// 关系类型）、Err。并行 join 等分支超时属正常挂起，不算驱动失败、不派发本事件。
	MetricKindDriveError MetricKind = "drive_error"
	// MetricKindFormPolicy FormPolicy 调用/影子比对样本：
	// Name/Method=方法名（filter_variables/normalize_start/allowed_actions/readonly_fields/
	// check_start/diff_variables/validate_attachment_refs）；Mode=compat|spi|shadow；
	// Mismatch=shadow 比对不一致（或策略报错/panic）；Duration 含策略调用与比较；
	// Err=策略返回的错误（shadow 不阻断）。compat 模式不调用策略，不派发本事件。
	MetricKindFormPolicy MetricKind = "form_policy"
	// MetricKindSPICall 宿主 SPI 调用样本：Name=SPI 名（如 action_interceptor/
	// rule_chain_executor/approver_resolver/assignee_redirect_resolver/attachment_policy），
	// Method=方法/动作；Duration、Err、TenantID、InstanceID。
	MetricKindSPICall MetricKind = "spi_call"
)

// MetricEvent 引擎内部运行指标样本。各 Kind 用到的字段见常量注释，其余字段为零值。
type MetricEvent struct {
	Kind       MetricKind    // 事件类型
	Name       string        // 动作/阶段名（含义随 Kind）
	Method     string        // SPI/策略方法名（可选）
	Mode       string        // form_policy 模式：compat|spi|shadow（可选）
	Mismatch   bool          // shadow 比对不一致（form_policy）
	TenantID   string        // 租户 ID（可得时填充）
	InstanceID string        // 实例 ID（实例相关事件）
	ProcessID  string        // 流程定义 ID（引擎池事件）
	TaskID     string        // 任务 ID（策略/SPI 事件）
	NodeID     string        // 节点 ID（策略/SPI 事件）
	Duration   time.Duration // 操作总耗时
	Wait       time.Duration // 等待耗时
	Relation   string        // rulego 关系类型（drive_error）
	Err        error         // 失败时非 nil
}

// MetricsListener 引擎内部运行指标监听器（可选，经 Builder.SetMetricsListener 注册）。
// 引擎在产生样本的调用方 goroutine 上同步回调，可能并发调用：实现必须快速返回、
// 自行保证并发安全，不得阻塞、不得回调引擎；panic 会被引擎 recover 并记日志，
// 不影响主流程。未注册（nil）时引擎不采集、零行为变化。
type MetricsListener func(ctx context.Context, evt MetricEvent)

// metricsListenerProvider 引擎可选能力：提供已注册的指标监听器。
type metricsListenerProvider interface {
	GetMetricsListener() MetricsListener
}

// emitSPICallMetric 派发一次宿主 SPI 调用样本（Name=SPI 名，Method=方法/动作）。
func emitSPICallMetric(ctx context.Context, engine WorkflowEngine, name, method, tenantID, instanceID, taskID, nodeID string,
	dur time.Duration, err error) {
	listener := metricsListenerOf(engine)
	if listener == nil {
		return
	}
	emitMetric(listener, ctx, MetricEvent{
		Kind: MetricKindSPICall, Name: name, Method: method,
		TenantID: tenantID, InstanceID: instanceID, TaskID: taskID, NodeID: nodeID,
		Duration: dur, Err: err,
	})
}

func metricsListenerOf(eng WorkflowEngine) MetricsListener {
	if eng == nil {
		return nil
	}
	if p, ok := eng.(metricsListenerProvider); ok {
		return p.GetMetricsListener()
	}
	return nil
}

// emitMetric 同步调用监听器；listener panic 兜底 recover，不向业务传播。
func emitMetric(listener MetricsListener, ctx context.Context, evt MetricEvent) {
	if listener == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if r := recover(); r != nil {
			logrus.WithFields(logrus.Fields{
				"metricKind": string(evt.Kind),
				"name":       evt.Name,
				"instanceId": evt.InstanceID,
				"processId":  evt.ProcessID,
			}).Errorf("metrics listener panicked: %v", r)
		}
	}()
	listener(ctx, evt)
}
