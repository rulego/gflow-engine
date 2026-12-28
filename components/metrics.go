package components

import (
	"context"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/service"
)

// 组件层 SPI 调用指标（MetricKindSPICall）：节点协程内调用的宿主扩展
// （ApproverResolver / AssigneeRedirectResolver / RuleChainExecutor）经此上报。
// 一进程一引擎约束下用包级监听注册（Register 从 ComponentDeps.MetricsListener 注入）。
var (
	componentMetricsMu       sync.RWMutex
	componentMetricsListener service.MetricsListener
)

// SetMetricsListener 注入组件层 SPI 指标监听器；nil=不采集（行为零变化）。
func SetMetricsListener(listener service.MetricsListener) {
	componentMetricsMu.Lock()
	componentMetricsListener = listener
	componentMetricsMu.Unlock()
}

func getComponentMetricsListener() service.MetricsListener {
	componentMetricsMu.RLock()
	l := componentMetricsListener
	componentMetricsMu.RUnlock()
	return l
}

// emitComponentSPICall 同步派发一次 SPI 调用样本；listener panic 已 recover，不影响业务。
func emitComponentSPICall(ctx context.Context, name, method, tenantID, instanceID, taskID, nodeID string,
	dur time.Duration, err error) {
	listener := getComponentMetricsListener()
	if listener == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		if r := recover(); r != nil {
			logrus.WithFields(logrus.Fields{"metricKind": string(service.MetricKindSPICall), "name": name}).
				Errorf("metrics listener panicked: %v", r)
		}
	}()
	listener(ctx, service.MetricEvent{
		Kind: service.MetricKindSPICall, Name: name, Method: method,
		TenantID: tenantID, InstanceID: instanceID, TaskID: taskID, NodeID: nodeID,
		Duration: dur, Err: err,
	})
}
