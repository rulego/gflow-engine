// 流程统计（管理员视角 KPI）的流式遍历口径：与表单统计同构，按行数分片 +
// keyset 批量拉取后在内存累加，避免 OFFSET 翻页与全量载入。过滤结构由四个
// 统计扫描方法消费：InstanceDAO / HiInstanceDAO / TaskDAO / HiTaskDAO 各一对
// ListStatsAfterID + CountStatsInRange（快照计数另有 CountStats）。

package dao

import (
	"fmt"
	"time"
)

// StatsWindowColumn 统计扫描的时间窗口列。
type StatsWindowColumn string

const (
	// StatsWindowCreated 按创建时间（实例 created_at / 任务 created_at）
	StatsWindowCreated StatsWindowColumn = "created"
	// StatsWindowEnded 按结束时间（实例 ended_at / 任务 ended_at）
	StatsWindowEnded StatsWindowColumn = "ended"
)

// InstanceStatsScan 实例统计扫描的过滤口径。租户与状态集必填；窗口闭区间，
// 快照计数（CountStats）可留零值表示不过滤时间。
type InstanceStatsScan struct {
	TenantID  string
	ProcessID string
	Statuses  []string
	// RootOnly 只计根实例（parent_id 为空）：子流程不进发起口径，防计数虚高
	RootOnly bool
	WindowBy StatsWindowColumn
	From, To time.Time
}

// TaskStatsScan 任务统计扫描的过滤口径。窗口语义同 InstanceStatsScan；
// DueBefore/DueAfter 供逾期与到期前预警的快照计数使用，与窗口无关。
type TaskStatsScan struct {
	TenantID  string
	ProcessID string
	Statuses  []string
	// TaskType 任务类型过滤（统计固定传 user_task，轨迹行/抄送行不进审批口径）
	TaskType string
	// ExcludeCC 排除抄送行（approval_type=cc，创建即完成，计入会虚增经手数）
	ExcludeCC bool
	// RootOnly 剥离会签/加签子任务（parent_id 非空），按父聚合行口径计数
	RootOnly bool
	// AssigneeOnly 只计已落定办理人的行（候选池是 role/dept 引用，不展开）
	AssigneeOnly bool
	DueBefore    *time.Time
	DueAfter     *time.Time
	WindowBy     StatsWindowColumn
	From, To     time.Time
}

// statsScanValidated 统计扫描的公共护栏：租户与状态集必填，窗口列默认 created。
func statsScanValidated(tenantID string, statuses []string, windowBy StatsWindowColumn) error {
	if tenantID == "" {
		return fmt.Errorf("tenantID is required")
	}
	if len(statuses) == 0 {
		return fmt.Errorf("statuses are required")
	}
	if windowBy != StatsWindowCreated && windowBy != StatsWindowEnded {
		return fmt.Errorf("window column %q is not supported", windowBy)
	}
	return nil
}
