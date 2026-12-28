package dto

import "time"

// InstanceDiagnostics 实例诊断快照：只读汇总实例状态、在途任务计数、
// 是否卡死与变量体积，不返回变量内容（防 PII/敏感数据泄露）。
type InstanceDiagnostics struct {
	InstanceID      string     `json:"instanceId"`
	TenantID        string     `json:"tenantId"`
	ProcessID       string     `json:"processId"`
	Status          string     `json:"status"`
	CurrentActivity string     `json:"currentActivity,omitempty"`
	ActiveTasks     int        `json:"activeTasks"`
	PendingTasks    int        `json:"pendingTasks"`
	SuspendedTasks  int        `json:"suspendedTasks"`
	Stuck           bool       `json:"stuck"` // active 且无 active/pending/suspended 任务（与巡检同口径）
	CreatedAt       time.Time  `json:"createdAt"`
	EndedAt         *time.Time `json:"endedAt,omitempty"`
	LastUpdatedAt   *time.Time `json:"lastUpdatedAt,omitempty"`
	VariablesBytes  int        `json:"variablesBytes"`
	EndReasonCode   string     `json:"endReasonCode,omitempty"`
}
