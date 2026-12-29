// 流程级 KPI 统计（管理员视角）的请求/响应类型与纯函数。聚合实现在
// task_service_statistics.go 的 GetProcessStats* 三个方法上，遍历管线与
// 表单统计同构：行数分片 + keyset 批量拉取 + 内存累加，杜绝 OFFSET 翻页。

package service

import (
	"context"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// statsChunkTarget 统计分片行数目标：计数递归的叶节点行数上限，平衡切分计数
// 开销与片内顺序扫描量（排序已由（窗口列, id）索引序消除，分片可比表单统计大）。
const statsChunkTarget = 8000

// 统计窗口：不带时间窗默认回看 30 天并在响应里回带 appliedWindow；
// 超上限直接拒绝，防无界聚合。
const (
	ProcessStatsDefaultWindow = 30 * 24 * time.Hour
	ProcessStatsMaxWindow     = 366 * 24 * time.Hour
)

// 趋势时间桶粒度。
const (
	ProcessStatsBucketHour  = "hour"
	ProcessStatsBucketDay   = "day"
	ProcessStatsBucketWeek  = "week"
	ProcessStatsBucketMonth = "month"
)

// 分组维度（group 接口的 groupKey）。
const (
	ProcessStatsGroupProcess   = "process"
	ProcessStatsGroupApprover  = "approver"
	ProcessStatsGroupStuckNode = "stuckNode"
	ProcessStatsGroupStatus    = "status"
)

// 分组行分页：limit 缺省/上限。
const (
	ProcessStatsGroupLimitDefault = 20
	ProcessStatsGroupLimitMax     = 100
)

// processStatsCountedStatuses 实例统计计入的状态全集：draft 草稿与 deleted
// 已删除不进任何口径。
var processStatsCountedStatuses = []string{
	string(enums.InstanceStatusActive),
	string(enums.InstanceStatusSuspended),
	string(enums.InstanceStatusCompleted),
	string(enums.InstanceStatusTerminated),
	string(enums.InstanceStatusCancelled),
	string(enums.InstanceStatusFailed),
}

// processStatsTerminalStatuses 终态集：历史表扫描与总览统计的状态过滤。
// 挂起/在途不是终态；deleted 是删除归档标记，不算业务终态。趋势「办结」
// 序列仅取其中的 completed，与总览/分组的办结口径一致。
var processStatsTerminalStatuses = []string{
	string(enums.InstanceStatusCompleted),
	string(enums.InstanceStatusTerminated),
	string(enums.InstanceStatusCancelled),
	string(enums.InstanceStatusFailed),
}

// processStatsActiveTaskStatuses 在办任务状态：已签收处理中/已分配/协办中。
// 候选池待签收（pending）单列，不混进在办口径。
var processStatsActiveTaskStatuses = []string{
	string(enums.TaskStatusActive),
	string(enums.TaskStatusAssigned),
	string(enums.TaskStatusDelegated),
}

// processStatsStuckTaskStatuses 卡点任务状态：在办全集加候选池待签收——
// 无人签收同样是卡点，与逾期指标把 pending 单列的口径互不影响。
var processStatsStuckTaskStatuses = append(append([]string{}, processStatsActiveTaskStatuses...), string(enums.TaskStatusPending))

// ProcessStatsWindow 生效统计窗（闭区间），各接口响应回带，调用方无需自己猜缺省。
type ProcessStatsWindow struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// ProcessStatsQuery 总览查询：窗口可选（缺省回看 30 天），流程定义可选。
type ProcessStatsQuery struct {
	From      *time.Time
	To        *time.Time
	ProcessID string
}

// ProcessStatsOverview 总览指标卡。
type ProcessStatsOverview struct {
	Window ProcessStatsWindow `json:"window"`
	// TotalInstances 窗口内发起的非草稿根实例数
	TotalInstances int64 `json:"totalInstances"`
	// CompletedInstances 窗口内发起且已办结的实例数
	CompletedInstances int64 `json:"completedInstances"`
	// RejectedInstances 窗口内发起且按拒绝口径终局的实例数（见 processStatsIsRejected）
	RejectedInstances int64 `json:"rejectedInstances"`
	// RejectionRate 拒绝率（百分数两位小数）：拒绝/(拒绝+办结)，其余状态不进分母
	RejectionRate float64 `json:"rejectionRate"`
	// AvgDurationMs 已办结实例的平均办结时长（毫秒）
	AvgDurationMs int64 `json:"avgDurationMs"`
	// ActiveInstances 在途实例数（快照值，不筛时间窗）：运行中 + 已挂起
	//（active / suspended）；挂起是冻结而非结束，草稿与终态不计。
	ActiveInstances int64 `json:"activeInstances"`
	// OverdueTasks 已签收在办且已到期的任务数（快照值）
	OverdueTasks int64 `json:"overdueTasks"`
	// PendingOverdueTasks 候选池待签收且已到期的任务数：单列，不计入 OverdueTasks
	PendingOverdueTasks int64 `json:"pendingOverdueTasks"`
	// AvgTaskDurationMs 任务级平均审批耗时（毫秒），会签按父聚合行口径
	AvgTaskDurationMs int64 `json:"avgTaskDurationMs"`
	// AvgSingleTaskMs 单人审批任务的平均耗时
	AvgSingleTaskMs int64 `json:"avgSingleTaskMs"`
	// AvgCountersignMs 会签族（vote/all/any/sequential）任务的平均耗时
	AvgCountersignMs int64 `json:"avgCountersignMs"`
}

// ProcessStatsTrendQuery 趋势查询：桶粒度缺省按天。
type ProcessStatsTrendQuery struct {
	From      *time.Time
	To        *time.Time
	ProcessID string
	Bucket    string
}

// ProcessStatsTrendRow 趋势一行：Started 按实例创建落桶，Completed 按状态为
// completed 的实例终态时间落桶（与总览/分组的「办结」同口径，拒绝、撤回、
// 终止、失败不计入办结）。窗口内空桶补零，行序按时间升序。
type ProcessStatsTrendRow struct {
	Time      string `json:"time"`
	Started   int64  `json:"started"`
	Completed int64  `json:"completed"`
}

// ProcessStatsTrend 趋势序列。
type ProcessStatsTrend struct {
	Window ProcessStatsWindow     `json:"window"`
	Bucket string                 `json:"bucket"`
	Rows   []ProcessStatsTrendRow `json:"rows"`
}

// ProcessStatsGroupQuery 分组下钻查询：groupKey 见 ProcessStatsGroup* 常量。
type ProcessStatsGroupQuery struct {
	From      *time.Time
	To        *time.Time
	ProcessID string
	GroupKey  string
	Limit     int
	// Cursor 上一页响应回带的 nextCursor，透传即可
	Cursor string
}

// ProcessStatsGroupRow 分组行。字段按 groupKey 取用：
//   - process：Key=流程定义ID，Name=流程名，Total/Completed/Rejected/RejectionRate/AvgDurationMs
//   - approver：Key=用户ID，HandledCount=窗口内经手任务数，AvgDurationMs=办结均耗时，ActiveCount=当前在办数
//   - stuckNode：Key=节点ID，Name=任务名，Count=在途任务数，AvgDwellMs=平均停留时长
//   - status：Key=实例状态，Count=实例数
type ProcessStatsGroupRow struct {
	Key           string  `json:"key"`
	Name          string  `json:"name,omitempty"`
	Total         int64   `json:"total"`
	Completed     int64   `json:"completed"`
	Rejected      int64   `json:"rejected"`
	RejectionRate float64 `json:"rejectionRate"`
	AvgDurationMs int64   `json:"avgDurationMs"`
	HandledCount  int64   `json:"handledCount"`
	ActiveCount   int64   `json:"activeCount"`
	Count         int64   `json:"count"`
	AvgDwellMs    int64   `json:"avgDwellMs"`
}

// ProcessStatsGroup 分组结果：行数超过 limit 时截页并回带 nextCursor
// （主计数降序、键升序），否则 nextCursor 为空。
type ProcessStatsGroup struct {
	Window     ProcessStatsWindow     `json:"window"`
	GroupKey   string                 `json:"groupKey"`
	Rows       []ProcessStatsGroupRow `json:"rows"`
	NextCursor string                 `json:"nextCursor,omitempty"`
}

// processStatsIsRejected 拒绝口径的唯一判定入口：终局状态为 cancelled/terminated
// 且 end_reason 归一化为显式拒绝机器码。撤回/作废（withdrawn、returned_void、
// force_completed）是发起人或管理员的作废动作，不计拒绝也不进拒绝率分母；
// failed 是系统异常，同样不进。历史遗留的自由文本 end_reason 归一化不到机器码，
// 保守不计拒绝。TODO(arch-D1): 拒绝/作废分桶契约等 EndReasonWhere 读侧落地后
// 收编本函数，改写时只动这里。
func processStatsIsRejected(status, endReason string) bool {
	if status != string(enums.InstanceStatusTerminated) && status != string(enums.InstanceStatusCancelled) {
		return false
	}
	return constants.EndReasonCodeOf(endReason) == constants.EndReasonCodeRejected
}

// processStatsNormalizeWindow 归一化统计窗口：缺省回看 30 天，只给单边时补另一边，
// 逆序/超上限报错。loc 来自注入 Clock（日切与展示口径一致），窗口边界按 loc 解释。
func processStatsNormalizeWindow(from, to *time.Time, now time.Time) (ProcessStatsWindow, error) {
	w := ProcessStatsWindow{From: now.Add(-ProcessStatsDefaultWindow), To: now}
	if to != nil {
		w.To = *to
	}
	if from != nil {
		w.From = *from
	} else if to != nil {
		// 只给上限时回看缺省窗，避免误扫到更早的数据
		w.From = w.To.Add(-ProcessStatsDefaultWindow)
	}
	if w.To.Before(w.From) {
		return w, fmt.Errorf("%w: statistics window end before start", ErrValidation)
	}
	if w.To.Sub(w.From) > ProcessStatsMaxWindow {
		return w, fmt.Errorf("%w: statistics window exceeds %d days", ErrValidation, int(ProcessStatsMaxWindow/(24*time.Hour)))
	}
	return w, nil
}

// processStatsValidBucket 趋势桶粒度合法性，空按天。
func processStatsValidBucket(bucket string) (string, error) {
	if bucket == "" {
		return ProcessStatsBucketDay, nil
	}
	switch bucket {
	case ProcessStatsBucketHour, ProcessStatsBucketDay, ProcessStatsBucketWeek, ProcessStatsBucketMonth:
		return bucket, nil
	}
	return "", fmt.Errorf("%w: trend bucket %q is not supported", ErrValidation, bucket)
}

// processStatsValidGroupKey 分组维度合法性。
func processStatsValidGroupKey(groupKey string) error {
	switch groupKey {
	case ProcessStatsGroupProcess, ProcessStatsGroupApprover, ProcessStatsGroupStuckNode, ProcessStatsGroupStatus:
		return nil
	}
	return fmt.Errorf("%w: groupKey %q is not supported", ErrValidation, groupKey)
}

// processStatsBucketKey 实例时间落桶的键：hour "2006-01-02 15:00"、day/week
// "2006-01-02"（周取周一）、month "2006-01"，均按 loc 时区。
func processStatsBucketKey(t time.Time, bucket string) string {
	switch bucket {
	case ProcessStatsBucketHour:
		return t.Format("2006-01-02 15:00")
	case ProcessStatsBucketMonth:
		return t.Format("2006-01")
	case ProcessStatsBucketWeek:
		return processStatsFloorBucket(t, bucket).Format("2006-01-02")
	default:
		return t.Format("2006-01-02")
	}
}

// processStatsFloorBucket 取时刻所在桶的起点，供趋势零补齐按桶推进。
func processStatsFloorBucket(t time.Time, bucket string) time.Time {
	switch bucket {
	case ProcessStatsBucketHour:
		return t.Truncate(time.Hour)
	case ProcessStatsBucketMonth:
		y, m, _ := t.Date()
		return time.Date(y, m, 1, 0, 0, 0, 0, t.Location())
	default:
		y, m, d := t.Date()
		dayStart := time.Date(y, m, d, 0, 0, 0, 0, t.Location())
		if bucket == ProcessStatsBucketWeek {
			return dayStart.AddDate(0, 0, -((int(t.Weekday()) + 6) % 7))
		}
		return dayStart
	}
}

// processStatsNextBucket 桶起点推进一格。
func processStatsNextBucket(t time.Time, bucket string) time.Time {
	switch bucket {
	case ProcessStatsBucketHour:
		return t.Add(time.Hour)
	case ProcessStatsBucketMonth:
		return t.AddDate(0, 1, 0)
	case ProcessStatsBucketWeek:
		return t.AddDate(0, 0, 7)
	default:
		return t.AddDate(0, 0, 1)
	}
}

// processStatsEncodeCursor 分页游标：主计数与键以 NUL 拼接后 base64，
// 避免键里出现分隔符语义。
func processStatsEncodeCursor(count int64, key string) string {
	return base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("%d\x00%s", count, key)))
}

// processStatsDecodeCursor 还原分页游标。坏游标按页首处理。
func processStatsDecodeCursor(cursor string) (count int64, key string, ok bool) {
	if cursor == "" {
		return 0, "", false
	}
	raw, err := base64.StdEncoding.DecodeString(cursor)
	if err != nil {
		return 0, "", false
	}
	idx := strings.IndexByte(string(raw), 0)
	if idx < 0 {
		return 0, "", false
	}
	var n int64
	if _, err := fmt.Sscanf(string(raw[:idx]), "%d", &n); err != nil {
		return 0, "", false
	}
	return n, string(raw[idx+1:]), true
}

// processStatsPageRows 行按主计数降序、键升序排序，游标之后截出下一页。
// 分页期间数据变动可能与游标错位，语义与列表 keyset 分页一致。
// countOf 取每行的排序计数。
func processStatsPageRows(rows []ProcessStatsGroupRow, countOf func(ProcessStatsGroupRow) int64, limit int, cursor string) ([]ProcessStatsGroupRow, string) {
	sort.SliceStable(rows, func(i, j int) bool {
		ci, cj := countOf(rows[i]), countOf(rows[j])
		if ci != cj {
			return ci > cj
		}
		return rows[i].Key < rows[j].Key
	})
	if curCount, curKey, ok := processStatsDecodeCursor(cursor); ok {
		start := sort.Search(len(rows), func(i int) bool {
			ci := countOf(rows[i])
			return ci < curCount || (ci == curCount && rows[i].Key > curKey)
		})
		rows = rows[start:]
	}
	if limit <= 0 || len(rows) <= limit {
		return rows, ""
	}
	page := rows[:limit]
	last := page[len(page)-1]
	return page, processStatsEncodeCursor(countOf(last), last.Key)
}

// statsTimeChunk 行数分片，lo/hi 均为闭区间边界。
type statsTimeChunk struct {
	lo, hi time.Time
}

// planStatsChunks 把 [lo, hi] 递归对半切成行数不超过 statsChunkTarget 的分片
// （除窗口过窄切不动的尾部）。行数超过目标时数左半推右半（hint 减法），
// 少一次 COUNT；行数为零的片直接剪掉。count 为窗口列上的区间计数。
func planStatsChunks(ctx context.Context, hint int64, lo, hi time.Time, count func(ctx context.Context, lo, hi time.Time) (int64, error)) ([]statsTimeChunk, error) {
	if hint <= 0 {
		return nil, nil
	}
	if hint <= statsChunkTarget {
		return []statsTimeChunk{{lo: lo, hi: hi}}, nil
	}
	mid := lo.Add(hi.Sub(lo) / 2)
	if !mid.After(lo) || !mid.Before(hi) {
		// 窗口窄到时间精度切不出新边界（极端聚集的时刻），保留整片
		return []statsTimeChunk{{lo: lo, hi: hi}}, nil
	}
	leftHint, err := count(ctx, lo, mid)
	if err != nil {
		return nil, err
	}
	left, err := planStatsChunks(ctx, leftHint, lo, mid, count)
	if err != nil {
		return nil, err
	}
	right, err := planStatsChunks(ctx, hint-leftHint, mid, hi, count)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// durationMeanOf 毫秒均值：count 为 0 返回 0。
func durationMeanOf(sum, count int64) int64 {
	if count <= 0 {
		return 0
	}
	return sum / count
}
