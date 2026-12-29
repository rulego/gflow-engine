package dao

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/utils/dialect"
	"gorm.io/gen/field"
	"gorm.io/gorm"
)

// isValidOrderBy validates that an ORDER BY column name contains only safe characters.
var orderByRegex = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_.]*$`)

func isValidOrderBy(orderBy string) bool {
	return orderByRegex.MatchString(orderBy)
}

// InstanceDAO Instance数据访问对象
type InstanceDAO struct {
	Query *query.Query
}

// NewInstanceDAO 创建InstanceDAO实例
func NewInstanceDAO() *InstanceDAO {
	return &InstanceDAO{
		Query: query.Q,
	}
}

// SupportsEndReasonCodes 能力标记：本实现支持 TaskQuery 与 InstanceStatusBucket
// 上的 end_reason 机器码条件。服务层对未声明该能力的替换存储回退旧前缀字段。
func (d *InstanceDAO) SupportsEndReasonCodes() bool { return true }

// NewInstanceDAOWithQuery 创建带Query参数的InstanceDAO实例
func NewInstanceDAOWithQuery(query *query.Query) *InstanceDAO {
	return &InstanceDAO{
		Query: query,
	}
}

// List 查询流程实例列表
func (d *InstanceDAO) List(ctx context.Context, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error) {
	q := d.Query.WfInstance
	query := q.WithContext(ctx)

	// 预加载流程定义关联（列表/详情需 processName/processKey/processVersion）
	query = query.Preload(q.Process)

	// 租户隔离：request.TenantID 非空时强制过滤。服务层（GetProcessInstanceList 等）
	// 会以 actor 租户覆盖该字段；为空视为系统视角不做限制（与 ensureTenantAccess 同口径）。
	// 缺失该过滤会导致列表与 businessKey 冲突检查跨租户放行。
	if request.TenantID != "" {
		query = query.Where(q.TenantID.Eq(request.TenantID))
	}

	// 按流程实例ID精确匹配
	if request.InstanceID != "" {
		query = query.Where(q.ID.Eq(request.InstanceID))
	}

	// 按流程定义ID精确匹配
	if request.ProcessID != "" {
		query = query.Where(q.ProcessID.Eq(request.ProcessID))
	}

	// 若按流程定义Key筛选，需要与流程定义表做连接
	if request.ProcessKey != "" {
		p := d.Query.WfProcess
		query = query.Join(p, q.ProcessID.EqCol(p.ID), p.ProcessKey.Eq(request.ProcessKey))
	}

	// 关键字搜索：keyword 对 name/business_key 模糊匹配（转义通配符）
	if request.Keyword != "" {
		query = query.Where(likeCondition(request.Keyword, "wf_instance.name", "wf_instance.business_key"))
	}

	// businessKey 精确/模糊匹配（保留独立参数，转义通配符）
	if request.BusinessKey != "" {
		query = query.Where(likeCondition(request.BusinessKey, "wf_instance.business_key"))
	}

	// 按状态筛选
	if len(request.Status) > 0 {
		query = query.Where(q.Status.In(request.Status...))
	}

	// 发起人与创建时间窗
	if request.StartUserID != "" {
		query = query.Where(q.StartUserID.Eq(request.StartUserID))
	}
	if request.CreatedAfter != nil {
		query = query.Where(q.CreatedAt.Gte(*request.CreatedAfter))
	}
	if request.CreatedBefore != nil {
		query = query.Where(q.CreatedAt.Lte(*request.CreatedBefore))
	}

	// 统计总数
	total, err := query.Count()
	if err != nil {
		return nil, 0, err
	}

	offset, size := paginate(&request.PageRequest)

	// 排序：OrderBy 未指定或无法识别时回退 created_at，保证分页顺序确定
	var order field.OrderExpr = q.CreatedAt
	if request.OrderBy != "" {
		if f, ok := q.GetFieldByName(request.OrderBy); ok && f != nil {
			order = f
		}
	}

	if request.OrderDesc {
		query = query.Order(order.Desc())
	} else {
		query = query.Order(order.Asc())
	}

	// 查询数据
	list, err := query.Offset(offset).Limit(size).Find()
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

// ListAfterID keyset 流式拉取：按 id 升序返回 id 大于 afterID 的前 limit 条，
// 供需要全量遍历过滤集的场景（表单统计补扫归档窗口）逐批消费。过滤口径
// 与 List 的租户/流程Key/状态/时间窗一致（不含 Preload/Keyword 等展示型
// 条件），但不执行 COUNT、不走 OFFSET；limit 由调用方按流式批大小给定，
// 不受列表页 MaxPageSize 约束（该上限防的是前端一页拉全表）。statuses/
// 时间窗必填。
func (d *InstanceDAO) ListAfterID(ctx context.Context, tenantID, processKey string, statuses []string,
	createdAfter, createdBefore *time.Time, afterID string, limit int) ([]*model.WfInstance, error) {
	if tenantID == "" || len(statuses) == 0 || createdAfter == nil || createdBefore == nil {
		return nil, fmt.Errorf("tenantID, statuses and time range are required")
	}
	if limit < 1 {
		limit = 1
	}
	q := d.Query.WfInstance
	query := q.WithContext(ctx).
		Where(q.TenantID.Eq(tenantID)).
		Where(q.Status.In(statuses...)).
		Where(q.CreatedAt.Gte(*createdAfter)).
		Where(q.CreatedAt.Lte(*createdBefore))
	if processKey != "" {
		p := d.Query.WfProcess
		query = query.Join(p, q.ProcessID.EqCol(p.ID), p.ProcessKey.Eq(processKey))
	}
	if afterID != "" {
		query = query.Where(q.ID.Gt(afterID))
	}
	var list []*model.WfInstance
	err := query.Order(q.ID.Asc()).Limit(limit).Scan(&list)
	if err != nil {
		return nil, err
	}
	return list, nil
}

// CountInRange 统计时间窗 [lo, hi] 内匹配过滤口径的行数。ListAfterID 的
// 计数伴侣：同一过滤集、无游标，供流式遍历做分片规划。
func (d *InstanceDAO) CountInRange(ctx context.Context, tenantID, processKey string, statuses []string, lo, hi time.Time) (int64, error) {
	if tenantID == "" || len(statuses) == 0 {
		return 0, fmt.Errorf("tenantID and statuses are required")
	}
	q := d.Query.WfInstance
	query := q.WithContext(ctx).
		Where(q.TenantID.Eq(tenantID)).
		Where(q.Status.In(statuses...)).
		Where(q.CreatedAt.Gte(lo)).
		Where(q.CreatedAt.Lte(hi))
	if processKey != "" {
		p := d.Query.WfProcess
		query = query.Join(p, q.ProcessID.EqCol(p.ID), p.ProcessKey.Eq(processKey))
	}
	return query.Count()
}

// instanceStatsConditions 组装流程统计扫描的过滤条件（不含窗口，窗口由调用方
// 按分片边界或快照语义追加）。
func (d *InstanceDAO) instanceStatsConditions(ctx context.Context, scan InstanceStatsScan) (field.Expr, error) {
	if err := statsScanValidated(scan.TenantID, scan.Statuses, scan.WindowBy); err != nil {
		return nil, err
	}
	q := d.Query.WfInstance
	exprs := []field.Expr{
		q.TenantID.Eq(scan.TenantID),
		q.Status.In(scan.Statuses...),
	}
	if scan.ProcessID != "" {
		exprs = append(exprs, q.ProcessID.Eq(scan.ProcessID))
	}
	if scan.RootOnly {
		exprs = append(exprs, q.ParentID.IsNull())
	}
	return field.And(exprs...), nil
}

// ListStatsAfterID 流程统计的 keyset 流式拉取：窗口列 [From, To] 闭区间内
// 按（窗口列, id）升序、排在游标（afterTime, afterID）之后的前 limit 条，
// 剔除 variables 大列——统计不消费。排序键对齐 (tenant_id, created_at, id,
// status) 索引，片内顺序拉取免排序。
func (d *InstanceDAO) ListStatsAfterID(ctx context.Context, scan InstanceStatsScan, afterTime time.Time, afterID string, limit int) ([]*model.WfInstance, error) {
	if scan.From.IsZero() || scan.To.IsZero() || scan.To.Before(scan.From) {
		return nil, fmt.Errorf("time range is required")
	}
	if limit < 1 {
		limit = 1
	}
	cond, err := d.instanceStatsConditions(ctx, scan)
	if err != nil {
		return nil, err
	}
	q := d.Query.WfInstance
	windowCol := q.CreatedAt
	if scan.WindowBy == StatsWindowEnded {
		windowCol = q.EndedAt
	}
	query := q.WithContext(ctx).Where(cond).
		Where(windowCol.Gte(scan.From), windowCol.Lte(scan.To))
	if afterID != "" {
		query = query.Where(field.Or(windowCol.Gt(afterTime), field.And(windowCol.Eq(afterTime), q.ID.Gt(afterID))))
	}
	var list []*model.WfInstance
	err = query.Omit(q.Variables).Order(windowCol.Asc(), q.ID.Asc()).Limit(limit).Scan(&list)
	if err != nil {
		return nil, err
	}
	return list, nil
}

// CountStatsInRange 统计窗口 [lo, hi] 内匹配过滤口径的行数（窗口列随
// scan.WindowBy），供统计遍历做分片规划。
func (d *InstanceDAO) CountStatsInRange(ctx context.Context, scan InstanceStatsScan, lo, hi time.Time) (int64, error) {
	cond, err := d.instanceStatsConditions(ctx, scan)
	if err != nil {
		return 0, err
	}
	q := d.Query.WfInstance
	windowCol := q.CreatedAt
	if scan.WindowBy == StatsWindowEnded {
		windowCol = q.EndedAt
	}
	return q.WithContext(ctx).Where(cond).Where(windowCol.Gte(lo), windowCol.Lte(hi)).Count()
}

// CountStats 快照计数：同过滤集，不筛时间窗。在途实例数等快照指标用。
func (d *InstanceDAO) CountStats(ctx context.Context, scan InstanceStatsScan) (int64, error) {
	cond, err := d.instanceStatsConditions(ctx, scan)
	if err != nil {
		return 0, err
	}
	return d.Query.WfInstance.WithContext(ctx).Where(cond).Count()
}

// Create 创建单个Instance
func (d *InstanceDAO) Create(ctx context.Context, entity *model.WfInstance) error {
	if entity == nil {
		return fmt.Errorf("instance cannot be nil")
	}

	q := d.Query.WfInstance
	return q.WithContext(ctx).Create(entity)
}

// CreateBatch 批量创建Instance
func (d *InstanceDAO) CreateBatch(ctx context.Context, entities []*model.WfInstance) error {
	if len(entities) == 0 {
		return nil
	}

	q := d.Query.WfInstance
	return q.WithContext(ctx).Create(entities...)
}

// Get 根据ID获取Instance
func (d *InstanceDAO) Get(ctx context.Context, id string) (*model.WfInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("id cannot be empty")
	}

	q := d.Query.WfInstance
	entity, err := q.WithContext(ctx).Where(q.ID.Eq(id)).First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return entity, nil
}

// GetActiveByBusinessKey 精确等值查询活表中占用该 businessKey 的实例（不限流程定义）。
// 活表残留状态即 draft/active/suspended（终态归档时活表删行、businessKey 释放），
// 三者皆占用唯一索引 uq_wf_instance_tenant_bizkey。无占用返回 (nil, nil)。
func (d *InstanceDAO) GetActiveByBusinessKey(ctx context.Context, tenantID, businessKey string) (*model.WfInstance, error) {
	if tenantID == "" || businessKey == "" {
		return nil, fmt.Errorf("tenantID and businessKey cannot be empty")
	}
	q := d.Query.WfInstance
	instance, err := q.WithContext(ctx).
		Where(q.TenantID.Eq(tenantID)).
		Where(q.BusinessKey.Eq(businessKey)).
		Where(q.Status.In(
			string(enums.InstanceStatusDraft),
			string(enums.InstanceStatusActive),
			string(enums.InstanceStatusSuspended),
		)).
		First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return instance, nil
}

// Update 更新流程实例
func (d *InstanceDAO) Update(ctx context.Context, entity *model.WfInstance) error {
	if entity == nil {
		return fmt.Errorf("entity cannot be nil")
	}

	q := d.Query.WfInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(entity.ID)).Updates(entity)
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("instance not found")
	}

	return nil
}

// Delete 删除流程实例
func (d *InstanceDAO) Delete(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("id cannot be empty")
	}

	q := d.Query.WfInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(id)).Delete()
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("instance not found")
	}

	return nil
}

// GetByProcessID 根据流程定义ID获取流程实例
func (d *InstanceDAO) GetByProcessID(ctx context.Context, ProcessID string, limit, offset int) ([]*model.WfInstance, int64, error) {
	if ProcessID == "" {
		return nil, 0, fmt.Errorf("ProcessID cannot be empty")
	}

	q := d.Query.WfInstance
	query := q.WithContext(ctx).Where(q.ProcessID.Eq(ProcessID))

	// 获取总数
	count, err := query.Count()
	if err != nil {
		return nil, 0, err
	}

	// 获取分页数据
	instances, err := query.Order(q.CreatedAt.Desc()).Limit(limit).Offset(offset).Find()
	if err != nil {
		return nil, 0, err
	}

	return instances, count, nil
}

// CountActiveByProcessID 统计某流程定义在指定租户下的活跃（active）实例数。
// 供流程多版本治理使用：某旧版本计数为 0 时，表示该版本已无运行中实例，可安全停用。
func (d *InstanceDAO) CountActiveByProcessID(ctx context.Context, tenantID, processID string) (int64, error) {
	if processID == "" {
		return 0, fmt.Errorf("ProcessID cannot be empty")
	}
	q := d.Query.WfInstance
	query := q.WithContext(ctx).
		Where(q.ProcessID.Eq(processID)).
		Where(q.Status.Eq(string(enums.InstanceStatusActive)))
	if tenantID != "" {
		query = query.Where(q.TenantID.Eq(tenantID))
	}
	return query.Count()
}

// SetParentID 设置实例的 parent_id（subProcess 嵌套：标记子实例归属的父实例）。
func (d *InstanceDAO) SetParentID(ctx context.Context, id, parentID string) error {
	if id == "" {
		return fmt.Errorf("id cannot be empty")
	}
	q := d.Query.WfInstance
	_, err := q.WithContext(ctx).Where(q.ID.Eq(id)).Update(q.ParentID, parentID)
	return err
}

// SetCurrentActivity 更新实例的当前节点（仅 active 实例）。
// 流程推进到 userTask 时由节点回调，保证管理端的"当前节点"列反映真实位置。
// 终态实例（completed/terminated 等）不更新，保留其最终归档时的值。
func (d *InstanceDAO) SetCurrentActivity(ctx context.Context, id, activityKey string) error {
	if id == "" {
		return nil
	}
	q := d.Query.WfInstance
	// 不显式赋 UpdatedAt：gorm 会自动追加 updated_at 赋值，显式再赋会触发
	// "对同一列进行了多次分配" (SQLSTATE 42601)，整条 UPDATE 失败。
	_, err := q.WithContext(ctx).
		Where(q.ID.Eq(id)).
		Where(q.Status.Eq(string(enums.InstanceStatusActive))).
		UpdateSimple(q.CurrentActivity.Value(activityKey))
	return err
}

// HasActiveByParentID 是否存在指定父实例的 active 子实例（subProcess 嵌套状态机用）。
func (d *InstanceDAO) HasActiveByParentID(ctx context.Context, parentID string) (bool, error) {
	if parentID == "" {
		return false, nil
	}
	q := d.Query.WfInstance
	n, err := q.WithContext(ctx).
		Where(q.ParentID.Eq(parentID)).
		Where(q.Status.Eq(string(enums.InstanceStatusActive))).
		Count()
	return n > 0, err
}

// ListActiveByParentID 列出父实例下全部在跑子实例（含变量）：active 之外含
// 任务级/实例级挂起的 suspended——挂起只是被暂停，仍是活着的子实例，漏掉它
// 会让 subProcess 节点重入时再启一条子流程。单个父实例下的子实例数量很小，
// 不分页。
func (d *InstanceDAO) ListActiveByParentID(ctx context.Context, parentID string) ([]*model.WfInstance, error) {
	if parentID == "" {
		return nil, nil
	}
	q := d.Query.WfInstance
	var rows []*model.WfInstance
	err := q.WithContext(ctx).
		Where(q.ParentID.Eq(parentID)).
		Where(q.Status.In(string(enums.InstanceStatusActive), string(enums.InstanceStatusSuspended))).
		Scan(&rows)
	return rows, err
}

// UpdateStatus 更新流程实例状态
func (d *InstanceDAO) UpdateStatus(ctx context.Context, id, status string) error {
	if id == "" || status == "" {
		return fmt.Errorf("id and status cannot be empty")
	}

	q := d.Query.WfInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(id)).Update(q.Status, status)
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("instance not found")
	}

	return nil
}

// TerminateInstance 终止流程实例
func (d *InstanceDAO) TerminateInstance(ctx context.Context, id, reason string) error {
	if id == "" {
		return fmt.Errorf("id cannot be empty")
	}

	now := time.Now()
	q := d.Query.WfInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(id)).Updates(map[string]interface{}{
		q.Status.ColumnName().String():    enums.InstanceStatusTerminated,
		q.EndedAt.ColumnName().String():   &now,
		q.EndReason.ColumnName().String(): reason,
	})
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("instance not found")
	}

	return nil
}

// instanceStatusCount 按状态分组的实例计数行
type instanceStatusCount struct {
	Status string `gorm:"column:status"`
	Count  int64  `gorm:"column:cnt"`
}

// instanceStatistics 实例统计核心实现：单次 GROUP BY 取出各状态计数，
// 供 GetInstanceStatistics / GetInstanceStatisticsByTenant 复用。
// tenantID/processID/startUserID 均为可选过滤条件。
func (d *InstanceDAO) instanceStatistics(ctx context.Context, tenantID, processID, startUserID string) (map[string]interface{}, error) {
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)
	tx := db.Table(model.TableNameWfInstance).
		Select("status, COUNT(*) AS cnt").
		Group("status")
	if tenantID != "" {
		tx = tx.Where("tenant_id = ?", tenantID)
	}
	if processID != "" {
		tx = tx.Where("process_id = ?", processID)
	}
	if startUserID != "" {
		tx = tx.Where("created_by = ?", startUserID)
	}

	var rows []instanceStatusCount
	if err := tx.Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("failed to group instance statistics: %w", err)
	}

	counts := make(map[string]int64, len(rows))
	var totalCount int64
	for _, r := range rows {
		counts[r.Status] = r.Count
		totalCount += r.Count
	}

	return map[string]interface{}{
		"total_count":      totalCount,
		"active_count":     counts[string(enums.InstanceStatusActive)],
		"completed_count":  counts[string(enums.InstanceStatusCompleted)],
		"suspended_count":  counts[string(enums.InstanceStatusSuspended)],
		"terminated_count": counts[string(enums.InstanceStatusTerminated)],
	}, nil
}

// GetInstanceStatisticsByTenant 根据租户获取流程实例统计信息
func (d *InstanceDAO) GetInstanceStatisticsByTenant(ctx context.Context, tenantID, ProcessID, startUserID string) (map[string]interface{}, error) {
	if tenantID == "" {
		return nil, fmt.Errorf("tenantID cannot be empty")
	}

	return d.instanceStatistics(ctx, tenantID, ProcessID, startUserID)
}

// taskInstanceQuery 任务维度实例 UNION 查询的分支材料。条件按所属表拆成
// 实例条件（i.*）与任务条件（t.*）两段；任务条件再分共享段（两表同构列）
// 与 run/hist 各自的受理人段——prev_assignee 列仅历史表有，运行分支不得引用。
type taskInstanceQuery struct {
	instConditions, taskConditions string
	// timeConditions 是任务完成时间窗，运行/历史/轨迹三类分支共用
	timeConditions            string
	runTaskCond, histTaskCond string
	runTaskArgs, histTaskArgs []interface{}
	instArgs, taskArgs        []interface{}
	timeArgs                  []interface{}
	traceUser                 string
}

// 任务维度查询三个分支的 FROM 骨架。
const (
	taskBranchRunFrom   = "FROM wf_instance i JOIN wf_task t ON i.id = t.process_instance_id WHERE 1=1"
	taskBranchHistFrom  = "FROM wf_hi_instance i JOIN wf_hi_task t ON i.id = t.process_instance_id WHERE 1=1"
	taskBranchTraceFrom = "FROM wf_instance i JOIN wf_hi_task t ON i.id = t.process_instance_id WHERE 1=1"
)

// buildTaskInstanceQuery 构建任务维度实例查询的条件。三个分支：运行时（活实例⋈
// 活任务）、历史（历史实例⋈历史任务）、轨迹（活实例⋈历史任务，TraceUser
// 非空时启用）——转办/改派轨迹行落历史表，实例活跃期内只有第三分支能命中。
func buildTaskInstanceQuery(req *dto.TaskQuery) taskInstanceQuery {
	// TraceUser 的轨迹行 OR 只挂在历史侧任务条件上，运行/历史分支的 assignee
	// 匹配却以 Assignee 为准——只传 TraceUser 不传 Assignee 时受理人条件会
	// 缺位（返回全量实例），入口归一化兜住调用口径
	if req.TraceUser != "" && req.Assignee == "" {
		req.Assignee = req.TraceUser
	}
	tq := taskInstanceQuery{}

	// 构建条件
	if req == nil {
		req = &dto.TaskQuery{}
	}
	// —— 实例条件（i.*）——
	if req.TenantID != "" {
		tq.instConditions += " AND i.tenant_id = ?"
		tq.instArgs = append(tq.instArgs, req.TenantID)
	}
	// 已删实例（删除时历史行标记 deleted）不进任何任务维度列表：
	// 本条件由全部分支共用，任一分支命中都被排除
	tq.instConditions += " AND i.status <> ?"
	tq.instArgs = append(tq.instArgs, string(enums.InstanceStatusDeleted))
	if len(req.InstanceStatuses) > 0 {
		tq.instConditions += " AND i.status IN (?)"
		tq.instArgs = append(tq.instArgs, req.InstanceStatuses)
	}
	if req.EndReasonPrefix != "" {
		tq.instConditions += " AND i.end_reason LIKE ? ESCAPE '!'"
		tq.instArgs = append(tq.instArgs, escapeLike(req.EndReasonPrefix)+"%")
	}
	for _, p := range req.EndReasonNotPrefixes {
		if p == "" {
			continue
		}
		tq.instConditions += " AND (i.end_reason IS NULL OR i.end_reason NOT LIKE ? ESCAPE '!')"
		tq.instArgs = append(tq.instArgs, escapeLike(p)+"%")
	}
	if clause, codeArgs := endReasonCodeAndClause("i.end_reason", req.EndReasonCodes, req.EndReasonExcludeCodes); clause != "" {
		tq.instConditions += clause
		tq.instArgs = append(tq.instArgs, codeArgs...)
	}
	if req.Keyword != "" {
		// keyword 命中申请标题 / 业务键 / 编号（实例ID）/ 申请人（StartUserIDs，宿主按姓名解析）
		tq.instConditions += " AND (i.name LIKE ? ESCAPE '!' OR i.business_key LIKE ? ESCAPE '!' OR i.id LIKE ? ESCAPE '!'"
		kw := likeContains(req.Keyword)
		tq.instArgs = append(tq.instArgs, kw, kw, kw)
		if len(req.StartUserIDs) > 0 {
			ph := strings.TrimSuffix(strings.Repeat("?,", len(req.StartUserIDs)), ",")
			tq.instConditions += " OR i.start_user_id IN (" + ph + ")"
			for _, id := range req.StartUserIDs {
				tq.instArgs = append(tq.instArgs, id)
			}
		}
		tq.instConditions += ")"
	}
	// —— 任务条件（t.*）——
	if req.Assignee != "" {
		// 候选维度：assignee=user OR (Pending 未签收 且 user 在候选人池 wf_task_assignee)。
		// 候选池匹配 person（entity_id=user）、role（entity_id IN userRoleIDs）与
		// department（entity_id IN userDeptIDs，dept 候选任务落库的是部门实体）。
		// 条件不含历史表专属列，运行/历史分支共用同一份
		if req.CandidateUser != "" {
			poolCond := "(ca.entity_type = 'person' AND ca.entity_id = ?)"
			poolArgs := []interface{}{}
			for _, group := range []struct {
				entityType string
				ids        []string
			}{{"role", req.CandidateRoleIDs}, {"department", req.CandidateDeptIDs}} {
				if len(group.ids) == 0 {
					continue
				}
				ph := strings.TrimSuffix(strings.Repeat("?,", len(group.ids)), ",")
				poolCond += " OR (ca.entity_type = '" + group.entityType + "' AND ca.entity_id IN (" + ph + "))"
				for _, id := range group.ids {
					poolArgs = append(poolArgs, id)
				}
			}
			if len(poolArgs) > 0 {
				poolCond = "(" + poolCond + ")"
			}
			cond := " AND (t.assignee = ? OR (t.status = ? AND EXISTS (SELECT 1 FROM wf_task_assignee ca WHERE ca.task_id = t.id AND " + poolCond + ")))"
			args := append([]interface{}{req.Assignee, string(enums.TaskStatusPending), req.CandidateUser}, poolArgs...)
			tq.runTaskCond, tq.histTaskCond = cond, cond
			tq.runTaskArgs, tq.histTaskArgs = args, args
		} else if req.TraceUser != "" {
			// 已办维度：assignee=user OR 流转轨迹行（task_type IN (forward,reassign)
			// 且 prev_assignee=user）。转办/改派都原地换受理人，转办人与被改派的
			// 原受理人在 assignee 口径上不可达，凭轨迹行进已办列表；委派/归还行
			// 刻意不进（存续窗口内详情可读即可）。prev_assignee 仅历史表有——
			// 运行分支只按 assignee 匹配（轨迹行从不落运行表，语义不变），
			// 历史分支带轨迹行 OR，活跃实例的轨迹行由第三分支命中
			tq.runTaskCond = " AND t.assignee = ?"
			tq.runTaskArgs = []interface{}{req.Assignee}
			tq.histTaskCond = " AND (t.assignee = ? OR (t.task_type IN (?,?) AND t.prev_assignee = ?))"
			tq.histTaskArgs = []interface{}{req.Assignee, string(constants.TaskTypeForward), string(constants.TaskTypeReassign), req.TraceUser}
		} else {
			cond, args := " AND t.assignee = ?", []interface{}{req.Assignee}
			tq.runTaskCond, tq.histTaskCond = cond, cond
			tq.runTaskArgs, tq.histTaskArgs = args, args
		}
	}
	if len(req.Status) > 0 {
		tq.taskConditions += " AND t.status IN (?)"
		tq.taskArgs = append(tq.taskArgs, req.Status)
	}
	if req.TaskDefKey != "" {
		tq.taskConditions += " AND t.task_def_key = ?"
		tq.taskArgs = append(tq.taskArgs, req.TaskDefKey)
	}
	if req.ApprovalType != "" {
		tq.taskConditions += " AND t.approval_type = ?"
		tq.taskArgs = append(tq.taskArgs, req.ApprovalType)
	}
	if req.EndedAfter != nil {
		tq.timeConditions += " AND t.ended_at >= ?"
		tq.timeArgs = append(tq.timeArgs, *req.EndedAfter)
	}
	if req.EndedBefore != nil {
		tq.timeConditions += " AND t.ended_at <= ?"
		tq.timeArgs = append(tq.timeArgs, *req.EndedBefore)
	}
	tq.traceUser = req.TraceUser
	return tq
}

// branchSQLs 返回各分支的 SELECT 与参数（参数顺序与分支 SQL 一致）。
// 运行时/历史分支拼装全部条件；轨迹分支只认轨迹行、不带任务条件，
// 避免归档的 returned 等常规历史行混入。selectExpr 为分支投影。
func (tq taskInstanceQuery) branchSQLs(selectExpr string) ([]string, [][]interface{}) {
	runCond := tq.instConditions + tq.taskConditions + tq.timeConditions + tq.runTaskCond
	runArgs := concatArgs(tq.instArgs, tq.taskArgs, tq.timeArgs, tq.runTaskArgs)
	histCond := tq.instConditions + tq.taskConditions + tq.timeConditions + tq.histTaskCond
	histArgs := concatArgs(tq.instArgs, tq.taskArgs, tq.timeArgs, tq.histTaskArgs)
	sqls := []string{selectExpr + " " + taskBranchRunFrom + runCond, selectExpr + " " + taskBranchHistFrom + histCond}
	argsList := [][]interface{}{runArgs, histArgs}
	if tq.traceUser != "" {
		traceCond := tq.instConditions + tq.timeConditions + " AND t.task_type IN (?,?) AND t.prev_assignee = ?"
		traceArgs := concatArgs(tq.instArgs, tq.timeArgs, []interface{}{string(constants.TaskTypeForward), string(constants.TaskTypeReassign), tq.traceUser})
		sqls = append(sqls, selectExpr+" "+taskBranchTraceFrom+traceCond)
		argsList = append(argsList, traceArgs)
	}
	return sqls, argsList
}

// concatArgs 顺序拼接多段查询参数，不共享底层数组。
func concatArgs(parts ...[]interface{}) []interface{} {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]interface{}, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// branches 返回整行分支 SQL。
func (tq taskInstanceQuery) branches() ([]string, [][]interface{}) {
	return tq.branchSQLs("SELECT i.*")
}

// branchExistsSQLs 返回实例驱动的分页 SQL：外层按实例表有序扫描，内层相关子查询
// 以 LIMIT 1 判断存在匹配任务（阻止优化器半联接物化）。
// 参数顺序与 SQL 一致：外层实例条件在前，内层任务条件在后。
func (tq taskInstanceQuery) branchExistsSQLs() ([]string, [][]interface{}) {
	runArgs := concatArgs(tq.instArgs, tq.taskArgs, tq.runTaskArgs, tq.timeArgs)
	histArgs := concatArgs(tq.instArgs, tq.taskArgs, tq.histTaskArgs, tq.timeArgs)
	sqls := []string{
		"SELECT i.id, i.created_at FROM wf_instance i WHERE 1=1" + tq.instConditions +
			" AND (SELECT 1 FROM wf_task t WHERE t.process_instance_id = i.id" + tq.taskConditions + tq.runTaskCond + tq.timeConditions + " LIMIT 1) IS NOT NULL",
		"SELECT i.id, i.created_at FROM wf_hi_instance i WHERE 1=1" + tq.instConditions +
			" AND (SELECT 1 FROM wf_hi_task t WHERE t.process_instance_id = i.id" + tq.taskConditions + tq.histTaskCond + tq.timeConditions + " LIMIT 1) IS NOT NULL",
	}
	argsList := [][]interface{}{runArgs, histArgs}
	if tq.traceUser != "" {
		traceCond := " AND t.task_type IN (?,?) AND t.prev_assignee = ?"
		traceArgs := concatArgs(tq.instArgs, []interface{}{string(constants.TaskTypeForward), string(constants.TaskTypeReassign), tq.traceUser}, tq.timeArgs)
		sqls = append(sqls, "SELECT i.id, i.created_at FROM wf_instance i WHERE 1=1"+tq.instConditions+
			" AND (SELECT 1 FROM wf_hi_task t WHERE t.process_instance_id = i.id"+traceCond+tq.timeConditions+" LIMIT 1) IS NOT NULL")
		argsList = append(argsList, traceArgs)
	}
	return sqls, argsList
}

// taskPageInstanceDrivenThreshold 命中实例数超过该值时分页改走实例有序扫描，
// 避免对海量任务做聚合去重排序；测试可覆盖。
var taskPageInstanceDrivenThreshold int64 = 20000

// countTaskInstanceQuery 任务维度实例数：各分支只取实例 id 做 COUNT(DISTINCT)。
func countTaskInstanceQuery(ctx context.Context, db *gorm.DB, tq taskInstanceQuery) (int64, error) {
	branches, args := tq.branchSQLs("SELECT i.id")
	sql := fmt.Sprintf("SELECT COUNT(DISTINCT id) FROM (%s) combined",
		strings.Join(branches, "\n UNION ALL \n"))
	var total int64
	if err := db.WithContext(ctx).Raw(sql, flattenBranchArgs(args)...).Scan(&total).Error; err != nil {
		return 0, err
	}
	return total, nil
}

// CountByTaskConditions 任务维度实例计数，与 ListByTaskConditions 同口径
// （含实例状态桶/关键字/时间窗），供游标分页首屏取总数。
func (d *InstanceDAO) CountByTaskConditions(ctx context.Context, req *dto.TaskQuery) (int64, error) {
	if req == nil {
		req = &dto.TaskQuery{}
	}
	if req.TenantID == "" {
		return 0, errors.New("tenantID required")
	}
	tq := buildTaskInstanceQuery(req)
	return countTaskInstanceQuery(ctx, d.Query.WfInstance.UnderlyingDB(), tq)
}

// ListByTaskConditions 根据任务条件关联查询流程实例列表（并关联流程定义）。
// created_at 排序走窄列分页 + 按 ID 回表；其他排序字段回退整行实现。
func (d *InstanceDAO) ListByTaskConditions(ctx context.Context, req *dto.TaskQuery) ([]*model.WfInstance, int64, error) {
	if req == nil {
		req = &dto.TaskQuery{}
	}
	if req.TenantID == "" {
		return nil, 0, errors.New("tenantID required")
	}
	tq := buildTaskInstanceQuery(req)
	if req.OrderBy != "" && req.OrderBy != "created_at" && isValidOrderBy(req.OrderBy) {
		return d.listByTaskConditionsLegacy(ctx, req, tq)
	}

	// 计数：各分支只取实例 id 做 COUNT(DISTINCT)，不拉整行。
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)
	total, err := countTaskInstanceQuery(ctx, db, tq)
	if err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []*model.WfInstance{}, 0, nil
	}

	offset, size := paginate(&req.PageRequest)
	if size <= 0 {
		return []*model.WfInstance{}, total, nil
	}
	// 越过末页直接返回空页：分支 LIMIT offset+size 否则会拉取全部分支行到内存归并
	if int64(offset) >= total {
		return []*model.WfInstance{}, total, nil
	}
	orderDir := "ASC"
	if req.OrderDesc {
		orderDir = "DESC"
	}
	// 每分支取前 offset+size 条即可覆盖全局页（分支内排名不超过全局排名）。
	branchLimit := offset + size
	var pageBranches []string
	var pageArgs [][]interface{}
	if total > taskPageInstanceDrivenThreshold {
		pageBranches, pageArgs = tq.branchExistsSQLs()
	} else {
		pageBranches, pageArgs = tq.branchSQLs("SELECT DISTINCT i.id, i.created_at")
	}
	keys := make([][]instancePageKey, 0, len(pageBranches))
	for i, branch := range pageBranches {
		branchSQL := branch + " ORDER BY i.created_at " + orderDir + ", i.id " + orderDir + " LIMIT ?"
		args := append(append([]interface{}{}, pageArgs[i]...), branchLimit)
		var rows []instancePageKey
		if err := db.Raw(branchSQL, args...).Scan(&rows).Error; err != nil {
			return nil, 0, err
		}
		keys = append(keys, rows)
	}
	pageIDs := mergeInstancePageKeys(keys, req.OrderDesc, size, offset)
	list, err := fetchInstancesByIDs(ctx, db, pageIDs)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

// listByTaskConditionsLegacy 整行 UNION 实现，供非 created_at 排序回退。
func (d *InstanceDAO) listByTaskConditionsLegacy(ctx context.Context, req *dto.TaskQuery, tq taskInstanceQuery) ([]*model.WfInstance, int64, error) {
	branchSQLs, branchArgs := tq.branches()

	// 合并各来源分支。一个实例可能命中多个任务、甚至同时出现在多个子查询里，
	// 用 UNION + COUNT(DISTINCT id) 去重，保证分页总数准确。
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)
	lobDistinct := !dialect.Of(db).SetOpDistinctOnLob
	unionSQL := joinTaskBranches(branchSQLs, lobDistinct)
	unionArgs := make([]interface{}, 0, 8)
	for _, ba := range branchArgs {
		unionArgs = append(unionArgs, ba...)
	}

	// 构建 Count SQL。内联视图别名不带 AS，部分方言不允许。
	countSQL := fmt.Sprintf("SELECT COUNT(DISTINCT id) FROM (%s) combined", unionSQL)

	var total int64
	if err := db.Raw(countSQL, unionArgs...).Scan(&total).Error; err != nil {
		return nil, 0, err
	}

	if total == 0 {
		return []*model.WfInstance{}, 0, nil
	}

	// 构建分页查询 SQL
	offset, size := paginate(&req.PageRequest)

	orderBy := "created_at"
	if req.OrderBy != "" && isValidOrderBy(req.OrderBy) {
		orderBy = req.OrderBy
	}
	orderDir := "DESC"
	if !req.OrderDesc {
		orderDir = "ASC"
	}

	if lobDistinct {
		list, err := listTaskInstancesByIDs(db, unionSQL, unionArgs, orderBy, orderDir, size, offset)
		if err != nil {
			return nil, 0, err
		}
		return list, total, nil
	}

	listSQL := fmt.Sprintf("SELECT * FROM (%s) combined ORDER BY %s %s LIMIT ? OFFSET ?",
		unionSQL, orderBy, orderDir)

	listArgs := append(append([]interface{}{}, unionArgs...), size, offset)

	var list []*model.WfInstance
	if err := db.Raw(listSQL, listArgs...).Scan(&list).Error; err != nil {
		return nil, 0, err
	}

	return list, total, nil
}

// joinTaskBranches 拼接任务维度查询的各分支。分支取的是整行、含大字段，
// 大字段不能参与比较的库只能用 UNION ALL：外层都按 id 去重，结果不变。
func joinTaskBranches(branchSQLs []string, lobDistinct bool) string {
	if lobDistinct {
		return strings.Join(branchSQLs, "\n UNION ALL \n")
	}
	return strings.Join(branchSQLs, "\n UNION \n")
}

// lobSortColumns 实例表的大字段列，不能用来聚合排序。
var lobSortColumns = map[string]bool{"variables": true}

// listTaskInstancesByIDs 两步取任务维度实例列表：先只按窄列分页出去重后的
// 实例 id，再按 id 回运行表、历史表取整行。大字段不能参与比较的库上整行
// 做不了去重排序。同一 id 两张表都有时取运行表的行。
func listTaskInstancesByIDs(db *gorm.DB, unionSQL string, unionArgs []interface{}, orderBy, orderDir string, size, offset int) ([]*model.WfInstance, error) {
	if lobSortColumns[orderBy] {
		orderBy = "created_at"
	}
	var page []struct {
		ID string `gorm:"column:id"`
	}
	pageSQL := fmt.Sprintf("SELECT id, MIN(%s) AS sort_val FROM (%s) combined GROUP BY id ORDER BY sort_val %s, id %s LIMIT ? OFFSET ?",
		orderBy, unionSQL, orderDir, orderDir)
	args := append(append([]interface{}{}, unionArgs...), size, offset)
	if err := db.Raw(pageSQL, args...).Scan(&page).Error; err != nil {
		return nil, err
	}
	if len(page) == 0 {
		return []*model.WfInstance{}, nil
	}
	ids := make([]string, 0, len(page))
	for _, p := range page {
		ids = append(ids, p.ID)
	}

	byID := make(map[string]*model.WfInstance, len(ids))
	missing := ids
	for _, table := range []string{"wf_instance", "wf_hi_instance"} {
		if len(missing) == 0 {
			break
		}
		var rows []*model.WfInstance
		if err := db.Raw("SELECT * FROM "+table+" WHERE id IN (?)", missing).Scan(&rows).Error; err != nil {
			return nil, err
		}
		still := missing[:0]
		for _, row := range rows {
			byID[row.ID] = row
		}
		for _, id := range missing {
			if _, ok := byID[id]; !ok {
				still = append(still, id)
			}
		}
		missing = still
	}

	list := make([]*model.WfInstance, 0, len(page))
	for _, p := range page {
		if row, ok := byID[p.ID]; ok {
			list = append(list, row)
		}
	}
	return list, nil
}

// instanceUnionQuery 预构建的运行时/历史实例表合并查询：两分支同构，conditions/args 由分页与计数复用
type instanceUnionQuery struct {
	conditions string
	args       []interface{}
}

// buildInstanceUnionQuery 构建实例合并查询的 WHERE 条件（运行时/历史两分支共用同一段条件）。
// statuses 为空时排除软删除行：deleted 对用户不可见，任何列表不应带出。
func buildInstanceUnionQuery(tenantID string, processIDs []string, startUserID string, statuses []string, keyword string, startTimeFrom, startTimeTo *time.Time, instanceID, businessKey, endReasonPrefix string, endReasonNotPrefixes ...string) instanceUnionQuery {
	return buildInstanceUnionQueryWithEndReasonCodes(tenantID, processIDs, startUserID, statuses, keyword, startTimeFrom, startTimeTo, instanceID, businessKey, endReasonPrefix, endReasonNotPrefixes, nil, nil)
}

// buildInstanceUnionQueryWithEndReasonCodes 在 buildInstanceUnionQuery 基础上支持
// end_reason 机器码包含/排除条件（与旧前缀条件 AND 叠加）。
func buildInstanceUnionQueryWithEndReasonCodes(tenantID string, processIDs []string, startUserID string, statuses []string, keyword string, startTimeFrom, startTimeTo *time.Time, instanceID, businessKey, endReasonPrefix string, endReasonNotPrefixes, endReasonCodes, endReasonExcludeCodes []string) instanceUnionQuery {
	uq := instanceUnionQuery{}

	if tenantID != "" {
		uq.conditions += " AND tenant_id = ?"
		uq.args = append(uq.args, tenantID)
	}
	if len(processIDs) > 0 {
		placeholders := make([]string, 0, len(processIDs))
		for _, id := range processIDs {
			if id == "" {
				continue
			}
			placeholders = append(placeholders, "?")
			uq.args = append(uq.args, id)
		}
		if len(placeholders) > 0 {
			uq.conditions += " AND process_id IN (" + strings.Join(placeholders, ",") + ")"
		}
	}
	if instanceID != "" {
		uq.conditions += " AND id = ?"
		uq.args = append(uq.args, instanceID)
	}
	if businessKey != "" {
		uq.conditions += " AND business_key = ?"
		uq.args = append(uq.args, businessKey)
	}
	if startUserID != "" {
		uq.conditions += " AND start_user_id = ?"
		uq.args = append(uq.args, startUserID)
	}
	if len(statuses) > 0 {
		placeholders := make([]string, 0, len(statuses))
		for _, s := range statuses {
			if s == "" {
				continue
			}
			placeholders = append(placeholders, "?")
			uq.args = append(uq.args, s)
		}
		if len(placeholders) > 0 {
			uq.conditions += " AND status IN (" + strings.Join(placeholders, ",") + ")"
		}
	} else {
		// 未显式指定状态时排除软删除行：deleted 对用户不可见，任何列表不应带出
		uq.conditions += " AND status <> ?"
		uq.args = append(uq.args, string(enums.InstanceStatusDeleted))
	}
	if endReasonPrefix != "" {
		uq.conditions += " AND end_reason LIKE ? ESCAPE '!'"
		uq.args = append(uq.args, escapeLike(endReasonPrefix)+"%")
	}
	for _, p := range endReasonNotPrefixes {
		if p == "" {
			continue
		}
		uq.conditions += " AND (end_reason IS NULL OR end_reason NOT LIKE ? ESCAPE '!')"
		uq.args = append(uq.args, escapeLike(p)+"%")
	}
	if clause, codeArgs := endReasonCodeAndClause("end_reason", endReasonCodes, endReasonExcludeCodes); clause != "" {
		uq.conditions += clause
		uq.args = append(uq.args, codeArgs...)
	}
	if keyword != "" {
		// 申请编号即实例ID，纳入 keyword 匹配
		kw := likeContains(keyword)
		uq.conditions += " AND (name LIKE ? ESCAPE '!' OR business_key LIKE ? ESCAPE '!' OR id LIKE ? ESCAPE '!')"
		uq.args = append(uq.args, kw, kw, kw)
	}
	if startTimeFrom != nil {
		uq.conditions += " AND created_at >= ?"
		uq.args = append(uq.args, *startTimeFrom)
	}
	if startTimeTo != nil {
		uq.conditions += " AND created_at <= ?"
		uq.args = append(uq.args, *startTimeTo)
	}
	return uq
}

// InstanceUnionPageRequest 实例合并分页查询（运行表 UNION 历史表）参数。
type InstanceUnionPageRequest struct {
	TenantID              string
	ProcessIDs            []string
	StartUserID           string
	Statuses              []string
	Keyword               string
	StartTimeFrom         *time.Time
	StartTimeTo           *time.Time
	Limit                 int
	Offset                int
	InstanceID            string
	BusinessKey           string
	EndReasonPrefix       string
	EndReasonNotPrefixes  []string
	EndReasonCodes        []string
	EndReasonExcludeCodes []string
}

// GetInstancesUnionPagination 分页获取流程实例列表（合并运行时和历史表，支持多租户）。
// processIDs 按流程定义 ID 集合过滤（IN 语义）。
func (d *InstanceDAO) GetInstancesUnionPagination(ctx context.Context, tenantID string, processIDs []string, startUserID string, statuses []string, keyword string, startTimeFrom, startTimeTo *time.Time, limit, offset int, instanceID, businessKey, endReasonPrefix string, endReasonNotPrefixes ...string) ([]*model.WfInstance, int64, error) {
	return d.GetInstancesUnionPaginationWithFilter(ctx, &InstanceUnionPageRequest{
		TenantID:             tenantID,
		ProcessIDs:           processIDs,
		StartUserID:          startUserID,
		Statuses:             statuses,
		Keyword:              keyword,
		StartTimeFrom:        startTimeFrom,
		StartTimeTo:          startTimeTo,
		Limit:                limit,
		Offset:               offset,
		InstanceID:           instanceID,
		BusinessKey:          businessKey,
		EndReasonPrefix:      endReasonPrefix,
		EndReasonNotPrefixes: endReasonNotPrefixes,
	})
}

// GetInstancesUnionPaginationWithFilter 与 GetInstancesUnionPagination 同口径，
// end_reason 条件额外支持机器码包含/排除（精确 code 与 code: 前缀双读旧中文前缀）。
func (d *InstanceDAO) GetInstancesUnionPaginationWithFilter(ctx context.Context, req *InstanceUnionPageRequest) ([]*model.WfInstance, int64, error) {
	if req == nil {
		req = &InstanceUnionPageRequest{}
	}
	tenantID, processIDs, startUserID, statuses, keyword := req.TenantID, req.ProcessIDs, req.StartUserID, req.Statuses, req.Keyword
	startTimeFrom, startTimeTo := req.StartTimeFrom, req.StartTimeTo
	limit, offset := req.Limit, req.Offset
	if tenantID == "" {
		return nil, 0, errors.New("tenantID required")
	}
	uq := buildInstanceUnionQueryWithEndReasonCodes(tenantID, processIDs, startUserID, statuses, keyword, startTimeFrom, startTimeTo, req.InstanceID, req.BusinessKey, req.EndReasonPrefix, req.EndReasonNotPrefixes, req.EndReasonCodes, req.EndReasonExcludeCodes)
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)

	// 计数：两表各自 COUNT 相加（归档单事务搬行，两表无同 ID 双行）。
	// 外层必须是带 FROM 子句的标准 SELECT COUNT(*)：达梦等方言不支持无 FROM 的表达式 SELECT。
	countArgs := append(append([]interface{}{}, uq.args...), uq.args...)
	countSQL := "SELECT COUNT(*) FROM (SELECT 1 FROM wf_instance WHERE 1=1" + uq.conditions +
		" UNION ALL SELECT 1 FROM wf_hi_instance WHERE 1=1" + uq.conditions + ") combined"
	var total int64
	if err := db.Raw(countSQL, countArgs...).Scan(&total).Error; err != nil {
		return nil, 0, err
	}
	if total == 0 {
		return []*model.WfInstance{}, 0, nil
	}
	if limit <= 0 {
		return []*model.WfInstance{}, total, nil
	}
	if offset < 0 {
		offset = 0
	}
	// 越过末页直接返回空页：分支 LIMIT offset+limit 否则会拉取全部分支行到内存归并
	if int64(offset) >= total {
		return []*model.WfInstance{}, total, nil
	}

	// 每表取前 offset+limit 条窄列页键（created_at DESC, id DESC），归并后切出当页。
	branchLimit := offset + limit
	keys := make([][]instancePageKey, 0, 2)
	for _, table := range []string{"wf_instance", "wf_hi_instance"} {
		branchSQL := "SELECT id, created_at FROM " + table + " WHERE 1=1" + uq.conditions +
			" ORDER BY created_at DESC, id DESC LIMIT ?"
		args := append(append([]interface{}{}, uq.args...), branchLimit)
		var rows []instancePageKey
		if err := db.Raw(branchSQL, args...).Scan(&rows).Error; err != nil {
			return nil, 0, err
		}
		keys = append(keys, rows)
	}
	pageIDs := mergeInstancePageKeys(keys, true, limit, offset)
	list, err := fetchInstancesByIDs(ctx, db, pageIDs)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

// InstanceStatusBucket 状态桶计数定义：Name 为结果键，Statuses/EndReasonPrefix/
// EndReasonNotPrefixes/EndReasonCodes/EndReasonExcludeCodes 描述桶的实例条件，
// 与列表接口的实例状态过滤同构。
type InstanceStatusBucket struct {
	Name                  string
	Statuses              []string
	EndReasonPrefix       string
	EndReasonNotPrefixes  []string
	EndReasonCodes        []string
	EndReasonExcludeCodes []string
}

// bucketWhere 桶条件的 SQL 片段与参数（作用于合并后行集的 status/end_reason 列）
func bucketWhere(b InstanceStatusBucket) (string, []interface{}) {
	cond, args := "1=1", []interface{}{}
	if len(b.Statuses) > 0 {
		ph := strings.TrimSuffix(strings.Repeat("?,", len(b.Statuses)), ",")
		cond = "status IN (" + ph + ")"
		for _, s := range b.Statuses {
			args = append(args, s)
		}
		if b.EndReasonPrefix != "" {
			cond += " AND end_reason LIKE ? ESCAPE '!'"
			args = append(args, escapeLike(b.EndReasonPrefix)+"%")
		}
		for _, p := range b.EndReasonNotPrefixes {
			if p == "" {
				continue
			}
			cond += " AND (end_reason IS NULL OR end_reason NOT LIKE ? ESCAPE '!')"
			args = append(args, escapeLike(p)+"%")
		}
		if clause, codeArgs := endReasonCodeAndClause("end_reason", b.EndReasonCodes, b.EndReasonExcludeCodes); clause != "" {
			cond += clause
			args = append(args, codeArgs...)
		}
	}
	return cond, args
}

// bucketAlias 聚合列别名：桶名直接作别名可能撞数据库保留字（如 MySQL 的
// TERMINATED），统一加 s_ 前缀保证安全，扫描后再剥掉。
func bucketAlias(name string) (string, error) {
	if !isValidOrderBy(name) {
		return "", fmt.Errorf("invalid bucket name: %q", name)
	}
	return "s_" + name, nil
}

// stripBucketAlias 还原桶名（去掉 bucketAlias 加的安全前缀）
func stripBucketAlias(key string) string {
	return strings.TrimPrefix(key, "s_")
}

// rawCountToInt 聚合计数值转 int64（不同驱动可能回 int64/int/float64/[]byte/string）
func rawCountToInt(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case []byte:
		x, _ := strconv.ParseInt(string(n), 10, 64)
		return x
	case string:
		x, _ := strconv.ParseInt(n, 10, 64)
		return x
	}
	return 0
}

// scanBucketCounts 执行单行聚合并按列名转 map（列名带安全前缀，此处剥离还原桶名）
func scanBucketCounts(ctx context.Context, db *gorm.DB, sql string, args []interface{}) (map[string]int64, error) {
	var row map[string]interface{}
	if err := db.Raw(sql, args...).Scan(&row).Error; err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(row))
	for k, v := range row {
		out[stripBucketAlias(k)] = rawCountToInt(v)
	}
	return out, nil
}

// CountInstancesUnionByBuckets 与 GetInstancesUnionPagination 同口径（同表同条件、UNION ALL），
// 单次扫描按桶条件聚合计数；total 为未按状态过滤的全量。供列表接口搭车下发 chips 计数。
func (d *InstanceDAO) CountInstancesUnionByBuckets(ctx context.Context, tenantID, processID, startUserID, keyword string, startTimeFrom, startTimeTo *time.Time, buckets []InstanceStatusBucket) (map[string]int64, error) {
	if tenantID == "" {
		return nil, errors.New("tenantID required")
	}
	uq := buildInstanceUnionQuery(tenantID, []string{processID}, startUserID, nil, keyword, startTimeFrom, startTimeTo, "", "", "")

	// 参数顺序须与 SQL 文本一致：先外层 SELECT 的桶参数，再两个分支各一份条件参数
	selects := []string{"COUNT(*) AS total"}
	args := make([]interface{}, 0, len(uq.args)*2+len(buckets)*2)
	for _, b := range buckets {
		alias, err := bucketAlias(b.Name)
		if err != nil {
			return nil, err
		}
		cond, condArgs := bucketWhere(b)
		selects = append(selects, fmt.Sprintf("COALESCE(SUM(CASE WHEN %s THEN 1 ELSE 0 END), 0) AS %s", cond, alias))
		args = append(args, condArgs...)
	}
	args = append(args, uq.args...)
	args = append(args, uq.args...)

	// 只投影桶判定所需的 status/end_reason 窄列，不读整行大字段。
	sql := fmt.Sprintf(`SELECT %s FROM (
		SELECT status, end_reason FROM wf_instance WHERE 1=1 %s
		UNION ALL
		SELECT status, end_reason FROM wf_hi_instance WHERE 1=1 %s
	) combined`, strings.Join(selects, ", "), uq.conditions, uq.conditions)
	return scanBucketCounts(ctx, d.Query.WfInstance.UnderlyingDB().WithContext(ctx), sql, args)
}

// CountTaskInstancesByBuckets 与 ListByTaskConditions 同口径（同表同 JOIN 同条件、UNION 去重），
// 按桶条件 COUNT(DISTINCT id) 一次聚合出各状态桶的实例数；total 为未按状态过滤的全量。
func (d *InstanceDAO) CountTaskInstancesByBuckets(ctx context.Context, req *dto.TaskQuery, buckets []InstanceStatusBucket) (map[string]int64, error) {
	if req == nil {
		req = &dto.TaskQuery{}
	}
	if req.TenantID == "" {
		return nil, errors.New("tenantID required")
	}
	tq := buildTaskInstanceQuery(req)

	// 参数顺序须与 SQL 文本一致：先外层 SELECT 的桶参数，再各分支的条件参数。
	// 只投影桶判定所需的 (id, status, end_reason) 窄列；外层 COUNT(DISTINCT id)
	// 负责去重，分支间用 UNION ALL 省掉整行比较（含大字段）。
	branchSQLs, branchArgs := tq.branchSQLs("SELECT i.id, i.status, i.end_reason")
	selects := []string{"COUNT(DISTINCT id) AS total"}
	args := make([]interface{}, 0, 16)
	for _, b := range buckets {
		alias, err := bucketAlias(b.Name)
		if err != nil {
			return nil, err
		}
		cond, condArgs := bucketWhere(b)
		selects = append(selects, fmt.Sprintf("COUNT(DISTINCT CASE WHEN %s THEN id END) AS %s", cond, alias))
		args = append(args, condArgs...)
	}
	for _, ba := range branchArgs {
		args = append(args, ba...)
	}
	db := d.Query.WfInstance.UnderlyingDB().WithContext(ctx)
	sql := fmt.Sprintf("SELECT %s FROM (%s) combined",
		strings.Join(selects, ", "), strings.Join(branchSQLs, "\n UNION ALL \n"))
	return scanBucketCounts(ctx, db, sql, args)
}
