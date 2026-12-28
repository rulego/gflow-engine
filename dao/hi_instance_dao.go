package dao

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"gorm.io/gen/field"
)

// HiInstanceDAO 历史流程实例数据访问对象
type HiInstanceDAO struct {
	Query *query.Query
}

// NewHiInstanceDAO 创建HiInstanceDAO实例
func NewHiInstanceDAO() *HiInstanceDAO {
	return &HiInstanceDAO{
		Query: query.Q,
	}
}

// NewHiInstanceDAOWithQuery 创建带Query参数的HiInstanceDAO实例
func NewHiInstanceDAOWithQuery(query *query.Query) *HiInstanceDAO {
	return &HiInstanceDAO{
		Query: query,
	}
}

// List 查询历史流程实例列表。
// 字段语义与运行时 InstanceDAO.List 保持一致：
// Keyword 对 name/business_key 模糊匹配，BusinessKey 仅对 business_key 模糊匹配。
func (d *HiInstanceDAO) List(ctx context.Context, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error) {
	q := d.Query.WfHiInstance
	query := q.WithContext(ctx)

	// 租户隔离：与 InstanceDAO.List 同口径（request.TenantID 非空时强制过滤，
	// 空租户视为系统视角）。服务层列表查询会以 actor 租户覆盖该字段。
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

	// 按状态筛选（与 InstanceDAO.List 同口径；PageRequest.Status 复用）。
	// 未显式指定状态时排除软删除行：deleted 对用户不可见，任何列表不应带出
	// （同 buildInstanceUnionQuery）。
	if len(request.Status) > 0 {
		query = query.Where(q.Status.In(request.Status...))
	} else {
		query = query.Where(q.Status.Neq(string(enums.InstanceStatusDeleted)))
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

	// 关键字搜索：keyword 对 name/business_key 模糊匹配（使用分组条件确保 OR 被括号包裹，转义通配符）
	if request.Keyword != "" {
		query = query.Where(likeCondition(request.Keyword, "wf_hi_instance.name", "wf_hi_instance.business_key"))
	}

	// businessKey 模糊过滤：仅匹配 business_key（与 InstanceDAO.List 同口径）
	if request.BusinessKey != "" {
		query = query.Where(likeCondition(request.BusinessKey, "wf_hi_instance.business_key"))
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
	var list []*model.WfInstance
	err = query.Offset(offset).Limit(size).Scan(&list)
	if err != nil {
		return nil, 0, err
	}

	return list, total, nil
}

// ListAfterID keyset 流式拉取：按 id 升序返回 id 大于 afterID 的前 limit 条，
// 供需要全量遍历过滤集的场景（表单统计）逐批消费。过滤口径与 List 的租
// 户/流程Key/状态/时间窗一致，但不执行 COUNT、不走 OFFSET；limit 由调用
// 方按流式批大小给定，不受列表页 MaxPageSize 约束（该上限防的是前端一页
// 拉全表）。statuses/时间窗必填。
func (d *HiInstanceDAO) ListAfterID(ctx context.Context, tenantID, processKey string, statuses []string,
	createdAfter, createdBefore *time.Time, afterID string, limit int) ([]*model.WfInstance, error) {
	if tenantID == "" || len(statuses) == 0 || createdAfter == nil || createdBefore == nil {
		return nil, fmt.Errorf("tenantID, statuses and time range are required")
	}
	if limit < 1 {
		limit = 1
	}
	q := d.Query.WfHiInstance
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
func (d *HiInstanceDAO) CountInRange(ctx context.Context, tenantID, processKey string, statuses []string, lo, hi time.Time) (int64, error) {
	if tenantID == "" || len(statuses) == 0 {
		return 0, fmt.Errorf("tenantID and statuses are required")
	}
	q := d.Query.WfHiInstance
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

// hiInstanceStatsConditions 组装历史实例统计扫描的过滤条件（不含窗口）。
func (d *HiInstanceDAO) hiInstanceStatsConditions(ctx context.Context, scan InstanceStatsScan) (field.Expr, error) {
	if err := statsScanValidated(scan.TenantID, scan.Statuses, scan.WindowBy); err != nil {
		return nil, err
	}
	q := d.Query.WfHiInstance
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

// ListStatsAfterID 流程统计的 keyset 流式拉取，口径与 InstanceDAO.ListStatsAfterID
// 一致（历史表行剔除 variables 大列）。
func (d *HiInstanceDAO) ListStatsAfterID(ctx context.Context, scan InstanceStatsScan, afterTime time.Time, afterID string, limit int) ([]*model.WfInstance, error) {
	if scan.From.IsZero() || scan.To.IsZero() || scan.To.Before(scan.From) {
		return nil, fmt.Errorf("time range is required")
	}
	if limit < 1 {
		limit = 1
	}
	cond, err := d.hiInstanceStatsConditions(ctx, scan)
	if err != nil {
		return nil, err
	}
	q := d.Query.WfHiInstance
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
func (d *HiInstanceDAO) CountStatsInRange(ctx context.Context, scan InstanceStatsScan, lo, hi time.Time) (int64, error) {
	cond, err := d.hiInstanceStatsConditions(ctx, scan)
	if err != nil {
		return 0, err
	}
	q := d.Query.WfHiInstance
	windowCol := q.CreatedAt
	if scan.WindowBy == StatsWindowEnded {
		windowCol = q.EndedAt
	}
	return q.WithContext(ctx).Where(cond).Where(windowCol.Gte(lo), windowCol.Lte(hi)).Count()
}

// Create 创建单个HiInstance
func (d *HiInstanceDAO) Create(ctx context.Context, entity *model.WfHiInstance) error {
	if entity == nil {
		return fmt.Errorf("entity cannot be nil")
	}

	q := d.Query.WfHiInstance
	return q.WithContext(ctx).Create(entity)
}

// CreateBatch 批量创建HiInstance
func (d *HiInstanceDAO) CreateBatch(ctx context.Context, entities []*model.WfHiInstance) error {
	if len(entities) == 0 {
		return nil
	}

	q := d.Query.WfHiInstance
	return q.WithContext(ctx).Create(entities...)
}

// Get 根据ID获取HiInstance。软删除行（status=deleted）对用户不可见，按
// 未命中返回；需要读到原始行的清理/传播路径用 GetIncludingDeleted。
func (d *HiInstanceDAO) Get(ctx context.Context, id string) (*model.WfInstance, error) {
	entity, err := d.GetIncludingDeleted(ctx, id)
	if err != nil || entity == nil {
		return nil, err
	}
	if entity.Status == string(enums.InstanceStatusDeleted) {
		return nil, nil
	}
	return entity, nil
}

// GetIncludingDeleted 根据ID获取HiInstance原始行，不过滤软删除状态。
func (d *HiInstanceDAO) GetIncludingDeleted(ctx context.Context, id string) (*model.WfInstance, error) {
	if id == "" {
		return nil, fmt.Errorf("id cannot be empty")
	}

	q := d.Query.WfHiInstance
	var entity model.WfInstance
	err := q.WithContext(ctx).Where(q.ID.Eq(id)).Scan(&entity)
	if err != nil {
		return nil, err
	}
	if entity.ID == "" {
		return nil, nil
	}
	return &entity, nil
}

// HasByParentID 是否存在指定父实例的已归档（已完成）子实例（subProcess 嵌套状态机用）。
func (d *HiInstanceDAO) HasByParentID(ctx context.Context, parentID string) (bool, error) {
	if parentID == "" {
		return false, nil
	}
	q := d.Query.WfHiInstance
	n, err := q.WithContext(ctx).Where(q.ParentID.Eq(parentID)).Count()
	return n > 0, err
}

// ListByParentID 列出父实例下全部归档子实例（含状态与变量）。
func (d *HiInstanceDAO) ListByParentID(ctx context.Context, parentID string) ([]*model.WfInstance, error) {
	if parentID == "" {
		return nil, nil
	}
	q := d.Query.WfHiInstance
	var rows []*model.WfInstance
	err := q.WithContext(ctx).Where(q.ParentID.Eq(parentID)).Scan(&rows)
	return rows, err
}

// HasTerminatedByParentID 查父实例下是否有 status=terminated 的归档子实例
// （子流程被驳回终止归档到 hi_instance）。供 subProcess 父失败传播:
// 子 terminated 时父应走 Failure 边，而非被 HasByParentID 误判为 completed。
func (d *HiInstanceDAO) HasTerminatedByParentID(ctx context.Context, parentID string) (bool, error) {
	if parentID == "" {
		return false, nil
	}
	q := d.Query.WfHiInstance
	n, err := q.WithContext(ctx).Where(q.ParentID.Eq(parentID), q.Status.Eq(string(enums.InstanceStatusTerminated))).Count()
	return n > 0, err
}

// GetRecentTerminalByBusinessKey 精确等值查询历史表中 endedAt 不早于
// endedAfter 的同租户同 businessKey 归档实例（businessKey 终态幂等宽限窗口
// 预检用），取最近结束的一行。ended_at 为空的行不参与（结束时刻不可判定，
// 按窗口外处理，key 可复用）。无命中返回 (nil, nil)。
func (d *HiInstanceDAO) GetRecentTerminalByBusinessKey(ctx context.Context, tenantID, businessKey string, endedAfter time.Time) (*model.WfInstance, error) {
	if tenantID == "" || businessKey == "" {
		return nil, fmt.Errorf("tenantID and businessKey cannot be empty")
	}
	q := d.Query.WfHiInstance
	var entity model.WfInstance
	err := q.WithContext(ctx).
		Where(q.TenantID.Eq(tenantID)).
		Where(q.BusinessKey.Eq(businessKey)).
		Where(q.Status.Neq(string(enums.InstanceStatusDeleted))).
		Where(q.EndedAt.Gte(endedAfter)).
		Order(q.EndedAt.Desc()).
		Limit(1).
		Scan(&entity)
	if err != nil {
		return nil, err
	}
	if entity.ID == "" {
		return nil, nil
	}
	return &entity, nil
}

// Update 更新HiInstance
func (d *HiInstanceDAO) Update(ctx context.Context, entity *model.WfHiInstance) error {
	if entity == nil {
		return fmt.Errorf("entity cannot be nil")
	}

	q := d.Query.WfHiInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(entity.ID)).Updates(entity)
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("hi_instance not found")
	}

	return nil
}

// Delete 删除历史流程实例
func (d *HiInstanceDAO) Delete(ctx context.Context, id string) error {
	if id == "" {
		return fmt.Errorf("id cannot be empty")
	}

	q := d.Query.WfHiInstance
	result, err := q.WithContext(ctx).Where(q.ID.Eq(id)).Delete()
	if err != nil {
		return err
	}

	if result.RowsAffected == 0 {
		return fmt.Errorf("hi_instance not found")
	}

	return nil
}
