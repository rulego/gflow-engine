package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// 个人任务实例游标分页（已办/抄送）的窗口与分页默认值：缺省回看 90 天，上限 366 天。
const (
	UserTaskCursorDefaultWindow = 90 * 24 * time.Hour
	UserTaskCursorMaxWindow     = 366 * 24 * time.Hour
	userTaskCursorDefaultLimit  = 20
	userTaskCursorMaxLimit      = 100
)

// UserTaskCursorService 个人任务实例游标分页能力（可选接口）。
// 独立于 RuntimeService 主接口：替换实现不强制跟进，宿主按类型断言取用。
type UserTaskCursorService interface {
	CountDoneByBucketsInWindow(ctx context.Context, actor Actor, keyword string, startUserIDs []string, from, to *time.Time) (map[string]int64, error)
	GetUserTaskInstanceListCursor(ctx context.Context, actor Actor, query *UserTaskInstanceCursorQuery) (*UserTaskInstanceCursorResult, error)
}

var _ UserTaskCursorService = (*RuntimeServiceImpl)(nil)

// UserTaskInstanceCursorQuery 个人任务实例游标查询参数。
type UserTaskInstanceCursorQuery struct {
	TaskStatuses   []string
	ApprovalType   string
	IncludeTrace   bool
	InstanceStatus string
	Keyword        string
	StartUserIDs   []string
	EndedAfter     *time.Time
	EndedBefore    *time.Time
	Cursor         string
	Limit          int
	CountTotal     bool
}

// UserTaskInstanceCursorResult 游标分页结果。Total 仅在 CountTotal=true 时有效
// （追加页不算总数）；HasMore=true 时 NextCursor 非空。AppliedFrom/AppliedTo
// 回带生效时间窗（缺省 90 天时调用方按它算桶计数，口径才与列表一致）。
type UserTaskInstanceCursorResult struct {
	Instances   []*model.WfInstance
	Total       int64
	NextCursor  string
	HasMore     bool
	AppliedFrom *time.Time
	AppliedTo   *time.Time
}

type userTaskCursorStore interface {
	ListUserTaskInstancesCursor(ctx context.Context, req *dto.TaskQuery, cursorTime time.Time, cursorID string, limit int) ([]*model.WfInstance, string, bool, error)
	CountByTaskConditions(ctx context.Context, req *dto.TaskQuery) (int64, error)
}

// GetUserTaskInstanceListCursor 个人任务实例游标分页：缺省窗口近 90 天，上限 366 天；
// 未传时间窗时按缺省窗收口，游标按 (最近处理时间, 实例ID) 推进。
func (s *RuntimeServiceImpl) GetUserTaskInstanceListCursor(ctx context.Context, actor Actor, q *UserTaskInstanceCursorQuery) (*UserTaskInstanceCursorResult, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, err
	}
	if actor.UserID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	if q == nil {
		q = &UserTaskInstanceCursorQuery{}
	}
	clock := clockOf(s.workflowEngine)
	loc := clock.Location(ctx)
	if loc == nil {
		loc = time.Local
	}
	now := clock.Now().In(loc)
	from, to := q.EndedAfter, q.EndedBefore
	if from == nil && to == nil {
		d := now.Add(-UserTaskCursorDefaultWindow)
		from, to = &d, &now
	}
	if from != nil && to != nil {
		if to.Before(*from) {
			return nil, fmt.Errorf("%w: time window end before start", ErrValidation)
		}
		if to.Sub(*from) > UserTaskCursorMaxWindow {
			return nil, fmt.Errorf("%w: time window exceeds %d days", ErrValidation, int(UserTaskCursorMaxWindow/(24*time.Hour)))
		}
	}
	var cursorTime time.Time
	var cursorID string
	if q.Cursor != "" {
		t, id, ok := dao.DecodeUserTaskCursor(q.Cursor)
		if !ok {
			return nil, fmt.Errorf("%w: invalid cursor", ErrValidation)
		}
		cursorTime, cursorID = t, id
	}
	limit := q.Limit
	if limit <= 0 {
		limit = userTaskCursorDefaultLimit
	}
	if limit > userTaskCursorMaxLimit {
		limit = userTaskCursorMaxLimit
	}
	userID, tenantID := actor.UserID, actor.TenantID
	tq := &dto.TaskQuery{
		Assignee:     userID,
		TenantID:     tenantID,
		Keyword:      q.Keyword,
		StartUserIDs: q.StartUserIDs,
		ApprovalType: q.ApprovalType,
		EndedAfter:   from,
		EndedBefore:  to,
		PageRequest:  dto.PageRequest{Status: q.TaskStatuses},
	}
	if q.IncludeTrace {
		tq.TraceUser = userID
	}
	tq.InstanceStatuses, tq.EndReasonCodes, tq.EndReasonExcludeCodes = instanceStatusScope(q.InstanceStatus)
	if !storeSupportsEndReasonCodes(s.instanceDAO) {
		tq.EndReasonPrefix, tq.EndReasonNotPrefixes = legacyEndReasonPrefixFilter(tq.EndReasonCodes, tq.EndReasonExcludeCodes)
		tq.EndReasonCodes, tq.EndReasonExcludeCodes = nil, nil
	}
	store, ok := s.instanceDAO.(userTaskCursorStore)
	if !ok {
		return nil, fmt.Errorf("instance store does not support cursor pagination")
	}
	instances, nextCursor, hasMore, err := store.ListUserTaskInstancesCursor(ctx, tq, cursorTime, cursorID, limit)
	if err != nil {
		return nil, err
	}
	res := &UserTaskInstanceCursorResult{
		Instances:   instances,
		NextCursor:  nextCursor,
		HasMore:     hasMore,
		AppliedFrom: from,
		AppliedTo:   to,
	}
	if q.CountTotal {
		total, cerr := store.CountByTaskConditions(ctx, tq)
		if cerr != nil {
			return nil, cerr
		}
		res.Total = total
	}
	return res, nil
}

// CountDoneByBucketsInWindow 已办页状态桶计数（带任务完成时间窗，与游标列表同口径）。
func (s *RuntimeServiceImpl) CountDoneByBucketsInWindow(ctx context.Context, actor Actor, keyword string, startUserIDs []string, from, to *time.Time) (map[string]int64, error) {
	ctx = bindActor(ctx, actor)
	if actor.UserID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, err
	}
	q := &dto.TaskQuery{
		Assignee:     actor.UserID,
		TenantID:     actor.TenantID,
		Keyword:      keyword,
		StartUserIDs: startUserIDs,
		TraceUser:    actor.UserID,
		EndedAfter:   from,
		EndedBefore:  to,
		PageRequest: dto.PageRequest{
			Status: []string{string(enums.TaskStatusCompleted), string(enums.TaskStatusReturned)},
		},
	}
	return s.instanceDAO.CountTaskInstancesByBuckets(ctx, q, endReasonAwareBuckets(s.instanceDAO, instanceStatusBuckets(false)))
}
