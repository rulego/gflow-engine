// service 层消费的存储窄接口：方法集为 service 层的实际调用，内置 DAO 均实现该
// 窄接口。替换实现（读写分离、缓存、测试替身）经 Builder.SetStores 注入，见
// stores.go。Underlying 以方法而非字段暴露 *query.Query（WithInstanceTx 据此开
// 事务），接口实现才不必背负 gorm gen 的查询束结构。

package service

import (
	"context"
	"time"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
)

// TaskStore 运行任务表存储。
type TaskStore interface {
	Underlying() *query.Query
	Create(ctx context.Context, entity *model.WfTask) error
	Get(ctx context.Context, id string) (*model.WfTask, error)
	Update(ctx context.Context, entity *model.WfTask) error
	Delete(ctx context.Context, id string) error
	GetByProcessInstanceID(ctx context.Context, processInstanceID string) ([]*model.WfTask, error)
	GetByParentID(ctx context.Context, parentID string) ([]*model.WfTask, error)
	List(ctx context.Context, query *dto.TaskQuery) ([]*model.WfTask, int64, error)
	AggregateActiveByProcess(ctx context.Context, tenantID string, limit int) ([]*dao.BacklogAggRow, error)
	ListProcessNamesByID(ctx context.Context, ids []string) (map[string]string, error)
}

// HiTaskStore 历史任务表存储。
type HiTaskStore interface {
	Underlying() *query.Query
	Create(ctx context.Context, entity *model.WfHiTask) error
	Get(ctx context.Context, id string) (*model.WfTask, error)
	Delete(ctx context.Context, id string) error
	List(ctx context.Context, query *dto.TaskQuery) ([]*model.WfTask, int64, error)
}

// InstanceStore 运行实例表存储。
type InstanceStore interface {
	Underlying() *query.Query
	List(ctx context.Context, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error)
	Create(ctx context.Context, entity *model.WfInstance) error
	Get(ctx context.Context, id string) (*model.WfInstance, error)
	Update(ctx context.Context, entity *model.WfInstance) error
	GetByProcessID(ctx context.Context, ProcessID string, limit, offset int) ([]*model.WfInstance, int64, error)
	GetActiveByBusinessKey(ctx context.Context, tenantID, businessKey string) (*model.WfInstance, error)
	CountActiveByProcessID(ctx context.Context, tenantID, processID string) (int64, error)
	HasActiveByParentID(ctx context.Context, parentID string) (bool, error)
	ListActiveByParentID(ctx context.Context, parentID string) ([]*model.WfInstance, error)
	SetCurrentActivity(ctx context.Context, id, activityKey string) error
	ListByTaskConditions(ctx context.Context, req *dto.TaskQuery) ([]*model.WfInstance, int64, error)
	GetInstancesUnionPagination(ctx context.Context, tenantID string, processIDs []string, startUserID string, statuses []string, keyword string, startTimeFrom, startTimeTo *time.Time, limit, offset int, instanceID, businessKey, endReasonPrefix string, endReasonNotPrefixes ...string) ([]*model.WfInstance, int64, error)
	CountInstancesUnionByBuckets(ctx context.Context, tenantID, processID, startUserID, keyword string, startTimeFrom, startTimeTo *time.Time, buckets []dao.InstanceStatusBucket) (map[string]int64, error)
	CountTaskInstancesByBuckets(ctx context.Context, req *dto.TaskQuery, buckets []dao.InstanceStatusBucket) (map[string]int64, error)
}

// HiInstanceStore 历史实例表存储。
type HiInstanceStore interface {
	Underlying() *query.Query
	List(ctx context.Context, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error)
	Get(ctx context.Context, id string) (*model.WfInstance, error)
	GetIncludingDeleted(ctx context.Context, id string) (*model.WfInstance, error)
	HasByParentID(ctx context.Context, parentID string) (bool, error)
	ListByParentID(ctx context.Context, parentID string) ([]*model.WfInstance, error)
	HasTerminatedByParentID(ctx context.Context, parentID string) (bool, error)
	GetRecentTerminalByBusinessKey(ctx context.Context, tenantID, businessKey string, endedAfter time.Time) (*model.WfInstance, error)
	Delete(ctx context.Context, id string) error
}

// ProcessStore 流程定义表存储。
type ProcessStore interface {
	Underlying() *query.Query
	List(ctx context.Context, request *dto.ProcessQueryRequest) ([]*model.WfProcess, int64, error)
	Get(ctx context.Context, id string) (*model.WfProcess, error)
	GetByIDs(ctx context.Context, ids []string) ([]*model.WfProcess, error)
	// GetByKey 按租户+processKey 取定义（无状态/排序过滤，主键序 First，多版本
	// 场景返回哪个版本不确定——按 key 取运行版本用 GetActiveByKey）
	GetByKey(ctx context.Context, tenantID, processKey string) (*model.WfProcess, error)
	GetByKeyAndVersion(ctx context.Context, tenantID, processKey string, version int32) (*model.WfProcess, error)
	GetLatestByKey(ctx context.Context, tenantID, processKey string) (*model.WfProcess, error)
	// GetActiveByKey 按租户+processKey 取当前 active 版本（版本降序；部署侧保证
	// 同 key 至多一个 active，供 subProcess 别名解析的 DB 回退用）
	GetActiveByKey(ctx context.Context, tenantID, processKey string) (*model.WfProcess, error)
	Update(ctx context.Context, entity *model.WfProcess) error
	Delete(ctx context.Context, tenantID, id string) error
	CountActiveReferencingForm(ctx context.Context, tenantID, formKey string) (int64, error)
	// ListActiveWithSubProcessNodes 取租户内 definition_json 含 subProcess 字样的
	// active 定义（粗筛，调用方解析 targetId；排除 excludeID）。
	ListActiveWithSubProcessNodes(ctx context.Context, tenantID, excludeID string) ([]*model.WfProcess, error)
}

// TaskAssigneeStore 候选池表存储。
type TaskAssigneeStore interface {
	Underlying() *query.Query
	CreateBatch(ctx context.Context, entities []*model.WfTaskAssignee) error
	GetByTaskID(ctx context.Context, tenantID, taskID string) ([]*model.WfTaskAssignee, error)
	GetByInstanceAndDefKey(ctx context.Context, tenantID, processInstanceID, taskDefKey string) ([]*model.WfTaskAssignee, error)
	DeleteByTaskAndEntities(ctx context.Context, tenantID, taskID, entityType string, entityIDs []string) error
	CountCandidateTasks(ctx context.Context, tenantID, userID string, roleIDs, deptIDs, statuses []string, createdAfter, dueBefore *time.Time, instanceStatuses ...string) (int64, error)
}

// TaskCommentStore 任务评论表存储。
type TaskCommentStore interface {
	Underlying() *query.Query
	Create(ctx context.Context, comment *model.WfTaskComment) error
	ListByTaskID(ctx context.Context, taskID string) ([]*model.WfTaskComment, error)
	ListByTaskIDs(ctx context.Context, taskIDs []string) ([]*model.WfTaskComment, error)
}

// 编译期锁定：具体 DAO 必须满足对应窄接口，宿主自有实现与内置实现同契约。
var (
	_ TaskStore         = (*dao.TaskDAO)(nil)
	_ HiTaskStore       = (*dao.HiTaskDAO)(nil)
	_ InstanceStore     = (*dao.InstanceDAO)(nil)
	_ HiInstanceStore   = (*dao.HiInstanceDAO)(nil)
	_ ProcessStore      = (*dao.ProcessDAO)(nil)
	_ TaskAssigneeStore = (*dao.TaskAssigneeDAO)(nil)
	_ TaskCommentStore  = (*dao.TaskCommentDAO)(nil)
)
