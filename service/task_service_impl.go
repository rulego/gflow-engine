// This file is the anchor for the TaskServiceImpl type: it declares the
// struct, its package-level interface assertion, and the two constructors
// (NewTaskService and NewTaskServiceWithQuery). The concrete methods live in
// the task_service_*.go siblings within this package.

package service

import (
	"context"
	"fmt"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/sirupsen/logrus"
)

var _ TaskService = (*TaskServiceImpl)(nil)
var _ TaskServiceInternal = (*TaskServiceImpl)(nil)

// TaskServiceImpl TaskService接口的实现
type TaskServiceImpl struct {
	taskDAO         TaskStore
	hiTaskDAO       HiTaskStore
	taskAssigneeDAO TaskAssigneeStore
	taskCommentDAO  TaskCommentStore
	idGenerator     IDGenerator
	workflowEngine  WorkflowEngine
}

// errTaskMissing 在办表里查不到任务的报错。实例结束时任务会归档（在办表删行、历史表
// 留档），归档过的按终态报「已办结」或「已失效」，拿着过期页面来办理的人才知道单子
// 出了什么事。历史表里也没有、或不属于当前租户，才是不存在。
func (s *TaskServiceImpl) errTaskMissing(ctx context.Context, actor Actor, taskID string) error {
	if s.hiTaskDAO != nil {
		archived, err := s.hiTaskDAO.Get(ctx, taskID)
		if err == nil && archived != nil && archived.TenantID == actor.TenantID {
			if archived.Status == string(enums.TaskStatusCompleted) {
				return fmt.Errorf("%w: task %s is archived", ErrTaskAlreadyCompleted, taskID)
			}
			return fmt.Errorf("%w: task %s is archived as %s", ErrTaskTerminated, taskID, archived.Status)
		}
		if err != nil {
			// 瞬时故障被降级成"不存在"会误导办理人，留痕便于发现
			logrus.WithError(err).WithField("taskId", taskID).Warn("archived task lookup failed; report as not found")
		}
	}
	return fmt.Errorf("%w: task", ErrNotFound)
}

// NewTaskService 创建TaskService实例
func NewTaskService(workflowEngine WorkflowEngine) TaskService {
	return &TaskServiceImpl{
		taskDAO:         dao.NewTaskDAO(),
		hiTaskDAO:       dao.NewHiTaskDAO(),
		taskAssigneeDAO: dao.NewTaskAssigneeDAO(),
		taskCommentDAO:  dao.NewTaskCommentDAO(),
		idGenerator:     workflowEngine.GetIDGenerator(),
		workflowEngine:  workflowEngine,
	}
}

// NewTaskServiceWithQuery 创建带Query参数的TaskService实例
func NewTaskServiceWithQuery(query *query.Query, workflowEngine WorkflowEngine) TaskService {
	return NewTaskServiceWithStores(nil, query, workflowEngine)
}

// NewTaskServiceWithStores 创建TaskService实例，未注入的存储按 query 构造内置 DAO
func NewTaskServiceWithStores(stores *Stores, query *query.Query, workflowEngine WorkflowEngine) TaskService {
	return &TaskServiceImpl{
		taskDAO:         stores.tasks(query),
		hiTaskDAO:       stores.hiTasks(query),
		taskAssigneeDAO: stores.taskAssignees(query),
		taskCommentDAO:  stores.taskComments(query),
		idGenerator:     workflowEngine.GetIDGenerator(),
		workflowEngine:  workflowEngine,
	}
}
