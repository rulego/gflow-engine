package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

var _ HistoryService = (*HistoryServiceImpl)(nil)

// HistoryServiceImpl HistoryService的实现
type HistoryServiceImpl struct {
	hiInstanceDAO HiInstanceStore
	hiTaskDAO     HiTaskStore
	processDAO    ProcessStore
	// taskDAO 运行任务表：归档发生在实例终态批量拷贝，运行中实例的已完成
	// 任务只在活表；GetHistoricTaskInstance 查不到归档行时据此回落
	taskDAO TaskStore
	// instanceDAO 运行实例表：发起人视角剔值要读实例行的发起人与状态（运行中
	// 实例的历史任务回落行，实例行仍在活表）
	instanceDAO InstanceStore
	// engine 发起人剔值的规则解析走引擎（定义经 GetProcessService；SPI 模式经
	// FormPolicy.detail-starter）。独立构造（engine 为 nil）时按不剔放行
	engine WorkflowEngine
}

// NewHistoryService 创建HistoryService实例
func NewHistoryService() HistoryService {
	return &HistoryServiceImpl{
		hiInstanceDAO: dao.NewHiInstanceDAO(),
		hiTaskDAO:     dao.NewHiTaskDAO(),
		processDAO:    dao.NewProcessDAO(),
		taskDAO:       dao.NewTaskDAO(),
		instanceDAO:   dao.NewInstanceDAO(),
	}
}

// NewHistoryServiceWithQuery 用共享 *query.Query（事务内）构造 HistoryService
func NewHistoryServiceWithQuery(q *query.Query) HistoryService {
	return NewHistoryServiceWithStores(nil, q, nil)
}

// NewHistoryServiceWithStores 创建HistoryService实例，未注入的存储按 query 构造内置
// DAO；engine 供发起人视角剔值解析规则（可 nil）
func NewHistoryServiceWithStores(stores *Stores, q *query.Query, engine WorkflowEngine) HistoryService {
	return &HistoryServiceImpl{
		hiInstanceDAO: stores.hiInstances(q),
		hiTaskDAO:     stores.hiTasks(q),
		processDAO:    stores.processes(q),
		taskDAO:       stores.tasks(q),
		instanceDAO:   stores.instances(q),
		engine:        engine,
	}
}

// GetHistoricProcessInstances 获取历史流程实例列表
func (s *HistoryServiceImpl) GetHistoricProcessInstances(ctx context.Context, actor Actor, query *HistoricProcessInstanceQuery) ([]*HistoricProcessInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	if query == nil {
		query = &HistoricProcessInstanceQuery{}
	}

	if query.PageSize <= 0 {
		query.PageSize = dto.DefaultPageSize
	}
	if query.Page < 1 {
		query.Page = 1
	}

	// 转换查询条件
	instanceQuery := &dto.ProcessInstanceQueryDTO{
		InstanceID:    query.ProcessInstanceID,
		ProcessID:     query.ProcessDefinitionID,
		ProcessKey:    query.ProcessDefinitionKey,
		BusinessKey:   query.BusinessKey,
		StartUserID:   query.StartedBy,
		CreatedAfter:  query.StartedAfter,
		CreatedBefore: query.StartedBefore,
		PageRequest: dto.PageRequest{
			Page:     query.Page,
			PageSize: query.PageSize,
			OrderBy:  query.OrderBy,
		},
	}
	// Finished/Unfinished → 终态/活态状态集（DAO 按状态过滤）
	if query.Finished != nil && *query.Finished {
		instanceQuery.Status = []string{
			string(enums.InstanceStatusCompleted),
			string(enums.InstanceStatusTerminated),
			string(enums.InstanceStatusCancelled),
			string(enums.InstanceStatusFailed),
		}
	} else if query.Unfinished != nil && *query.Unfinished {
		instanceQuery.Status = []string{
			string(enums.InstanceStatusActive),
			string(enums.InstanceStatusSuspended),
			string(enums.InstanceStatusDraft),
		}
	}

	// 强制以 actor 租户为查询范围：系统身份空租户＝平台级扫描，非系统空租户 fail-closed。
	instanceQuery.TenantID = actor.TenantID
	instances, total, err := s.hiInstanceDAO.List(ctx, instanceQuery)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query historic process instances: %w", err)
	}

	// 按页批量取流程定义（一次 IN 查询），替代 convert 内逐行 Get 的 N+1
	defs, derr := s.loadProcessDefs(ctx, instances)
	if derr != nil {
		// 批量失败不阻断列表：convert 内还有单行回退
		logrus.WithError(derr).Warn("batch load process definitions failed; falling back to per-row Get")
	}

	historicInstances := make([]*HistoricProcessInstance, len(instances))
	for i, instance := range instances {
		historicInstances[i] = s.convertToHistoricProcessInstance(ctx, instance, defs)
	}

	return historicInstances, total, nil
}

// GetHistoricProcessInstance 根据ID获取历史流程实例
func (s *HistoryServiceImpl) GetHistoricProcessInstance(ctx context.Context, actor Actor, processInstanceID string) (*HistoricProcessInstance, error) {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty")
	}

	instance, err := s.hiInstanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get historic process instance: %w", err)
	}

	if instance == nil {
		return nil, fmt.Errorf("%w: historic process instance", ErrNotFound)
	}

	if err := ensureTenantAccess(ctx, "historic process instance", instance.TenantID); err != nil {
		return nil, err
	}

	return s.convertToHistoricProcessInstance(ctx, instance, nil), nil
}

// GetHistoricTaskInstances 获取历史任务实例列表
func (s *HistoryServiceImpl) GetHistoricTaskInstances(ctx context.Context, actor Actor, query *HistoricTaskInstanceQuery) ([]*HistoricTaskInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	if query == nil {
		query = &HistoricTaskInstanceQuery{}
	}

	if query.PageSize <= 0 {
		query.PageSize = dto.DefaultPageSize
	}
	if query.Page < 1 {
		query.Page = 1
	}

	// 转换查询条件（分页必须映射进 PageRequest，否则 DAO 回退到第 1 页/每页 10 条）
	taskQuery := dto.TaskQuery{
		TaskID:      query.TaskID,
		InstanceID:  &query.ProcessInstanceID,
		InstanceIDs: query.ProcessInstanceIDs,
		Name:        query.TaskName,
		Assignee:    query.TaskAssignee,
		Owner:       query.TaskOwner,
		TenantID:    actor.TenantID,
		// 完成时间窗 → EndedAfter/Before；创建时间窗 → CreatedAfter/Before
		EndedAfter:    query.TaskCompletedAfter,
		EndedBefore:   query.TaskCompletedBefore,
		CreatedAfter:  query.TaskCreatedAfter,
		CreatedBefore: query.TaskCreatedBefore,
		PageRequest: dto.PageRequest{
			Page:      query.Page,
			PageSize:  query.PageSize,
			OrderBy:   query.OrderBy,
			OrderDesc: strings.EqualFold(query.SortOrder, "desc"),
		},
	}

	// 查询任务
	tasks, total, err := s.hiTaskDAO.List(ctx, &taskQuery)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to query historic task instances: %w", err)
	}

	// 转换为历史任务实例
	historicTasks := make([]*HistoricTaskInstance, len(tasks))
	// 列表默认不带变量：快照可达 MB 级，仅显式要求（includeTaskLocalVariables）
	// 时填充；字段口径见 HistoricTaskInstance.Variables
	withVariables := query.IncludeTaskLocalVariables != nil && *query.IncludeTaskLocalVariables
	stripper := newStarterHiddenStripper(ctx, s, actor.UserID)
	for i, task := range tasks {
		historicTasks[i] = s.convertToHistoricTaskInstance(task)
		if withVariables {
			historicTasks[i].Variables = stripper.strip(task, taskVariablesSnapshot(task))
		}
	}

	return historicTasks, total, nil
}

// GetHistoricTaskInstance 根据ID获取历史任务实例
func (s *HistoryServiceImpl) GetHistoricTaskInstance(ctx context.Context, actor Actor, taskID string) (*HistoricTaskInstance, error) {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return nil, fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.hiTaskDAO.Get(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to get historic task instance: %w", err)
	}
	if task == nil {
		// 活表回落：归档发生在实例终态而非任务完成，运行中实例的已完成任务
		// 只存在于活表（variables 列即结束瞬间快照）。只回落已完成任务，
		// 在途任务不属于历史查询语义。
		if s.taskDAO == nil {
			return nil, fmt.Errorf("%w: historic task instance", ErrNotFound)
		}
		task, err = s.taskDAO.Get(ctx, taskID)
		if err != nil {
			return nil, fmt.Errorf("failed to get historic task instance: %w", err)
		}
		if task == nil || task.Status != string(enums.TaskStatusCompleted) {
			return nil, fmt.Errorf("%w: historic task instance", ErrNotFound)
		}
	}

	if err := ensureTenantAccess(ctx, "historic task instance", task.TenantID); err != nil {
		return nil, err
	}

	historic := s.convertToHistoricTaskInstance(task)
	historic.Variables = newStarterHiddenStripper(ctx, s, actor.UserID).strip(task, taskVariablesSnapshot(task))
	return historic, nil
}

// starterProcRules 缓存的实例定义剔值规则及可用性。
type starterProcRules struct {
	rules  initiatorFormRules
	loaded bool
}

// starterHiddenStripper 历史任务读出口的发起人剔值：发起人且无在办审批任务时剔除
// 行快照里的发起人节点表 h 键值（口径同实例 / 任务读出口）。实例行、在办任务与
// 规则按实例 / 定义缓存，列表行间复用；实例 / 定义读取失败按不剔放行。
type starterHiddenStripper struct {
	ctx       context.Context
	svc       *HistoryServiceImpl
	userID    string
	instances map[string]*model.WfInstance
	procRules map[string]starterProcRules
}

func newStarterHiddenStripper(ctx context.Context, svc *HistoryServiceImpl, userID string) *starterHiddenStripper {
	return &starterHiddenStripper{
		ctx:       ctx,
		svc:       svc,
		userID:    userID,
		instances: map[string]*model.WfInstance{},
		procRules: map[string]starterProcRules{},
	}
}

// strip 剔除单行任务快照中的 h 键值（原地修改 vars，调用方持有独立解析的 map）。
func (p *starterHiddenStripper) strip(task *model.WfTask, vars map[string]interface{}) map[string]interface{} {
	if len(vars) == 0 || p.userID == "" || task == nil ||
		task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return vars
	}
	instance := p.instanceOf(*task.ProcessInstanceID)
	if !starterViewRestrictedFor(p.ctx, p.svc.taskDAO, instance, p.userID) {
		return vars
	}
	entry, ok := p.procRules[instance.ProcessID]
	if !ok {
		entry.rules, entry.loaded = starterHiddenRulesForInstance(p.ctx, p.svc.engine, instance.TenantID, instance.ProcessID)
		p.procRules[instance.ProcessID] = entry
	}
	if !entry.loaded {
		return vars
	}
	stripped, _ := stripHiddenKeysForStarter(vars, entry.rules)
	return stripped
}

// instanceOf 实例行定位：活表优先（运行中实例的历史任务回落行），归档表兜底；
// 两侧都查不到返回 nil（按不剔放行）。
func (p *starterHiddenStripper) instanceOf(instanceID string) *model.WfInstance {
	if instance, ok := p.instances[instanceID]; ok {
		return instance
	}
	var instance *model.WfInstance
	if p.svc.instanceDAO != nil {
		if row, err := p.svc.instanceDAO.Get(p.ctx, instanceID); err == nil {
			instance = row
		}
	}
	if instance == nil && p.svc.hiInstanceDAO != nil {
		if row, err := p.svc.hiInstanceDAO.Get(p.ctx, instanceID); err == nil {
			instance = row
		}
	}
	p.instances[instanceID] = instance
	return instance
}

// DeleteHistoricProcessInstance 删除历史流程实例（actor 租户非空时校验归属）。
func (s *HistoryServiceImpl) DeleteHistoricProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}

	// 归档记录归属校验后删除。物理清除的对象包含被运行时标为 deleted 的行，
	// 须读原始行。
	record, err := s.hiInstanceDAO.GetIncludingDeleted(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get historic process instance: %w", err)
	}
	if record == nil {
		return fmt.Errorf("%w: historic process instance", ErrNotFound)
	}
	if err := ensureTenantAccess(ctx, "historic process instance", record.TenantID); err != nil {
		return err
	}
	// 属主校验：归档删除与在办实例生命周期同口径（发起人/管理员/系统），
	// 防止同租户横向越权删除他人归档记录。
	if err := requireInstanceOwnerAuthorized(ctx, record); err != nil {
		return err
	}

	if err := s.hiInstanceDAO.Delete(ctx, processInstanceID); err != nil {
		return fmt.Errorf("failed to delete historic process instance: %w", err)
	}

	return nil
}

// DeleteHistoricTaskInstance 删除历史任务实例（actor 租户非空时校验归属）。
func (s *HistoryServiceImpl) DeleteHistoricTaskInstance(ctx context.Context, actor Actor, taskID string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	// 归档记录归属校验后删除
	record, err := s.hiTaskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get historic task instance: %w", err)
	}
	if record == nil {
		return fmt.Errorf("%w: historic task instance", ErrNotFound)
	}
	if err := ensureTenantAccess(ctx, "historic task instance", record.TenantID); err != nil {
		return err
	}
	// 办理人校验：归档任务删除与在办任务操作同口径（assignee/管理员/系统），
	// 防止同租户横向越权删除他人历史任务记录。
	if err := requireTaskOperatorAuthorized(ctx, record); err != nil {
		return err
	}

	if err := s.hiTaskDAO.Delete(ctx, taskID); err != nil {
		return fmt.Errorf("failed to delete historic task instance: %w", err)
	}

	return nil
}

// loadProcessDefs 按实例页批量加载流程定义（一次 IN 查询），消除逐行 Get 的 N+1。
func (s *HistoryServiceImpl) loadProcessDefs(ctx context.Context, instances []*model.WfInstance) (map[string]*model.WfProcess, error) {
	defs := make(map[string]*model.WfProcess)
	if s.processDAO == nil {
		return defs, nil
	}
	ids := make([]string, 0, len(instances))
	for _, inst := range instances {
		if inst != nil && inst.ProcessID != "" {
			if _, ok := defs[inst.ProcessID]; !ok {
				defs[inst.ProcessID] = nil // 占位去重
				ids = append(ids, inst.ProcessID)
			}
		}
	}
	if len(ids) == 0 {
		return defs, nil
	}
	list, err := s.processDAO.GetByIDs(ctx, ids)
	if err != nil {
		return defs, err
	}
	for _, p := range list {
		defs[p.ID] = p
	}
	return defs, nil
}

// convertToHistoricProcessInstance 转换为历史流程实例。
// defs 为批量预取的定义（可为 nil）；未命中时回退单行 Get（单实例查询路径）。
func (s *HistoryServiceImpl) convertToHistoricProcessInstance(ctx context.Context, instance *model.WfInstance, defs map[string]*model.WfProcess) *HistoricProcessInstance {
	// ProcessDefinitionKey / Version 必须从 wf_process 表查得 ——
	// wf_instance.process_id 是流程定义的主键，而非 key。
	// 查不到时回退 Key=ProcessID, Version=0。
	var (
		processKey string
		version    int
	)
	var proc *model.WfProcess
	if instance.ProcessID != "" {
		if defs != nil {
			proc = defs[instance.ProcessID]
		}
		if proc == nil && s.processDAO != nil {
			if p, perr := s.processDAO.Get(ctx, instance.ProcessID); perr == nil {
				proc = p
			}
		}
	}
	if proc != nil {
		processKey = proc.ProcessKey
		version = int(proc.Version)
	}
	if processKey == "" {
		// 退回行为：定义已被删除或查询失败时用 ProcessID 占位，避免前端展示空字符串。
		processKey = instance.ProcessID
	}

	historic := &HistoricProcessInstance{
		ID:                       instance.ID,
		ProcessDefinitionID:      instance.ProcessID,
		ProcessDefinitionKey:     processKey,
		ProcessDefinitionName:    instance.Name,
		ProcessDefinitionVersion: version,
		BusinessKey: func() string {
			if instance.BusinessKey != nil {
				return *instance.BusinessKey
			}
			return ""
		}(),
		StartTime: instance.CreatedAt,
		// StartUserID 是用户 ID 语义字段：优先取 instance.StartUserID（用户 ID），
		// 兜底 CreatedBy（通常与 StartUserID 相同）。
		StartUserID: func() string {
			if instance.StartUserID != "" {
				return instance.StartUserID
			}
			return instance.CreatedBy
		}(),
		StartActivityID:        "",
		SuperProcessInstanceID: "",
		DeleteReason:           "",
		TenantID:               instance.TenantID,
	}

	if instance.EndedAt != nil {
		historic.EndTime = instance.EndedAt
		duration := instance.EndedAt.Sub(instance.CreatedAt).Milliseconds()
		historic.DurationInMillis = &duration
	}

	return historic
}

// convertToHistoricTaskInstance 转换为历史任务实例
func (s *HistoryServiceImpl) convertToHistoricTaskInstance(task *model.WfTask) *HistoricTaskInstance {
	historic := &HistoricTaskInstance{
		ID:                  task.ID,
		ProcessDefinitionID: task.ProcessID,
		ProcessInstanceID: func() string {
			if task.ProcessInstanceID != nil {
				return *task.ProcessInstanceID
			}
			return ""
		}(),
		ExecutionID: "",
		Name:        task.Name,
		Description: func() string {
			if task.Description != nil {
				return *task.Description
			}
			return ""
		}(),
		DeleteReason: "",
		Owner: func() string {
			if task.Owner != nil {
				return *task.Owner
			}
			return ""
		}(),
		Assignee: func() string {
			if task.Assignee != nil {
				return *task.Assignee
			}
			return ""
		}(),
		StartTime:         task.CreatedAt,
		TaskDefinitionKey: task.TaskDefKey,
		FormKey: func() string {
			if task.FormKey != nil {
				return *task.FormKey
			}
			return ""
		}(),
		Priority: int(task.Priority),
		ParentTaskID: func() string {
			if task.ParentID != nil {
				return *task.ParentID
			}
			return ""
		}(),
		Category: "",
		TenantID: task.TenantID,
	}

	if task.EndedAt != nil {
		historic.EndTime = task.EndedAt
		duration := task.EndedAt.Sub(task.CreatedAt).Milliseconds()
		historic.DurationInMillis = &duration
	}

	if task.ClaimedAt != nil {
		historic.ClaimTime = task.ClaimedAt
	}

	if task.DueDate != nil {
		historic.DueDate = task.DueDate
	}

	return historic
}
