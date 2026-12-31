package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/utils/dialect"
	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/rulego/rulego/utils/cast"
	"gorm.io/gorm"
)

var _ RuntimeServiceInternal = (*RuntimeServiceImpl)(nil)

// archiveBatchSize 归档任务批量写入 wf_hi_task 的每批条数（大会签实例免逐条往返）
const archiveBatchSize = 100

// RuntimeServiceImpl RuntimeService的实现
type RuntimeServiceImpl struct {
	BaseService
	workflowEngine  WorkflowEngine
	instanceDAO     InstanceStore
	hiInstanceDAO   HiInstanceStore
	processDAO      ProcessStore
	taskDAO         TaskStore
	taskCommentDAO  TaskCommentStore
	idGenerator     IDGenerator
	starterProvider RoutingContextProvider
	enginePool      types.RuleEnginePool
	// execGates ExecuteNext 的实例级可重入门闩表（instanceID -> *execGate）
	execGates sync.Map
	// enginePools 租户专属引擎池：tenantID -> types.RuleEnginePool（惰性创建）。
	// 引擎级租户隔离——每租户的链与别名(ruleChain.id)各自独立，杜绝跨租户别名撞。
	// 空 tenantID 回退到共享 enginePool（单租户部署）。
	enginePools sync.Map
	// processTenants 缓存 processID -> tenantID（不可变：processDef.ID 全局唯一、租户固定，无需失效）。
	// 让 GetExecution 在「缓存命中 + 池命中」时免 DB 查询（性能优化：避免每次续跑多查一次 processDef）。
	processTenants sync.Map
	// subProcessTargets 注册表：(tenantID|ruleChain.id) -> 子流程定义ID。
	// PreloadChain 时建立；subProcess 节点用 targetId(ruleChain.id) 经此解析到子 processDef 以启动子实例。
	subProcessTargets sync.Map
	// subProcessParentNodes 注册表：子实例ID -> 父流程的 subProcess 节点ID。
	// 子实例完成时据此恢复父流程（ExecuteNext 父实例到该节点 → 重跑 → 见子完成 → TellNext）。
	subProcessParentNodes sync.Map
	// enginePoolGen 定义失效代次：失效发生时递增；GetExecution 装载后核对代次，
	// 防止失效与装载交错把旧定义长期留在池里。
	enginePoolGenMu sync.Mutex
	enginePoolGen   uint64
	// enginePoolReloadLocks 每条链一把读写锁：对账持写锁重载，GetExecution 持读锁取池，
	// 避免对账窗口内命中旧引擎（同时不阻塞其他流程链的读取）。
	enginePoolReloadLocks sync.Map
}

// NewRuntimeService 创建RuntimeService实例
func NewRuntimeService(workflowEngine WorkflowEngine) RuntimeService {
	s := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAO(),
		hiInstanceDAO:  dao.NewHiInstanceDAO(),
		processDAO:     dao.NewProcessDAO(),
		taskDAO:        dao.NewTaskDAO(),
		taskCommentDAO: dao.NewTaskCommentDAO(),
		idGenerator:    workflowEngine.GetIDGenerator(),
		enginePool:     rulego.NewRuleGo(),
		workflowEngine: workflowEngine,
	}
	runtimeServiceRegistry.Store(s, struct{}{})
	return s
}

// NewRuntimeServiceWithQuery 创建带Query参数的RuntimeService实例
func NewRuntimeServiceWithQuery(query *query.Query, workflowEngine WorkflowEngine) RuntimeService {
	return NewRuntimeServiceWithStores(nil, query, workflowEngine)
}

// NewRuntimeServiceWithStores 创建RuntimeService实例，未注入的存储按 query 构造内置 DAO
func NewRuntimeServiceWithStores(stores *Stores, query *query.Query, workflowEngine WorkflowEngine) RuntimeService {
	s := &RuntimeServiceImpl{
		instanceDAO:    stores.instances(query),
		hiInstanceDAO:  stores.hiInstances(query),
		processDAO:     stores.processes(query),
		taskDAO:        stores.tasks(query),
		taskCommentDAO: stores.taskComments(query),
		idGenerator:    workflowEngine.GetIDGenerator(),
		enginePool:     rulego.NewRuleGo(),
		workflowEngine: workflowEngine,
	}
	runtimeServiceRegistry.Store(s, struct{}{})
	return s
}

// IsInstanceExecutable 判断实例是否处于可执行状态：运行表在且状态为
// active/suspended/draft。挂起可恢复仍算可执行——节点重试终态哨兵据此区分
// 「已终态不必再重试」与「挂起等恢复」；查无运行行=已终态归档，返回 false,nil。
func (s *RuntimeServiceImpl) IsInstanceExecutable(ctx context.Context, instanceID string) (bool, error) {
	if instanceID == "" {
		return false, fmt.Errorf("instanceID cannot be empty")
	}
	inst, err := s.instanceDAO.Get(ctx, instanceID)
	if err != nil {
		return false, err
	}
	if inst == nil {
		return false, nil
	}
	switch inst.Status {
	case string(enums.InstanceStatusActive),
		string(enums.InstanceStatusSuspended),
		string(enums.InstanceStatusDraft):
		return true, nil
	default:
		return false, nil
	}
}

// StartProcessInstanceByKey 根据流程定义Key启动流程实例
func (s *RuntimeServiceImpl) StartProcessInstanceByKey(ctx context.Context, actor Actor, processDefinitionKey, businessKey string, variables map[string]interface{}, opts ...StartOption) (string, error) {
	ctx = bindActor(ctx, actor)
	initiator := actor
	if processDefinitionKey == "" {
		return "", fmt.Errorf("process definition key cannot be empty")
	}

	// 获取最新版本的流程定义
	processDef, err := s.processDAO.GetLatestByKey(ctx, initiator.TenantID, processDefinitionKey)
	if err != nil {
		return "", fmt.Errorf("failed to get process definition: %w", err)
	}

	if processDef == nil {
		return "", fmt.Errorf("process definition not found: %s", processDefinitionKey)
	}

	return s.StartProcessInstanceByID(ctx, initiator, processDef.ID, businessKey, variables, opts...)
}

// StartProcessInstanceByID 根据流程定义ID启动流程实例
func (s *RuntimeServiceImpl) StartProcessInstanceByID(ctx context.Context, actor Actor, processDefinitionID, businessKey string, variables map[string]interface{}, opts ...StartOption) (string, error) {
	ctx = bindActor(ctx, actor)
	initiator := actor
	startOpts := applyStartOptions(opts)
	isDraft := startOpts.asDraft
	skipInitialDrive := startOpts.skipInitialDrive
	if processDefinitionID == "" {
		return "", fmt.Errorf("process definition ID cannot be empty")
	}

	// 验证流程定义存在
	processDef, err := s.processDAO.Get(ctx, processDefinitionID)
	if err != nil {
		return "", fmt.Errorf("failed to get process definition: %w", err)
	}

	if processDef == nil {
		return "", fmt.Errorf("process definition not found: %s", processDefinitionID)
	}

	// 检查租户权限
	if err := ensureTenantAccess(ctx, "process definition", processDef.TenantID); err != nil {
		return "", err
	}

	// 仅 active 可发起新实例；停用/草稿定义的存量实例继续办理不经此处。
	// subProcess 子实例走 startInstanceCore 直调，不受此限制。
	if processDef.Status != string(enums.ProcessStatusActive) {
		return "", fmt.Errorf("process definition %s is %s and cannot start new instances: %w",
			processDef.ProcessKey, processDef.Status, ErrValidation)
	}

	// 子流程只能由其他流程的 subProcess 节点触发，独立发起入口统一在此拦截
	// （内部子实例走 StartSubProcessInstance → startInstanceCore，不经过这里）。
	if err := s.checkStandaloneSubProcessStart(ctx, processDef); err != nil {
		return "", err
	}

	// 发起人范围强校验（流程级 additionalInfo.starterScope；未配置=全员可发起）
	if err := s.checkStarterScope(ctx, processDef, initiator, variables); err != nil {
		return "", err
	}

	// businessKey 占用预检：活表精确等值扫全状态（draft/active/suspended 均占用
	// 唯一索引）。命中返回结构化冲突错误（携带占用者实例 ID/流程定义 ID），
	// 消费方对同流程定义重试幂等返回既有实例、跨流程定义返回 409。
	// 活表未占用时再查历史表终态宽限窗口（默认 24h，可配 0 关闭）：窗口内的
	// 同 key 归档实例同样按冲突处理，外部延迟重试仍幂等命中原单；窗口外终态
	// 即释放，key 可复用开新单。
	if businessKey != "" {
		existing, err := s.instanceDAO.GetActiveByBusinessKey(ctx, initiator.TenantID, businessKey)
		if err != nil {
			return "", fmt.Errorf("failed to check existing instances: %w", err)
		}
		if existing != nil {
			return "", &InstanceBusinessKeyConflictError{
				BusinessKey:     businessKey,
				ExistingID:      existing.ID,
				ExistingProcess: existing.ProcessID,
				ExistingStatus:  existing.Status,
			}
		}
		if grace := BusinessKeyTerminalGrace(); grace > 0 {
			recent, terr := s.hiInstanceDAO.GetRecentTerminalByBusinessKey(ctx, initiator.TenantID, businessKey, time.Now().Add(-grace))
			if terr != nil {
				// 宽限预检失败不阻断发起（活表唯一约束仍兜底并发），只告警
				logrus.WithError(terr).WithField("businessKey", businessKey).
					Warn("failed to check recent terminal instances by business key")
			} else if recent != nil {
				return "", &InstanceBusinessKeyConflictError{
					BusinessKey:      businessKey,
					ExistingID:       recent.ID,
					ExistingProcess:  recent.ProcessID,
					ExistingStatus:   recent.Status,
					ExistingTerminal: true,
				}
			}
		}
	}

	var instanceID string
	var engine types.RuleEngine
	var msg types.RuleMsg
	if isDraft {
		instanceID, engine, msg, err = s.startInstanceCore(ctx, processDef, initiator, businessKey, variables, isDraft, "")
		if err != nil {
			return "", err
		}
	} else {
		instanceID = startOpts.instanceID
		if instanceID == "" {
			instanceID = s.idGenerator.GenerateInstanceID()
		}
		release, gerr := s.acquireDriveGates(ctx, instanceID)
		if gerr != nil {
			return "", fmt.Errorf("start process instance: %w", gerr)
		}
		defer release()
		instanceID, engine, msg, err = s.startInstanceCoreWithID(ctx, processDef, initiator, businessKey, variables, false, "", instanceID)
		if err != nil {
			return "", err
		}
	}
	if engine != nil && !skipInitialDrive {
		// 已持驱动门闩创建并驱动；复读不跟随请求取消，避免客户端断开导致跳过首驱。
		drive := true
		if inst, ierr := s.reloadInstanceForDrive(context.WithoutCancel(ctx), instanceID); ierr != nil {
			logrus.WithError(ierr).WithField("instanceId", instanceID).
				Warn("start drive state recheck failed; continue driving")
		} else if inst == nil || inst.Status != string(enums.InstanceStatusActive) {
			status := ""
			if inst != nil {
				status = inst.Status
			}
			logrus.WithField("instanceId", instanceID).WithField("status", status).
				Info("start drive skipped: instance is no longer active")
			drive = false
		}
		if drive {
			engine.OnMsg(msg, s.driveFailureLogger(ctx, instanceID, "start")) // 父实例同步驱动
		}
	}
	// 发起事件：非草稿实例启动后派发（草稿在激活时发 activated）
	if !isDraft && s.workflowEngine.GetTaskEventListener() != nil {
		DispatchTaskEvent(s.workflowEngine.GetTaskEventListener(), TaskEvent{
			Type:       TaskEventStarted,
			InstanceID: instanceID,
			ProcessID:  processDefinitionID,
			TenantID:   initiator.TenantID,
			FromUser:   initiator.UserID,
			Source:     EventSourceAPI,
			Timestamp:  time.Now(),
		}, ctx)
	}
	return instanceID, nil
}

// driveFailureLogger 链驱动的失败观测：OnMsg 的失败终态（空链、节点装载失败、
// TellFailure 等）原先行 onErrHandler 时回调全空、引擎内部日志也未接入，实例
// 卡 active 无任务且零日志（"发起静默不驱动"事故的观测黑洞）。所有驱动入口
// 统一挂本回调：err 非空即 Warn 落日志，并派发一条 MetricKindDriveError 样本，
// 让驱动失败可检索可告警。
func (s *RuntimeServiceImpl) driveFailureLogger(ctx context.Context, instanceID, entry string) types.RuleContextOption {
	ml := metricsListenerOf(s.workflowEngine)
	return types.WithOnEnd(func(rc types.RuleContext, msg types.RuleMsg, err error, relationType string) {
		if err == nil {
			return
		}
		// join 等挂起分支等到超时是并行流程的常态：挂起的分支由后续驱动续流，
		// 本次驱动到 join 为止是预期行为，不是驱动失败。只认 join 节点：其它节点
		// 以超时结束是真失败，照常告警
		if errors.Is(err, context.DeadlineExceeded) && rc != nil && rc.Self() != nil &&
			rc.Self().Type() == constants.NodeTypeJoin {
			logrus.WithFields(logrus.Fields{
				"instanceId": instanceID, "entry": entry, "relation": relationType,
			}).Debug("chain drive ended with join wait timeout; suspended branches resume in a later drive")
			return
		}
		emitMetric(ml, ctx, MetricEvent{
			Kind:       MetricKindDriveError,
			Name:       entry,
			InstanceID: instanceID,
			Relation:   relationType,
			Err:        err,
		})
		loggerOf(s.workflowEngine).WithError(err).WithFields(logrus.Fields{
			"instanceId": instanceID, "entry": entry, "relation": relationType,
		}).Warn("chain drive ended with error; instance may not have advanced")
	})
}

// reloadInstanceForDrive 拿齐驱动门闩后复读实例，用于发现等门闩期间被并发
// 终止/挂起/归档的实例，避免直接 OnMsg 继续执行节点副作用。
func (s *RuntimeServiceImpl) reloadInstanceForDrive(ctx context.Context, instanceID string) (*model.WfInstance, error) {
	inst, err := s.instanceDAO.Get(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	return inst, nil
}

// startInstanceCore 创建流程实例并装配引擎/消息，但【不驱动】（交调用方同步或异步 OnMsg）。
// buildInstanceEnvelope 实例驱动消息的公共元数据（tenant/instance/businessKey/
// owner/processID 五件套）。各驱动入口在此之上按路径增量补充 processKey、
// operator、task_id、delay 偏移等键；businessKey 缺省（nil）时不写入。
func buildInstanceEnvelope(inst *model.WfInstance) *types.Metadata {
	md := types.NewMetadata()
	md.PutValue(constants.KeyTenantID, inst.TenantID)
	md.PutValue(constants.KeyInstanceID, inst.ID)
	if inst.BusinessKey != nil {
		md.PutValue(constants.KeyBusinessKey, *inst.BusinessKey)
	}
	md.PutValue(constants.KeyOwner, inst.CreatedBy)
	md.PutValue(constants.KeyProcessID, inst.ProcessID)
	return md
}

// resolveDriveVariables 取实例驱动消息的变量载荷：任务变量（非空）优先，
// 回退实例变量，两者皆缺用空 JSON。任务级覆盖发生在加签/会签等局部写回场景；
// 无任务上下文的恢复路径传 nil。_starter 一律以实例变量里发起时写入的那份为准：
// 有就覆盖回任务载荷，没有就剥掉，调用方预埋的同名字段不参与路由。
func resolveDriveVariables(taskVars, instVars *string) string {
	// 两侧 JSON 都搜不到 _starter 时跳过解析，常规流程不多花开销
	hasMarker := (taskVars != nil && strings.Contains(*taskVars, constants.VarsStarter)) ||
		(instVars != nil && strings.Contains(*instVars, constants.VarsStarter))
	if !hasMarker {
		if taskVars != nil && *taskVars != "" {
			return *taskVars
		}
		if instVars != nil && *instVars != "" {
			return *instVars
		}
		return "{}"
	}

	payload := "{}"
	if instVars != nil && *instVars != "" {
		payload = *instVars
	}
	if taskVars != nil && *taskVars != "" {
		payload = *taskVars
	}

	var trusted json.RawMessage
	var hasTrusted bool
	if instVars != nil && *instVars != "" {
		var instanceData map[string]json.RawMessage
		if json.Unmarshal([]byte(*instVars), &instanceData) == nil {
			trusted, hasTrusted = instanceData[constants.VarsStarter]
		}
	}
	var data map[string]json.RawMessage
	if json.Unmarshal([]byte(payload), &data) != nil {
		return payload
	}
	_, payloadHasStarter := data[constants.VarsStarter]
	if !hasTrusted && !payloadHasStarter {
		return payload
	}
	if hasTrusted {
		data[constants.VarsStarter] = trusted
	} else {
		delete(data, constants.VarsStarter)
	}
	out, err := json.Marshal(data)
	if err != nil {
		return payload
	}
	return string(out)
}

// 契约：父实例由调用方同步 OnMsg 驱动；subProcess 子实例必须异步驱动，
// 否则子流程同步完成会重入父流程的 OnMsg。
// parentInstanceID 非空时标记为 subProcess 子实例（child.ParentID，创建时写入，先于驱动）。
// 返回 engine=nil 表示草稿（无需驱动）。
func (s *RuntimeServiceImpl) startInstanceCore(ctx context.Context, processDef *model.WfProcess, initiator Actor, businessKey string, variables map[string]interface{}, isDraft bool, parentInstanceID string) (string, types.RuleEngine, types.RuleMsg, error) {
	return s.startInstanceCoreWithID(ctx, processDef, initiator, businessKey, variables, isDraft, parentInstanceID, s.idGenerator.GenerateInstanceID())
}

func (s *RuntimeServiceImpl) startInstanceCoreWithID(ctx context.Context, processDef *model.WfProcess, initiator Actor, businessKey string, variables map[string]interface{}, isDraft bool, parentInstanceID string, instanceID string) (string, types.RuleEngine, types.RuleMsg, error) {
	instance, engine, msg, err := s.prepareInstanceStart(ctx, processDef, initiator, businessKey, variables, isDraft, parentInstanceID, instanceID)
	if err != nil {
		return "", nil, types.RuleMsg{}, err
	}

	// 保存流程实例
	if err := s.instanceDAO.Create(ctx, instance); err != nil {
		bk := ""
		if instance.BusinessKey != nil {
			bk = *instance.BusinessKey
		}
		// 唯一约束兜底：并发同 businessKey 双发起时预检会双双通过，靠数据库
		// 唯一索引拦下后到者；回查占用者回填 ExistingID/ExistingProcess，
		// 与预检路径同构（回查失败退化为不带占用者的冲突错误）。
		if dialect.IsUniqueViolation(err) {
			if existing, qerr := s.instanceDAO.GetActiveByBusinessKey(ctx, processDef.TenantID, bk); qerr == nil && existing != nil {
				return "", nil, types.RuleMsg{}, &InstanceBusinessKeyConflictError{
					BusinessKey:     bk,
					ExistingID:      existing.ID,
					ExistingProcess: existing.ProcessID,
				}
			}
			return "", nil, types.RuleMsg{}, &InstanceBusinessKeyConflictError{BusinessKey: bk}
		}
		return "", nil, types.RuleMsg{}, fmt.Errorf("failed to create process instance: %w", err)
	}

	if isDraft {
		return instance.ID, nil, types.RuleMsg{}, nil
	}
	return instance.ID, engine, msg, nil // 不驱动，交调用方
}

// prepareInstanceStart 组装待创建的流程实例与首驱消息（不落库；调用方决定事务边界）。
func (s *RuntimeServiceImpl) prepareInstanceStart(ctx context.Context, processDef *model.WfProcess, initiator Actor, businessKey string, variables map[string]interface{}, isDraft bool, parentInstanceID string, instanceID string) (*model.WfInstance, types.RuleEngine, types.RuleMsg, error) {
	variables, err := s.prepareStartVariables(ctx, processDef, initiator, variables, isDraft, parentInstanceID)
	if err != nil {
		return nil, nil, types.RuleMsg{}, err
	}

	// 序列化变量（失败仅告警：实例仍可启动，变量为空）
	var variablesJSON string
	if len(variables) > 0 {
		data, err := json.Marshal(variables)
		if err != nil {
			logrus.WithError(err).Warn("failed to marshal instance variables; instance will start with empty variables")
		} else {
			variablesJSON = string(data)
		}
	}
	now := time.Now()
	instanceStatus := enums.InstanceStatusActive
	if isDraft {
		instanceStatus = enums.InstanceStatusDraft
	}
	if businessKey == "" {
		businessKey = s.idGenerator.GenerateBusinessKey()
	}
	// 创建流程实例
	// CreatedBy 必须存发起人用户 ID（wf_instance.created_by 列注释即"发起人用户ID"）：
	// 它是 KeyOwner 元数据的唯一来源，direct_manager / multi_level_manager /
	// initiator_self 等审批人类型经 IdentityService（按用户 ID 查 user_departments）
	// 解析；若存用户名，真实用户（用户名≠ID）下解析必空 → no assignees found for task。
	// 展示层（前端实例/审批列表）按用户 ID 批量查 realName。
	instance := &model.WfInstance{
		ID:          instanceID,
		TenantID:    processDef.TenantID,
		ProcessID:   processDef.ID,
		Name:        processDef.Name,
		BusinessKey: &businessKey,
		StartUserID: initiator.UserID,
		Status:      string(instanceStatus),
		CreatedBy:   initiator.UserID,
		CreatedAt:   now,
		UpdatedAt:   &now,
		UpdatedBy:   &initiator.UserName,
		Variables:   &variablesJSON,
		Priority:    constants.PriorityNormal,
	}
	if parentInstanceID != "" {
		instance.ParentID = &parentInstanceID
	}

	// 装配执行引擎（校验/编译流程定义）成功后落库，定义非法时不产生实例；草稿跳过装配。
	var (
		engine types.RuleEngine
		derr   error
	)
	if !isDraft {
		engine, derr = s.initExecution(processDef.TenantID, processDef.ID, processDef.DefinitionJSON)
		if derr != nil {
			return nil, nil, types.RuleMsg{}, derr
		}
	}
	if isDraft {
		return instance, nil, types.RuleMsg{}, nil
	}
	md := buildInstanceEnvelope(instance)
	md.PutValue(constants.KeyProcessKey, processDef.ProcessKey)
	msg := types.NewMsg(0, "wf", types.JSON, md, cast.ToString(variables))
	return instance, engine, msg, nil
}

// GetProcessInstance 根据ID获取流程实例
func (s *RuntimeServiceImpl) GetProcessInstance(ctx context.Context, actor Actor, processInstanceID string) (*model.WfInstance, error) {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty")
	}

	instance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		// 活表查不到时回退历史表；DB 故障不进回退，避免用历史查询掩盖基础设施错误
		instance, err = s.hiInstanceDAO.Get(ctx, processInstanceID)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}

	if instance == nil {
		return nil, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}

	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return nil, err
	}

	// 装配当前节点名（宿主直接序列化该字段，见 model.WfInstance.CurrentActivityName）
	s.decorateCurrentActivityNames(ctx, []*model.WfInstance{instance})

	return instance, nil
}

// DeleteProcessInstance 删除流程实例并归档到历史表。
// 实例已归档（活表无行）时改为把历史行标记 deleted——删除落在终态归档之后的
// 实例是合法操作，仅剩历史行可标，标记后已办/抄送不再带出。
func (s *RuntimeServiceImpl) DeleteProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}

	err := s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		// 1. 在事务内读取实例（已持锁）
		instance, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).First()
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
			}
			return fmt.Errorf("failed to get process instance: %w", err)
		}

		if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
			return err
		}
		if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
			return err
		}

		// 2. 草稿未进入流转，无历史可归档，直接物理删除
		if instance.Status == string(enums.InstanceStatusDraft) {
			if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).Delete(); err != nil {
				return fmt.Errorf("failed to delete draft instance: %w", err)
			}
			// 草稿创建可能已装载租户池，best-effort 驱逐
			s.evictStaleChain(ctx, tx, instance.TenantID, instance.ProcessID)
			return nil
		}

		// 2.5 级联终止/归档未结束的子流程实例：父实例删除后子实例失去父侧恢复入口，
		// 不级联会留下没人能驱动的孤儿实例。删除路径不发通知，忽略返回的终止事件。
		if _, err := s.terminateChildTreeInTx(ctx, tx, processInstanceID, reason, "流程实例被删除", nil); err != nil {
			return fmt.Errorf("failed to cascade terminate child instances: %w", err)
		}

		// 3. 终止活跃任务并归档所有任务到历史表
		tasks, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(processInstanceID)).Find()
		if err != nil {
			return fmt.Errorf("failed to get tasks for archiving: %w", err)
		}

		deleteTime := time.Now()
		hiTasks := make([]*model.WfHiTask, 0, len(tasks))
		for _, task := range tasks {
			if task.Status == string(enums.TaskStatusActive) ||
				task.Status == string(enums.TaskStatusPending) ||
				task.Status == string(enums.TaskStatusSuspended) {
				task.Status = string(enums.TaskStatusTerminated)
				task.EndedAt = &deleteTime
				endReason := "流程实例被删除"
				task.EndReason = &endReason
			}
			hiTasks = append(hiTasks, taskToHiTask(task))
		}
		if len(hiTasks) > 0 {
			if err := tx.WfHiTask.WithContext(ctx).CreateInBatches(hiTasks, archiveBatchSize); err != nil {
				return fmt.Errorf("failed to archive tasks to history: %w", err)
			}
		}

		// 4. 归档实例到历史表
		now := time.Now()
		hiInstance := instanceToHiInstance(instance)
		hiInstance.Status = string(enums.InstanceStatusDeleted)
		hiInstance.UpdatedAt = &now
		hiInstance.EndReason = &reason
		if err := tx.WfHiInstance.WithContext(ctx).Create(hiInstance); err != nil {
			return fmt.Errorf("failed to archive instance to history: %w", err)
		}

		// 5. 清理候选池 wf_task_assignee（避免孤儿，参照 TaskDAO.DeleteByProcessInstanceID）。
		// 清理失败随事务回滚：孤儿候选行没有补偿路径，warn-and-continue 会把
		// 已删任务/实例的候选行永久留在池里
		taskIDs := make([]string, 0, len(tasks))
		for _, t := range tasks {
			taskIDs = append(taskIDs, t.ID)
		}
		if len(taskIDs) > 0 {
			if _, err := tx.WfTaskAssignee.WithContext(ctx).Where(tx.WfTaskAssignee.TaskID.In(taskIDs...)).Delete(); err != nil {
				return fmt.Errorf("failed to clean wf_task_assignee: %w", err)
			}
		}

		// 6. 删除原始任务记录
		if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(processInstanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to delete tasks: %w", err)
		}

		// 7. 删除原始实例记录
		if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to delete instance: %w", err)
		}

		return nil
	})
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrInstanceNotFound) {
		return s.markArchivedInstanceDeleted(ctx, processInstanceID, reason)
	}
	return err
}

// markArchivedInstanceDeleted 把已归档实例的历史行标为 deleted。
func (s *RuntimeServiceImpl) markArchivedInstanceDeleted(ctx context.Context, processInstanceID, reason string) error {
	q := s.instanceDAO.Underlying()
	// 读原始行（含已标 deleted 的）：与 DeleteHistoricProcessInstance 同口径
	hi, err := dao.NewHiInstanceDAOWithQuery(q).GetIncludingDeleted(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get archived instance: %w", err)
	}
	if hi == nil {
		return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}
	if err := ensureTenantAccess(ctx, "process instance", hi.TenantID); err != nil {
		return err
	}
	// 归档删除与在办实例生命周期同口径（发起人/管理员/系统），
	// 防止同租户横向越权抹掉他人审批记录
	if err := requireInstanceOwnerAuthorized(ctx, hi); err != nil {
		return err
	}
	if _, err := q.WfHiInstance.WithContext(ctx).
		Where(q.WfHiInstance.ID.Eq(processInstanceID)).
		Where(q.WfHiInstance.Status.Neq(string(enums.InstanceStatusDeleted))).
		Updates(map[string]interface{}{
			"status":     string(enums.InstanceStatusDeleted),
			"end_reason": reason,
			"updated_at": time.Now(),
		}); err != nil {
		return fmt.Errorf("failed to mark archived instance deleted: %w", err)
	}
	return nil
}

// DeleteProcessInstances 批量删除流程实例
func (s *RuntimeServiceImpl) DeleteProcessInstances(ctx context.Context, actor Actor, processInstanceIDs []string, reason string) error {
	ctx = bindActor(ctx, actor)
	for _, instanceID := range processInstanceIDs {
		if err := s.DeleteProcessInstance(ctx, actor, instanceID, reason); err != nil {
			return err
		}
	}
	return nil
}

// checkStarterProcessAction 校验流程级发起人动作开关（挂起/终止等）：仅 API 入口
// 且调用人为实例发起人时受设计器开关约束，非发起人（含管理员）与内部级联放行。
// 实例读取失败交给原路径报错；流程定义解析失败 fail-closed。须在进入实例事务前调用。
func (s *RuntimeServiceImpl) checkStarterProcessAction(ctx context.Context, actor Actor, instanceID, actionKey string) error {
	if GetCallingMode(ctx) == CallingModeInternal || actor.UserID == "" {
		return nil
	}
	inst, err := s.GetProcessInstance(ctx, actor, instanceID)
	if err != nil || inst == nil {
		return nil
	}
	if inst.StartUserID != actor.UserID {
		return nil
	}
	var ap map[string]interface{}
	if spiFormPolicyMode(s.workflowEngine) {
		ap, err = policyProcessActionPermissionsSPI(ctx, s.workflowEngine, inst.ProcessID, actionKey)
	} else {
		ap, _, err = resolveProcessActionPermissions(ctx, s.workflowEngine, inst.ProcessID)
	}
	if err != nil {
		loggerOf(s.workflowEngine).WithError(err).WithFields(logrus.Fields{
			"process_id": inst.ProcessID,
			"tenantId":   inst.TenantID,
			"instanceId": inst.ID,
			"action":     actionKey,
		}).Warn("resolve process action permissions failed")
		return fmt.Errorf("cannot resolve action permissions for action %q: %w", actionKey, ErrPermissionDenied)
	}
	if designerDisabled(ap, actionKey) {
		return fmt.Errorf("action %q disabled by designer: %w", actionKey, ErrPermissionDenied)
	}
	return nil
}

// SuspendProcessInstance 挂起流程实例
func (s *RuntimeServiceImpl) SuspendProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	if err := s.checkStarterProcessAction(ctx, actor, processInstanceID, "suspend"); err != nil {
		return err
	}
	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		return s.suspendProcessInstanceInternal(ctx, scope, processInstanceID)
	})
}

func (s *RuntimeServiceImpl) suspendProcessInstanceInternal(ctx context.Context, scope *InstanceScope, processInstanceID string) error {
	instanceDAO := scope.Instances()
	taskDAO := scope.Tasks()

	instance, err := instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}

	// 幂等：已经是 Suspended
	if instance.Status == string(enums.InstanceStatusSuspended) {
		return nil
	}

	// 草稿不可挂起：挂起后再激活会跳过草稿激活闸（创建者校验、发起人范围重查、
	// 引擎首驱），实例以 Active 状态存在却从未创建过任何任务，成为无人可见的僵尸。
	// 草稿的生命周期动作是编辑、提交（激活）与删除。
	if instance.Status == string(enums.InstanceStatusDraft) {
		return fmt.Errorf("draft instance %s cannot be suspended; submit or delete it instead: %w",
			processInstanceID, ErrValidation)
	}

	if currentUser := GetUserFromCtx(ctx); currentUser != nil {
		if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
			return err
		}
		if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
			return err
		}
		instance.UpdatedBy = &currentUser.UserName
	} else {
		username := s.GetUsernameFromCtx(ctx)
		instance.UpdatedBy = &username
	}

	// 级联挂起所有活跃任务（使用 tx-scoped 查询）。
	// 级联失败整体回滚：实例置 Suspended 而任务仍可审批，且无补偿路径，
	// 不能按 assignee 清理那类可容忍的 best-effort 处理。
	tx := scope.Tx()
	q := tx.WfTask
	activeTasks, err := q.WithContext(ctx).
		Where(q.ProcessInstanceID.Eq(processInstanceID)).
		Where(q.Status.In(string(enums.TaskStatusActive), string(enums.TaskStatusPending))).
		Find()
	if err != nil {
		return fmt.Errorf("failed to get tasks for suspend cascade (instance %s): %w", processInstanceID, err)
	}
	suspendAt := time.Now()
	for _, task := range activeTasks {
		task.Status = string(enums.TaskStatusSuspended)
		task.UpdatedAt = &suspendAt
		if err := taskDAO.Update(ctx, task); err != nil {
			return fmt.Errorf("failed to suspend task %s (instance %s): %w", task.ID, processInstanceID, err)
		}
	}

	now := time.Now()
	instance.UpdatedAt = &now
	instance.Status = string(enums.InstanceStatusSuspended)
	if err := instanceDAO.Update(ctx, instance); err != nil {
		return err
	}

	// 挂起事件：AfterCommit 派发，回滚不产生幽灵事件
	if s.workflowEngine.GetTaskEventListener() != nil {
		fromUser := ""
		if u := GetUserFromCtx(ctx); u != nil {
			fromUser = u.UserID
		}
		var toUsers []string
		if instance.StartUserID != "" {
			toUsers = []string{instance.StartUserID}
		}
		suspendCtx := ctx
		evt := TaskEvent{
			Type:                TaskEventSuspended,
			InstanceID:          processInstanceID,
			ProcessID:           instance.ProcessID,
			ProcessName:         instance.Name,
			StartUserID:         instance.StartUserID,
			InstanceStatusAfter: string(enums.InstanceStatusSuspended),
			TenantID:            instance.TenantID,
			ToUsers:             toUsers,
			FromUser:            fromUser,
			Source:              EventSourceFromCtx(suspendCtx),
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, suspendCtx, evt); err != nil {
			return err
		}
	}
	return nil
}

// draftActivationPreflightKey 草稿激活事务外预计算快照的 context 键。
type draftActivationPreflightKey struct{}

// draftActivationPreflight 草稿激活在进入实例行锁事务前完成的策略/准备结果。
// 仅当锁内读到的实例/定义快照与预计算时一致才应用；不一致回退锁内原路径。
type draftActivationPreflight struct {
	processID             string
	definitionFingerprint string
	rawVariables          string
	starterScopeErr       error
	prepareErr            error
	finalVariablesJSON    string
}

func draftActivationFingerprint(p *model.WfProcess) string {
	if p == nil {
		return ""
	}
	return p.ID + "|" + p.Status + "|" + p.ProcessKey + "|" + p.DefinitionJSON
}

// withDraftActivationPreflight 在事务外预计算草稿激活的发起范围校验、变量归一/
// 过滤与组织路由快照组装：这些步骤可能经宿主 FormPolicy 查角色、FormSchemaResolver
// 查模板、RoutingContextProvider 查组织，若放在实例行锁事务内，在单写库/同表锁场景
// 有事务内逃逸自锁风险。返回 ctx 与是否命中预计算（非草稿/读取失败返回 false）。
func (s *RuntimeServiceImpl) withDraftActivationPreflight(ctx context.Context, processInstanceID string) (context.Context, bool) {
	if processInstanceID == "" || s.instanceDAO == nil || s.processDAO == nil {
		return ctx, false
	}
	instance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil || instance == nil || instance.Status != string(enums.InstanceStatusDraft) {
		return ctx, false
	}
	processDef, err := s.processDAO.Get(ctx, instance.ProcessID)
	if err != nil || processDef == nil {
		return ctx, false
	}
	rawVars := ""
	if instance.Variables != nil {
		rawVars = *instance.Variables
	}
	pre := &draftActivationPreflight{
		processID:             instance.ProcessID,
		definitionFingerprint: draftActivationFingerprint(processDef),
		rawVariables:          rawVars,
	}
	initiator := Actor{UserID: instance.StartUserID, TenantID: instance.TenantID}
	pre.starterScopeErr = s.checkStarterScope(ctx, processDef, initiator, parseTaskVariables(instance.Variables))
	finalJSON := rawVars
	if pre.starterScopeErr == nil {
		if draftVars, perr := ParseVariablesJSON(instance.Variables); perr == nil && len(draftVars) > 0 {
			tenantID := instance.TenantID
			if tenantID == "" {
				tenantID = processDef.TenantID
			}
			// 保留键注册表上线前保存的草稿可能夹带保留键，激活与发起同口径剥离
			draftVars, stripped := stripReservedStartVariables(draftVars, "", processDef.ProcessKey)
			prepared, changed, herr := prepareStartVariablesWithPolicy(ctx, s.workflowEngine, processDef,
				processDefRuleChain(processDef), tenantID, initiator, "start", draftVars, true, "")
			if herr != nil {
				pre.prepareErr = herr
			} else if changed || len(stripped) > 0 {
				if serialized, merr := json.Marshal(prepared); merr == nil {
					finalJSON = string(serialized)
				}
			}
		}
		if pre.prepareErr == nil && requiresStarterContext(processDef.DefinitionJSON) {
			variables, perr := ParseVariablesJSON(&finalJSON)
			if perr != nil {
				pre.prepareErr = fmt.Errorf("failed to parse draft variables for starter context: %w", perr)
			} else {
				variables, err = s.prepareStartVariables(ctx, processDef, initiator, variables, false, "")
				if err != nil {
					pre.prepareErr = err
				} else if serialized, merr := json.Marshal(variables); merr != nil {
					pre.prepareErr = fmt.Errorf("failed to serialize starter context: %w", merr)
				} else {
					finalJSON = string(serialized)
				}
			}
		}
	}
	pre.finalVariablesJSON = finalJSON
	return context.WithValue(ctx, draftActivationPreflightKey{}, pre), true
}

// ActivateProcessInstance 激活流程实例
//
// 草稿激活时启动 rulechain engine 这一步必须在事务外执行——engine.OnMsg 内部
// 回调 TaskService 创建任务时会各自进入 WithInstanceTx，若嵌套在同一事务会死锁。
// 草稿激活视为正式发起：按原创建者重查发起人范围，且仅创建者本人可激活。
func (s *RuntimeServiceImpl) ActivateProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}

	// 迁移前的状态要在持锁事务内读：并发唤醒时事务外预读会两次都读到挂起，补驱跑两遍
	var resumedFromSuspend bool

	// 持锁执行实例状态变更 + 级联任务激活
	var isDraft bool
	var draftInstance *model.WfInstance
	// 草稿激活：发起范围校验 / 数值归一 / 路由快照组装（可能经宿主策略查角色、
	// FormSchemaResolver 查模板、RoutingContextProvider 查组织）全部移到事务外
	// 预计算，锁内仅按快照一致性校验后应用；非草稿路径再走 schema 预热。
	preparedCtx, draftPrepared := s.withDraftActivationPreflight(ctx, processInstanceID)
	ctx = preparedCtx
	if !draftPrepared {
		// 事务外预热模板 schema（挂起恢复等路径的 SPI 策略输入命中缓存）
		ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, processInstanceID)
	}
	if err := s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		if before, berr := scope.Instances().Get(ctx, processInstanceID); berr == nil && before != nil {
			resumedFromSuspend = before.Status == string(enums.InstanceStatusSuspended)
		}
		inst, startedDraft, err := s.activateProcessInstanceInternal(ctx, scope, processInstanceID)
		if err != nil {
			return err
		}
		draftInstance = inst
		// 是否草稿激活由持锁事务内的实际状态迁移决定。不能在事务外用
		// `active && CurrentActivity==nil` 反推：首次激活提交后引擎 OnMsg 在事务外
		// 跑，CurrentActivity 要等 userTask 回调才落库，这个窗口里并发的第二个请求
		// 会命中同样的特征而被误判成草稿激活，二次驱动引擎。
		isDraft = startedDraft
		return nil
	}); err != nil {
		return err
	}

	if resumedFromSuspend && draftInstance != nil {
		s.resumeExpiredDelays(draftInstance)
		s.resumeCompletedSubprocesses(ctx, draftInstance)
	}

	// 草稿激活：在事务外启动引擎（engine.OnMsg 会通过 aspect 回调 TaskService，
	// 那些调用各自进入 WithInstanceTx）；驱动入口持双门闩（见 acquireDriveGates）
	if isDraft && draftInstance != nil {
		releaseGates, gerr := s.acquireDriveGates(ctx, draftInstance.ID)
		if gerr != nil {
			// 激活事务已提交，取闩失败时留给卡死巡检恢复，返回错误明确告知本次未完成首驱
			return fmt.Errorf("activate process instance: %w", gerr)
		}
		defer releaseGates()
		// 提交事务到拿到门闩之间可能被并发终止/挂起：复读确认仍为 Active 再驱动，
		// 并用最新实例行组装消息，避免带上激活前的旧快照；复读不跟随请求取消。
		if inst, ierr := s.reloadInstanceForDrive(context.WithoutCancel(ctx), draftInstance.ID); ierr != nil {
			logrus.WithError(ierr).WithField("instanceId", draftInstance.ID).
				Warn("draft activation state recheck failed; continue driving")
		} else if inst == nil || inst.Status != string(enums.InstanceStatusActive) {
			status := ""
			if inst != nil {
				status = inst.Status
			}
			logrus.WithField("instanceId", draftInstance.ID).WithField("status", status).
				Info("draft activation drive skipped: instance is no longer active")
			return nil
		} else {
			draftInstance = inst
		}

		processDef, err := s.processDAO.Get(ctx, draftInstance.ProcessID)
		if err != nil {
			return fmt.Errorf("failed to get process definition: %w", err)
		}
		if processDef == nil {
			return fmt.Errorf("%w: %s (draft instance %s)", ErrProcessDefinitionNotFound, draftInstance.ProcessID, draftInstance.ID)
		}
		engine, err := s.initExecution(processDef.TenantID, processDef.ID, processDef.DefinitionJSON)
		if err != nil {
			return err
		}
		md := buildInstanceEnvelope(draftInstance)
		md.PutValue(constants.KeyProcessKey, processDef.ProcessKey)

		var variablesStr string
		if draftInstance.Variables != nil {
			variablesStr = *draftInstance.Variables
		}
		msg := types.NewMsg(0, "wf", types.JSON, md, variablesStr)
		engine.OnMsg(msg, s.driveFailureLogger(ctx, draftInstance.ID, "activate-draft"))
	}
	return nil
}

// resumeExpiredDelays 挂起恢复后补上被停掉的延时续流。挂起挡不住进程内计时器，
// 延时在挂起期间到期的那一遍续流被 TaskCreator.After 停住，不会再自己来：到期时间
// 已过、任务行仍在计时的就是这种情况。未到期的原计时器还在，到点自然续流。救援
// 失败不重试，宿主超期巡检会接手。
func (s *RuntimeServiceImpl) resumeExpiredDelays(inst *model.WfInstance) {
	tasks, err := s.taskDAO.GetByProcessInstanceID(context.Background(), inst.ID)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", inst.ID).
			Warn("resume drive: query tasks failed; expired delays left to the rescue sweep")
		return
	}
	now := time.Now()
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.TaskTypeDelay || !isDelayTaskWaiting(t.Status) ||
			t.DueDate == nil || !t.DueDate.Before(now) {
			continue
		}
		// 与宿主巡检同一身份；不设宽限期，没有在途计时器需要让位
		if err := s.rescueDelayTask(context.Background(), SystemActor(), t.ID, 0); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instanceId": inst.ID, "taskId": t.ID,
			}).Warn("resume drive: rescue expired delay task failed; left to the rescue sweep")
		}
	}
}

// resumeCompletedSubprocesses 挂起恢复后补上被停住的子流程回传续流。父实例挂起
// 期间子实例完成/终止时，CompleteProcessInstance / resumeParentAfterChildTerminated
// 都会跳过续驱；卡死巡检接不住这一态——subProcess 节点自身的 Pending 任务行会把
// 实例挡在"无在途任务"条件之外，唤醒是唯一可靠的补跑时机。重入走与正常回传同一
// 入口 ExecuteNext，由 subProcess 节点 OnMsg 自行判定落点：子已完成→续流、子已
// 终止→走失败边、子仍在跑→原地挂起等待，语义都与未挂起路径一致。救援失败不重试，
// 管理员 /re-drive 兜底。
func (s *RuntimeServiceImpl) resumeCompletedSubprocesses(ctx context.Context, inst *model.WfInstance) {
	// 查询与续驱都不得跟随请求 ctx：Activate 事务提交后客户端断开/超时会让
	// GetByProcessInstanceID 或 ExecuteNext 随 ctx 取消，父实例停在 subProcess
	// 节点且卡死巡检接不住。与 resumeExpiredDelays 的 context.Background() 同口径
	// （WithoutCancel 保留 ctx 值、丢弃取消与 deadline）。
	ctx = context.WithoutCancel(ctx)
	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, inst.ID)
	if err != nil {
		logrus.WithError(err).WithField("instanceId", inst.ID).
			Warn("resume drive: query tasks failed; subProcess re-entry left to manual re-drive")
		return
	}
	for _, t := range tasks {
		if t == nil || t.TaskType != constants.NodeTypeSubProcess || !isDelayTaskWaiting(t.Status) {
			continue
		}
		if err := s.ExecuteNext(ctx, inst.ID, t.TaskDefKey, nil); err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instanceId": inst.ID, "nodeId": t.TaskDefKey,
			}).Warn("resume drive: subProcess re-entry failed; left to manual re-drive")
		}
	}
}

// activateProcessInstanceInternal 在已持锁事务内更新实例状态 + 级联激活任务。
// 返回更新后的 instance，以及本次调用是否真正把 draft 翻成了 active
// （startedDraft=true 时调用方负责在事务外启动引擎）。幂等返回与挂起恢复
// 都是 false：只有实际发生 draft→active 迁移的那一次才驱动引擎。
func (s *RuntimeServiceImpl) activateProcessInstanceInternal(ctx context.Context, scope *InstanceScope, processInstanceID string) (*model.WfInstance, bool, error) {
	instanceDAO := scope.Instances()
	taskDAO := scope.Tasks()

	instance, err := instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return nil, false, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return nil, false, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}

	// 幂等：已经是 Active（非 draft）。租户校验前置，避免跨租户探测实例是否已激活。
	if instance.Status == string(enums.InstanceStatusActive) {
		if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
			return nil, false, err
		}
		return instance, false, nil
	}

	// 租户校验先于草稿闸：跨租户一律按租户错误拒绝，不进入创建者/范围判断
	// （两类都是 ErrPermissionDenied，但错误信息不应泄露草稿归属细节）。
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return nil, false, err
	}

	// 草稿激活 = 正式发起：范围可能在草稿创建后收紧，按原创建者重查一次
	// 发起人范围；且仅创建者本人可激活（系统身份不冒充创建者，跳过此限，见
	// IsSystemActor；挂起恢复不进此分支，仍允许他人操作）。StartUserID 为空的
	// 存量草稿不 restrict 创建者，但范围校验照跑（空用户过不了 user/role 名单，
	// fail-closed）。
	if instance.Status == string(enums.InstanceStatusDraft) {
		if currentUser := GetUserFromCtx(ctx); currentUser != nil && !IsSystemActor(currentUser) &&
			instance.StartUserID != "" && currentUser.UserID != instance.StartUserID {
			return nil, false, fmt.Errorf("only the creator can activate draft instance %s: %w", processInstanceID, ErrPermissionDenied)
		}
		// 定义读取走 scope 连接：本函数运行在 WithInstanceTx 内，经全局连接读
		// 流程表属 tx 逃逸（单写库与外层事务互等）
		processDef, err := scope.Processes().Get(ctx, instance.ProcessID)
		if err != nil {
			return nil, false, fmt.Errorf("failed to get process definition for draft activation: %w", err)
		}
		// 定义已删的孤儿草稿：明确报错，不得静默跳过范围校验放行激活
		if processDef == nil {
			return nil, false, fmt.Errorf("%w: %s (draft instance %s)", ErrProcessDefinitionNotFound, instance.ProcessID, processInstanceID)
		}
		// 草稿激活等同正式发起：活跃定义可发起；草稿绑定旧版本后流程发布新版本
		// 使旧版本置为 retired（同 key 存在更高版本的 active 定义）时，旧版本草稿
		// 仍可激活并运行绑定版本，不随发版失效。手动停用/下线（无更新 active 版本）
		// 仍拒绝，避免借草稿绕过状态校验。
		canActivate := processDef.Status == string(enums.ProcessStatusActive)
		if !canActivate && processDef.Status == string(enums.ProcessStatusRetired) {
			activeDef, aerr := scope.Processes().GetActiveByKey(ctx, processDef.TenantID, processDef.ProcessKey)
			if aerr != nil && !errors.Is(aerr, gorm.ErrRecordNotFound) {
				return nil, false, fmt.Errorf("failed to check active process definition for draft activation: %w", aerr)
			}
			if aerr == nil && activeDef != nil {
				// 同 tenant+key 存在 active 定义即视为 retired 旧版本已被新版本取代；
				// 不用版本号大小比较——管理员编辑 retired 行会使其 Version 升到 active 之上。
				canActivate = true
			}
		}
		if !canActivate {
			return nil, false, fmt.Errorf("process definition %s is %s and cannot start new instances: %w",
				processDef.ProcessKey, processDef.Status, ErrValidation)
		}
		initiator := Actor{UserID: instance.StartUserID, TenantID: instance.TenantID}
		rawVars := ""
		if instance.Variables != nil {
			rawVars = *instance.Variables
		}
		preflight, preflightOK := ctx.Value(draftActivationPreflightKey{}).(*draftActivationPreflight)
		usePreflight := preflightOK && preflight != nil &&
			preflight.processID == instance.ProcessID && preflight.rawVariables == rawVars &&
			preflight.definitionFingerprint == draftActivationFingerprint(processDef)
		if usePreflight {
			if preflight.starterScopeErr != nil {
				return nil, false, preflight.starterScopeErr
			}
			if preflight.prepareErr != nil {
				return nil, false, preflight.prepareErr
			}
			if preflight.finalVariablesJSON != rawVars {
				variablesJSON := preflight.finalVariablesJSON
				instance.Variables = &variablesJSON
			}
		} else {
			if err := s.checkStarterScope(ctx, processDef, initiator, parseTaskVariables(instance.Variables)); err != nil {
				return nil, false, err
			}
			// 草稿保存的是发起时的原样变量：激活即正式发起，先按当前定义的表单 schema
			// 做数值归一（见 normalizeNumericFormVars），并剔除发起人节点表 r/h 字段
			// （发起阶段不可写），组织路由快照在其上按需注入。只在确有键被改动时
			// 才改写草稿变量，其余情况保持原 JSON 不变；变量解析失败不阻断激活
			// （草稿激活的既有行为原样保留）。spi 模式下归一/剔除由宿主 FormPolicy 接管。
			if draftVars, perr := ParseVariablesJSON(instance.Variables); perr == nil && len(draftVars) > 0 {
				tenantID := instance.TenantID
				if tenantID == "" {
					tenantID = processDef.TenantID
				}
				// 保留键注册表上线前保存的草稿可能夹带保留键，激活与发起同口径剥离
				draftVars, stripped := stripReservedStartVariables(draftVars, "", processDef.ProcessKey)
				prepared, changed, herr := prepareStartVariablesWithPolicy(ctx, s.workflowEngine, processDef,
					processDefRuleChain(processDef), tenantID, initiator, "start", draftVars, true, "")
				if herr != nil {
					return nil, false, herr
				}
				if changed || len(stripped) > 0 {
					if serialized, merr := json.Marshal(prepared); merr == nil {
						variablesJSON := string(serialized)
						instance.Variables = &variablesJSON
					}
				}
			}
			if requiresStarterContext(processDef.DefinitionJSON) {
				variables, err := ParseVariablesJSON(instance.Variables)
				if err != nil {
					return nil, false, fmt.Errorf("failed to parse draft variables for starter context: %w", err)
				}
				variables, err = s.prepareStartVariables(ctx, processDef, initiator, variables, false, "")
				if err != nil {
					return nil, false, err
				}
				serialized, err := json.Marshal(variables)
				if err != nil {
					return nil, false, fmt.Errorf("failed to serialize starter context: %w", err)
				}
				variablesJSON := string(serialized)
				instance.Variables = &variablesJSON
			}
		}
	}

	// 挂起恢复（非草稿路径）要求实例属主/管理员，与终止/删除/重启同口径；
	// 草稿激活已在上面按创建者校验。挂起会让办理人丢掉待办入口，故属主校验不过
	// 时再放行持有该实例未收尾任务的办理人（唤醒继续审批），终止/删除不放宽。
	if instance.Status != string(enums.InstanceStatusDraft) {
		if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
			u := GetUserFromCtx(ctx)
			if u == nil || u.UserID == "" || !s.hasPendingTaskForAssignee(ctx, scope, processInstanceID, u.UserID) {
				return nil, false, err
			}
		}
	}

	if currentUser := GetUserFromCtx(ctx); currentUser != nil {
		instance.UpdatedBy = &currentUser.UserName
	} else {
		username := s.GetUsernameFromCtx(ctx)
		instance.UpdatedBy = &username
	}

	wasDraft := instance.Status == string(enums.InstanceStatusDraft)

	now := time.Now()
	instance.UpdatedAt = &now
	instance.Status = string(enums.InstanceStatusActive)
	if err := instanceDAO.Update(ctx, instance); err != nil {
		return nil, false, err
	}

	// 恢复事件：AfterCommit 派发，覆盖挂起恢复与草稿激活两种路径
	if s.workflowEngine.GetTaskEventListener() != nil {
		fromUser := ""
		if u := GetUserFromCtx(ctx); u != nil {
			fromUser = u.UserID
		}
		var toUsers []string
		if instance.StartUserID != "" {
			toUsers = []string{instance.StartUserID}
		}
		activateCtx := ctx
		evt := TaskEvent{
			Type:                TaskEventActivated,
			InstanceID:          processInstanceID,
			ProcessID:           instance.ProcessID,
			ProcessName:         instance.Name,
			StartUserID:         instance.StartUserID,
			InstanceStatusAfter: string(enums.InstanceStatusActive),
			TenantID:            instance.TenantID,
			ToUsers:             toUsers,
			FromUser:            fromUser,
			Source:              EventSourceFromCtx(activateCtx),
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, activateCtx, evt); err != nil {
			return nil, false, err
		}
	}

	if !wasDraft {
		// 级联恢复失败整体回滚，理由同挂起侧：无补偿路径。
		tx := scope.Tx()
		q := tx.WfTask
		suspendedTasks, err := q.WithContext(ctx).
			Where(q.ProcessInstanceID.Eq(processInstanceID)).
			Where(q.Status.Eq(string(enums.TaskStatusSuspended))).
			Find()
		if err != nil {
			return nil, false, fmt.Errorf("failed to get tasks for activate cascade (instance %s): %w", processInstanceID, err)
		}
		activateAt := time.Now()
		for _, task := range suspendedTasks {
			// 按挂起前语义恢复：有 assignee 的恢复为 active；无 assignee 的认领任务
			// 恢复为 pending。等待节点的行没有办理人，但建行即在途，按 active 恢复
			hasAssignee := task.Assignee != nil && *task.Assignee != ""
			if hasAssignee || task.TaskType == constants.TaskTypeWaitTask {
				task.Status = string(enums.TaskStatusActive)
			} else {
				task.Status = string(enums.TaskStatusPending)
			}
			task.UpdatedAt = &activateAt
			if err := taskDAO.Update(ctx, task); err != nil {
				return nil, false, fmt.Errorf("failed to activate task %s (instance %s): %w", task.ID, processInstanceID, err)
			}
		}
	}

	// wasDraft 时由调用方在事务外启动引擎，此处统一返回
	return instance, wasDraft, nil
}

// hasPendingTaskForAssignee 判断实例上是否有指派给该用户的未收尾任务。
// 挂起会把任务级联置为 suspended，故按非终态判定；查询失败按无任务处理。
func (s *RuntimeServiceImpl) hasPendingTaskForAssignee(ctx context.Context, scope *InstanceScope, processInstanceID, userID string) bool {
	if userID == "" {
		return false
	}
	q := scope.Tx().WfTask
	rows, err := q.WithContext(ctx).
		Where(q.ProcessInstanceID.Eq(processInstanceID)).
		Where(q.Status.NotIn(
			string(enums.TaskStatusCompleted),
			string(enums.TaskStatusReturned),
			string(enums.TaskStatusWithdrawn),
			string(enums.TaskStatusTerminated),
		)).
		Where(q.Assignee.Eq(userID)).
		Find()
	if err != nil {
		logrus.Warnf("wake assignee check failed for instance %s user %s: %v", processInstanceID, userID, err)
		return false
	}
	return len(rows) > 0
}

// GetProcessInstanceVariables 获取流程实例变量
func (s *RuntimeServiceImpl) GetProcessInstanceVariables(ctx context.Context, actor Actor, processInstanceID string) (map[string]interface{}, error) {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty")
	}

	instance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		// 流程终止/完成后实例归档到历史表 wf_hi_instance，活表查不到时回退历史表，
		// 与 GetProcessInstance 行为对齐——否则 terminated 实例查变量会 404/500。
		// DB 故障不进回退，避免用历史查询掩盖基础设施错误。
		instance, err = s.hiInstanceDAO.Get(ctx, processInstanceID)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}

	if instance == nil {
		return nil, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}

	// 检查权限：actor 租户非空时实例必须同租户；空租户视为系统视角，跳过校验
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return nil, err
	}

	vars, err := ParseVariablesJSON(instance.Variables)
	if err != nil {
		return nil, err
	}
	// 发起人且无在办审批任务：h 键值不随变量读接口透出（归档实例同口径）
	return s.stripStarterHiddenVariablesForRead(ctx, actor, instance, vars), nil
}

// stripStarterHiddenVariablesForRead 实例变量读出口的发起人剔值（口径同详情）：
// 发起人且无在办审批任务（自审豁免）时按发起人节点表剔除 h 键值（子表单按列）。
// vars 为本次请求独立解析的 map，可原地剔除。
func (s *RuntimeServiceImpl) stripStarterHiddenVariablesForRead(ctx context.Context, actor Actor, instance *model.WfInstance, vars map[string]interface{}) map[string]interface{} {
	if len(vars) == 0 || !starterViewRestrictedFor(ctx, s.taskDAO, instance, actor.UserID) {
		return vars
	}
	rules, loaded := starterHiddenRulesForInstance(ctx, s.workflowEngine, instance.TenantID, instance.ProcessID)
	if !loaded {
		return vars
	}
	stripped, _ := stripHiddenKeysForStarter(vars, rules)
	return stripped
}

// GetProcessInstanceVariable 获取指定流程实例变量
func (s *RuntimeServiceImpl) GetProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID, variableName string) (interface{}, error) {
	variables, err := s.GetProcessInstanceVariables(ctx, actor, processInstanceID)
	if err != nil {
		return nil, err
	}

	return variables[variableName], nil
}

// isReservedInstanceVariableKey 引擎托管的实例变量键：_recallCount、_childEndReason、
// _subProcessParentNode、_starterResubmit 由专用路径维护；ai_restart_*/ai_out_* 是
// AI 节点计数与结果缓存；任务级保留键（proxy_*/fallback_*/transfer_*/reassign_*/
// sign_added_by/_starter 等）不得经实例变量/发起变量流入任务快照。
// 变量写入口、发起变量、节点产出合并共用此集合。
func isReservedInstanceVariableKey(key string) bool {
	return constants.IsInstanceReservedVarKey(key)
}

// SetProcessInstanceVariables 批量设置流程实例变量。
// 读-合并-写必须在实例行锁事务内完成，否则并发写会用整 map 互相覆盖；
// 与单变量版 SetProcessInstanceVariable 同口径。
func (s *RuntimeServiceImpl) SetProcessInstanceVariables(ctx context.Context, actor Actor, processInstanceID string, variables map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	// 引擎保留键只对本次提交的键校验：既有变量集含保留键（如收回计数）属正常状态
	for k := range variables {
		if isReservedInstanceVariableKey(k) {
			return fmt.Errorf("variable %q is reserved by the engine: %w", k, ErrValidation)
		}
	}

	keys := make([]string, 0, len(variables))
	for k := range variables {
		keys = append(keys, k)
	}
	if err := s.authorizeInstanceVarWrite(ctx, processInstanceID, keys...); err != nil {
		return err
	}

	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		existingVars, err := s.getProcessInstanceVariablesInTx(ctx, tx, processInstanceID)
		if err != nil {
			return err
		}
		for k, v := range variables {
			existingVars[k] = v
		}
		return s.setProcessInstanceVariablesInTx(ctx, tx, processInstanceID, existingVars)
	})
}

// SetProcessInstanceVariable 设置指定流程实例变量
func (s *RuntimeServiceImpl) SetProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID, variableName string, value interface{}) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	if variableName == "" {
		return fmt.Errorf("variable name cannot be empty")
	}
	if isReservedInstanceVariableKey(variableName) {
		// ai_restart_/ai_out_ 由 AI 节点以内部调用模式写入，外部 API 一律拦截
		isAIInternalKey := strings.HasPrefix(variableName, constants.VarsAIRestartPrefix) ||
			strings.HasPrefix(variableName, constants.VarsAIOutputPrefix)
		if !(isAIInternalKey && GetCallingMode(ctx) == CallingModeInternal) {
			return fmt.Errorf("variable %q is reserved by the engine: %w", variableName, ErrValidation)
		}
	}
	if err := s.authorizeInstanceVarWrite(ctx, processInstanceID, variableName); err != nil {
		return err
	}
	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		variables, err := s.getProcessInstanceVariablesInTx(ctx, tx, processInstanceID)
		if err != nil {
			return err
		}
		variables[variableName] = value
		return s.setProcessInstanceVariablesInTx(ctx, tx, processInstanceID, variables)
	})
}

// RemoveProcessInstanceVariable 删除流程实例变量
func (s *RuntimeServiceImpl) RemoveProcessInstanceVariable(ctx context.Context, actor Actor, processInstanceID, variableName string) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	if variableName == "" {
		return fmt.Errorf("variable name cannot be empty")
	}
	// 删除与改写同口径拦截：删掉保留键同样会破坏引擎状态（清零收回计数）
	if isReservedInstanceVariableKey(variableName) {
		return fmt.Errorf("variable %q is reserved by the engine: %w", variableName, ErrValidation)
	}
	if err := s.authorizeInstanceVarWrite(ctx, processInstanceID, variableName); err != nil {
		return err
	}
	return s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		variables, err := s.getProcessInstanceVariablesInTx(ctx, tx, processInstanceID)
		if err != nil {
			return err
		}
		delete(variables, variableName)
		return s.setProcessInstanceVariablesInTx(ctx, tx, processInstanceID, variables)
	})
}

// getProcessInstanceVariablesInTx 读取实例变量（在调用方持锁事务内）。
func (s *RuntimeServiceImpl) getProcessInstanceVariablesInTx(ctx context.Context, tx *query.Query, processInstanceID string) (map[string]interface{}, error) {
	if processInstanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty")
	}
	instance, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).First()
	if err != nil {
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return nil, err
	}
	// 属主校验（锁内重读）：与入口处同口径，防并发窗口内越权写变量。
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return nil, err
	}
	return ParseVariablesJSON(instance.Variables)
}

// setProcessInstanceVariablesInTx 写入实例变量（在调用方持锁事务内）。
func (s *RuntimeServiceImpl) setProcessInstanceVariablesInTx(ctx context.Context, tx *query.Query, processInstanceID string, variables map[string]interface{}) error {
	variablesJSON, err := json.Marshal(variables)
	if err != nil {
		return fmt.Errorf("failed to marshal variables: %w", err)
	}
	variablesStr := string(variablesJSON)
	username := s.GetUsernameFromCtx(ctx)
	now := time.Now()
	if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).
		Updates(map[string]interface{}{
			tx.WfInstance.Variables.ColumnName().String(): variablesStr,
			tx.WfInstance.UpdatedBy.ColumnName().String(): username,
			tx.WfInstance.UpdatedAt.ColumnName().String(): &now,
		}); err != nil {
		return fmt.Errorf("failed to update instance variables: %w", err)
	}
	return nil
}

// RestartProcessInstance 重启流程实例，返回新实例 ID。
//
// 实现策略：基于原实例的 process_id + 初始 variables 创建一条全新的 WfInstance，
// 然后从 activityID 指定的节点（为空则从头）驱动引擎。
// 不会修改原实例。
//
// 限制：
//   - 新实例 businessKey 为原值追加 "-restart" 后缀；不会重新校验原实例的业务键唯一性
//     （StartProcessInstanceByID 会做），调用方需自行保证；
//   - 不会迁移原实例的运行时上下文（current_activity / 任务状态），新实例从 activityID 开始；
//   - 原 variables JSON 反序列化失败时新实例以空变量启动，不阻断重启流程。
func (s *RuntimeServiceImpl) RestartProcessInstance(ctx context.Context, actor Actor, processInstanceID, activityID string) (string, error) {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return "", fmt.Errorf("process instance ID cannot be empty")
	}
	// 防御性检查：DAO 未注入时显式失败，避免 nil 解引用 panic。
	if s.instanceDAO == nil || s.processDAO == nil {
		return "", fmt.Errorf("RuntimeService not initialized: instanceDAO/processDAO is nil; cannot restart process instance %s", processInstanceID)
	}

	original, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return "", fmt.Errorf("failed to get original process instance: %w", err)
	}
	if original == nil {
		return "", fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	}

	if err := ensureTenantAccess(ctx, "process instance", original.TenantID); err != nil {
		return "", err
	}
	if err := requireInstanceOwnerAuthorized(ctx, original); err != nil {
		return "", err
	}

	// 拿到原实例对应的流程定义（必须仍存在）
	processDef, err := s.processDAO.Get(ctx, original.ProcessID)
	if err != nil {
		return "", fmt.Errorf("failed to get process definition for restart: %w", err)
	}
	if processDef == nil {
		return "", fmt.Errorf("process definition not found: %s", original.ProcessID)
	}

	// 反序列化原实例 variables 作为新实例的初始变量；解析失败不阻断重启，
	// 以空变量启动新实例
	variables, _ := ParseVariablesJSON(original.Variables)
	if variables == nil {
		variables = map[string]interface{}{}
	}

	// 复用 StartProcessInstanceByID 的初始化路径。新 BusinessKey 加 -restart 后缀避免冲突。
	businessKey := ""
	if original.BusinessKey != nil && *original.BusinessKey != "" {
		businessKey = *original.BusinessKey + "-restart"
	}

	// CreatedBy 存发起人用户 ID（见 startInstanceCore 注释），重启沿用原发起人；
	// UserName 落新实例的 UpdatedBy，取执行重启的操作人（实例上未存原发起人用户名，
	// 不能把用户 ID 填进用户名字段）。
	initiator := Actor{
		UserID:   original.StartUserID,
		UserName: actor.UserName,
		TenantID: original.TenantID,
	}

	startOpts := []StartOption{}
	presetID := ""
	if activityID != "" {
		// 指定 activityID 时跳过起点首驱，只从目标节点驱动一次，避免起点任务/事件残留。
		// 预分配实例 ID 并全程持有驱动门闩，防止「已建实例但尚未首驱」的瞬间被巡检抢驱。
		presetID = s.idGenerator.GenerateInstanceID()
		release, gerr := s.acquireDriveGates(ctx, presetID)
		if gerr != nil {
			return "", fmt.Errorf("acquire restart drive gate: %w", gerr)
		}
		defer release()
		startOpts = append(startOpts, withInstanceID(presetID), WithSkipInitialDrive())
	}
	newInstanceID, err := s.StartProcessInstanceByID(ctx, initiator, processDef.ID, businessKey, variables, startOpts...)
	if err != nil {
		return "", fmt.Errorf("failed to start restarted process instance: %w", err)
	}

	// 指定 activityID 时从该节点驱动一次引擎；不指定则 StartProcessInstanceByID
	// 内部已经从头跑过，无需再触发。
	if activityID != "" {
		if err := s.ExecuteNext(WithInternalCallingMode(ctx), newInstanceID, activityID, variables); err != nil {
			// 新实例已落库但无任务，驱动失败时归档清理，避免留下 active 孤儿实例。
			reason := fmt.Sprintf("重启目标节点 %s 驱动失败，清理新建实例", activityID)
			if derr := s.DeleteProcessInstance(WithInternalCallingMode(ctx), SystemActor(), newInstanceID, reason); derr != nil {
				return "", fmt.Errorf("failed to advance restarted instance to activity %s: %w (cleanup new instance %s failed: %v)", activityID, err, newInstanceID, derr)
			}
			return "", fmt.Errorf("failed to advance restarted instance to activity %s: %w", activityID, err)
		}
	}

	return newInstanceID, nil
}

// CompleteProcessInstance 完成流程实例并自动归档到历史表
//
// 幂等性：对已经处于 Completed 状态的实例重复调用直接返回 nil（重试安全）；
// 其余非 active 状态返回 ErrValidation；实例不存在返回 ErrInstanceNotFound。
func (s *RuntimeServiceImpl) CompleteProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error {
	_, err := s.completeProcessInstanceInternal(ctx, actor, processInstanceID, reason)
	return err
}

// completeProcessInstanceInternal 完成实例并报告本次是否真正执行了完成归档；
// 已完成（幂等）返回 false，供 end 节点只在真正完成时触发 onCompleted。
func (s *RuntimeServiceImpl) completeProcessInstanceInternal(ctx context.Context, actor Actor, processInstanceID, reason string) (bool, error) {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return false, fmt.Errorf("process instance ID cannot be empty")
	}

	// 预读实例做租户/状态校验（廉价读）
	instance, err := s.GetProcessInstance(ctx, actor, processInstanceID)
	if err != nil {
		return false, fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return false, fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	}
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return false, err
	}
	// 属主/管理员校验与终止/挂起/删除等实例级操作同口径；end 节点内部完成走 CallingModeInternal 豁免。
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return false, err
	}
	// 幂等：实例已经是 Completed（用户重试场景），直接返回
	if instance.Status == string(enums.InstanceStatusCompleted) {
		return false, nil
	}
	if instance.Status != string(enums.InstanceStatusActive) {
		return false, fmt.Errorf("process instance is not in running status, current status: %s: %w", instance.Status, ErrValidation)
	}

	now := time.Now()
	duration := now.Sub(instance.CreatedAt).Milliseconds()

	// 归档任务集与权威实例行声明在事务外、事务内赋值：事务提交后 subProcess 子
	// 实例完成路径还要用它们汇总结果变量回传父实例。实例行必须用事务内重读的
	// updatedInstance——预读行不含孙进程并发回传的变量，拿它做基底会把孙结果
	// 丢出回传。
	var archivedInstance *model.WfInstance
	var archivedTasks []*model.WfTask
	if err := s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		tx := scope.Tx()
		// 锁内重读状态：预读与加锁之间实例可能被挂起，不复核会直接完成并归档。
		current, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).First()
		if err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
			}
			return fmt.Errorf("failed to reload process instance: %w", err)
		}
		if current.Status == string(enums.InstanceStatusCompleted) {
			return nil
		}
		if current.Status != string(enums.InstanceStatusActive) {
			return fmt.Errorf("process instance is not in running status, current status: %s: %w", current.Status, ErrValidation)
		}

		// 1. 更新实例状态为已完成
		if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).
			Updates(map[string]interface{}{
				tx.WfInstance.Status.ColumnName().String():    enums.InstanceStatusCompleted,
				tx.WfInstance.EndReason.ColumnName().String(): reason,
				tx.WfInstance.Duration.ColumnName().String():  duration,
				tx.WfInstance.EndedAt.ColumnName().String():   &now,
				tx.WfInstance.UpdatedAt.ColumnName().String(): &now,
			}); err != nil {
			return fmt.Errorf("failed to update instance status: %w", err)
		}

		// 2. 获取要归档的实例数据
		updatedInstance, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).First()
		if err != nil {
			return fmt.Errorf("failed to get instance for archiving: %w", err)
		}
		archivedInstance = updatedInstance

		// 3. 创建历史实例记录
		hiInstance := instanceToHiInstance(updatedInstance)
		hiInstance.EndReason = &reason

		if err := tx.WfHiInstance.WithContext(ctx).Create(hiInstance); err != nil {
			return fmt.Errorf("failed to create history instance: %w", err)
		}

		// 4. 获取该实例的所有任务
		tasks, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(processInstanceID)).Find()
		if err != nil {
			return fmt.Errorf("failed to get tasks for archiving: %w", err)
		}
		archivedTasks = tasks

		// 4.5 在途任务先作废再归档：原样归档会留下 active 无 end_reason 的历史行，
		// 已完成实例的时间轴会永久挂着「进行中」节点。终态任务保留原状；作废行把
		// 原 end_reason 跟在冒号后保留供审计追溯
		operator := ""
		if u := GetUserFromCtx(ctx); u != nil {
			operator = u.UserName
		}
		inflightStatuses := map[string]bool{
			string(enums.TaskStatusCreated):   true,
			string(enums.TaskStatusWaiting):   true,
			string(enums.TaskStatusPending):   true,
			string(enums.TaskStatusAssigned):  true,
			string(enums.TaskStatusActive):    true,
			string(enums.TaskStatusDelegated): true,
			string(enums.TaskStatusSuspended): true,
		}
		for _, t := range tasks {
			if t == nil || !inflightStatuses[t.Status] {
				continue
			}
			voided := constants.EndReasonPrefixForceCompleted
			if t.EndReason != nil && *t.EndReason != "" {
				voided += "：" + *t.EndReason
			}
			if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ID.Eq(t.ID)).Updates(map[string]interface{}{
				tx.WfTask.Status.ColumnName().String():    enums.TaskStatusTerminated,
				tx.WfTask.EndedAt.ColumnName().String():   &now,
				tx.WfTask.EndReason.ColumnName().String(): voided,
				tx.WfTask.UpdatedBy.ColumnName().String(): operator,
				tx.WfTask.UpdatedAt.ColumnName().String(): &now,
			}); err != nil {
				return fmt.Errorf("failed to void in-flight task %s: %w", t.ID, err)
			}
			t.Status = string(enums.TaskStatusTerminated)
			t.EndReason = &voided
			t.EndedAt = &now
			t.UpdatedBy = &operator
		}

		// 5. 归档所有任务到历史表（批量插入，大会签实例免逐条往返）
		hiTasks := make([]*model.WfHiTask, 0, len(tasks))
		for _, task := range tasks {
			hiTasks = append(hiTasks, taskToHiTask(task))
		}
		if len(hiTasks) > 0 {
			if err := tx.WfHiTask.WithContext(ctx).CreateInBatches(hiTasks, archiveBatchSize); err != nil {
				return fmt.Errorf("failed to archive tasks to history: %w", err)
			}
		}

		// 6. 清理候选池 wf_task_assignee（避免孤儿）
		taskIDs := make([]string, 0, len(tasks))
		for _, t := range tasks {
			taskIDs = append(taskIDs, t.ID)
		}
		if len(taskIDs) > 0 {
			if _, err := tx.WfTaskAssignee.WithContext(ctx).Where(tx.WfTaskAssignee.TaskID.In(taskIDs...)).Delete(); err != nil {
				logrus.Warnf("failed to clean wf_task_assignee: %v", err)
			}
		}

		// 7. 删除原始任务记录
		if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(processInstanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to delete original tasks: %w", err)
		}

		// 8. 删除原始实例记录
		if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).Delete(); err != nil {
			return fmt.Errorf("failed to delete original instance: %w", err)
		}

		// 触发完成事件（通知发起人）。AfterCommit 派发：监听器读到已提交状态，
		// 回滚不产生幽灵通知。
		if s.workflowEngine.GetTaskEventListener() != nil {
			toUsers := []string{}
			if updatedInstance.StartUserID != "" {
				toUsers = append(toUsers, updatedInstance.StartUserID)
			}
			if len(toUsers) > 0 {
				fromUser := ""
				if u := GetUserFromCtx(ctx); u != nil {
					fromUser = u.UserID
				}
				evt := TaskEvent{
					Type:                TaskEventCompleted,
					InstanceID:          processInstanceID,
					ProcessID:           updatedInstance.ProcessID,
					ProcessName:         updatedInstance.Name,
					StartUserID:         updatedInstance.StartUserID,
					InstanceStatusAfter: string(enums.InstanceStatusCompleted),
					TenantID:            updatedInstance.TenantID,
					ToUsers:             toUsers,
					FromUser:            fromUser,
					Source:              EventSourceFromCtx(ctx),
					Timestamp:           time.Now(),
				}
				if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
					return err
				}
			}
		}

		return nil
	}); err != nil {
		return false, err
	}
	if archivedInstance == nil {
		// 锁内发现实例已是 Completed：幂等返回，不触发父流程回传
		return false, nil
	}
	// subProcess 嵌套闭环：子实例完成 → 恢复父流程（重跑父的 subProcess 节点 → 见子已完成 → TellNext）
	if instance.ParentID != nil && *instance.ParentID != "" {
		// 父节点解析：进程内映射 → 子实例变量保留键（跨副本/重启后仍在）→ DB 重推导
		parentNodeID, ok := s.resolveSubProcessParentNode(ctx, instance.ID, archivedInstance)
		if ok {
			// 子→主结果回传：子实例最终业务变量合并回父实例（同名键子值覆盖，
			// 保留键剥离）。先落库再恢复——ExecuteNext 内部重读实例行，下游节点
			// 拿到的载荷即含子结果。回传失败只告警不阻断——回传是增强，父恢复是
			// 主契约。
			merged := collectChildOutputVariables(archivedInstance, archivedTasks)
			if len(merged) > 0 {
				// 成功回传顺带清掉父实例里残留的 _childEndReason：失败→重跑子流程
				// 后成功的循环里，不删会让下游条件读到陈旧失败原因
				if err := s.mergeVariablesIntoInstance(ctx, *instance.ParentID, merged, constants.VarsChildEndReason); err != nil {
					logrus.WithError(err).WithField("parentId", *instance.ParentID).
						Warn("merge subProcess output into parent variables failed")
				}
			}
			// variables 传 nil：ExecuteNext 的载荷口径是实例行变量（map 参数经
			// cast.ToString 恒为空串回落），合并值已先行落库，这里不需要也不能
			// 重复下传。
			if s.isInstanceSuspended(ctx, *instance.ParentID) {
				// 父实例挂起期间不续跑：唤醒由 ActivateProcessInstance 的
				// resumeCompletedSubprocesses 从本节点重入（卡死巡检被 subProcess
				// 节点自身的 Pending 任务行挡住，接不住这个态）
				logrus.WithFields(logrus.Fields{
					"instanceId": *instance.ParentID, "childId": instance.ID,
				}).Info("subProcess child completed while parent suspended; parent resumes on activation")
			} else if err := s.ExecuteNext(ctx, *instance.ParentID, parentNodeID, nil); err != nil {
				logrus.WithError(err).Warn("resume parent after subProcess child completed failed")
			}
		}
	}
	// 实例完成后 best-effort 驱逐：若其版本已无其它活实例且非最新版，清理租户池链（收内存）
	s.EvictStaleChain(ctx, instance.TenantID, instance.ProcessID)
	return true, nil
}

func (s *RuntimeServiceImpl) ExecuteNext(ctx context.Context, processInstanceID, startNodeId string, variables map[string]interface{}) error {
	return s.withDriveGate(ctx, processInstanceID, func(ctx context.Context) error {
		return s.executeNextLocked(ctx, processInstanceID, startNodeId, variables)
	})
}

// withDriveGate 实例驱动入口的互斥与存在性检查：本进程 execGate（可重入）+ 跨副本
// 分布式门闩，放行后执行 drive。
func (s *RuntimeServiceImpl) withDriveGate(ctx context.Context, processInstanceID string, drive func(ctx context.Context) error) error {
	ml := metricsListenerOf(s.workflowEngine)
	var gateStart time.Time
	if ml != nil {
		gateStart = time.Now()
	}
	release, reentrant := s.acquireExecGate(processInstanceID)
	defer release()
	if reentrant {
		emitExecGateWait(ml, ctx, processInstanceID, "reentrant", gateStart, nil)
	} else {
		// 跨副本互斥：execGate 只管本进程，副本间由 Locker 串行化（单机 LocalLock 无感）
		mode := "normal"
		var unlock func()
		var gerr error
		if strictDistGate(ctx) {
			// 救援类驱动（卡死重驱）严格取门闩：拿不到说明实例正被存活副本
			// 驱动，让位返回错误，不与在途驱动并发
			mode = "strict"
			unlock, gerr = s.tryAcquireDistExecGate(ctx, processInstanceID)
		} else {
			unlock, gerr = s.acquireDistExecGate(ctx, processInstanceID)
		}
		emitExecGateWait(ml, ctx, processInstanceID, mode, gateStart, gerr)
		if gerr != nil {
			return fmt.Errorf("ExecuteNext %s: %w", processInstanceID, gerr)
		}
		if unlock != nil {
			defer unlock()
		}
		// 等门闩期间实例可能已被先到的驱动完成（实例行已删除）：幂等返回 nil，
		// 让并发审批的尾随 ExecuteNext 安静退出而不是报 instance not found。
		// 同 goroutine 重入不重复查库（外层驱动刚查过状态）。
		// 注意 Get 对不存在的行返回 (nil, nil)，真实 DB 错误须向上抛，
		// 否则会把故障误判为"实例已完成"而静默吞掉。
		inst, err := s.instanceDAO.Get(ctx, processInstanceID)
		if err != nil {
			return err
		}
		if inst == nil {
			return nil
		}
	}
	return drive(ctx)
}

// forkJoinResumer 由 RuntimeServiceImpl 实现。TaskCreator 切面只持有引擎的内部
// 服务接口，经此断言拿到合流恢复入口。
type forkJoinResumer interface {
	resumeForkJoin(ctx context.Context, processInstanceID, processID, nodeID string) error
}

// resumeForkJoin 节点执行完成后的合流判定：节点在分支网关的分支体内、且全部分支
// 已了结时做 multi-node 恢复，否则什么都不做。节点的续流由它所在的驱动自己完成，
// 这里绝不能走单节点重入——会把延时、服务节点再跑一遍。
func (s *RuntimeServiceImpl) resumeForkJoin(ctx context.Context, processInstanceID, processID, nodeID string) error {
	if s.processDAO == nil || s.taskDAO == nil || processID == "" {
		return nil
	}
	// 先按流程拓扑筛：不在分支体内的节点（线性流程的绝大多数节点）到此为止，
	// 不占实例门闩
	graph, err := s.loadForkGraph(ctx, processID)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"instanceId": processInstanceID, "processId": processID,
		}).Warn("fork join resume: failed to load process definition")
		return nil
	}
	if graph.branchGatewayOf(nodeID) == "" {
		return nil
	}
	// 节点的后继正要在这个驱动里接着跑，等路径上最后一个节点跑完再判定
	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, processInstanceID)
	if err != nil {
		return err
	}
	if graph.hasUnexecutedSuccessor(nodeID, indexTasksByKey(tasks)) {
		return nil
	}
	return s.withDriveGate(ctx, processInstanceID, func(ctx context.Context) error {
		inst, err := s.instanceDAO.Get(ctx, processInstanceID)
		if err != nil {
			return err
		}
		if inst == nil || inst.Status != string(enums.InstanceStatusActive) {
			return nil
		}
		outcome, err := s.analyzeForkResume(ctx, inst, nodeID)
		if err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"instanceId": processInstanceID, "startNodeId": nodeID,
			}).Warn("fork join resume after node completion: unsupported fork topology")
			return nil
		}
		switch outcome.decision {
		case forkResumeMulti:
			s.driveForkRestore(ctx, inst, outcome, "fork-resume", nodeID)
		case forkResumeNatural:
			s.verifyNaturalJoin(processInstanceID, nodeID)
		}
		return nil
	})
}

func (s *RuntimeServiceImpl) executeNextLocked(ctx context.Context, processInstanceID, startNodeId string, variables map[string]interface{}) error {

	processInstance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return err
	}
	if processInstance == nil {
		return fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	}
	if processInstance.ProcessID == "" {
		return fmt.Errorf("process instance ProcessID is empty: %s", processInstanceID)
	}

	// 实例状态守卫：
	//   - API / 外部调用：Suspended / Terminated / Cancelled / Failed 都拒绝。
	//     Suspended 在外部调用时拒绝（先 Resume 再 ExecuteNext），避免在已挂起实例上推进。
	//   - 内部调用（CallingModeInternal，如 end-node aspect 完成 Completed 实例的尾任务清理）：
	//     仅拒绝 Terminated / Cancelled / Failed（终态）。允许 Completed 走尾任务收尾路径。
	//   - CallingModeUnknown：未标记调用模式，按内部调用规则处理（仍拒绝终态）。
	// Suspended 对内部调用必须放行：AI 节点拒绝退回发起人把 ExecuteNext 报错当作节点
	// 失败降级终止实例。挂起实例上不该发生的推进在驱动入口拦（延时续流见
	// TaskCreator.After，子流程回传见 CompleteProcessInstance），不在这道闸上收。
	callingMode := GetCallingMode(ctx)
	blockForAPI := callingMode == CallingModeAPI
	switch processInstance.Status {
	case string(enums.InstanceStatusTerminated),
		string(enums.InstanceStatusCancelled),
		string(enums.InstanceStatusFailed):
		return fmt.Errorf("cannot ExecuteNext on process instance in terminal status: %s", processInstance.Status)
	case string(enums.InstanceStatusSuspended):
		if blockForAPI {
			return fmt.Errorf("process instance is suspended, resume it before ExecuteNext")
		}
		// 内部调用 / 未标记模式：放行。
	case string(enums.InstanceStatusCompleted):
		// 允许 end-node aspect 推进尾任务清理，放行所有调用模式。
	case string(enums.InstanceStatusActive),
		string(enums.InstanceStatusDraft):
		// 正常路径，放行。
	default:
		// 未知状态值（数据脏值），按保守策略拒绝以暴露问题。
		return fmt.Errorf("process instance has unknown status: %s", processInstance.Status)
	}

	e, err := s.GetExecution(ctx, processInstance.ProcessID)
	if err != nil {
		return err
	}
	md := buildInstanceEnvelope(processInstance)
	// process_key 与启动路径的信封对齐（auditLog / aiAgent processInfo 上下文读它）。
	// BPM 流程的 ruleChain.id 即 processKey，从已加载的引擎定义取，零额外查询。
	if def := e.Definition(); def.RuleChain.ID != "" {
		md.PutValue(constants.KeyProcessKey, def.RuleChain.ID)
	}
	// 操作人随链元数据下传，供节点回调里的驳回等审批事件回读；
	// 系统驱动的内部救援不冒充操作人。
	if u := GetUserFromCtx(ctx); u != nil && u.UserID != "" && !IsSystemActor(u) {
		md.PutValue(constants.KeyOperator, u.UserID)
	}
	// 代审被代人同样随链元数据下传：驳回/终止级联在 rulego 节点里派发，
	// RuleContext 不携带调用链 ctx，事件只能从元数据回读被代人
	if ob := OnBehalfOfFromCtx(ctx); ob != "" {
		md.PutValue(constants.KeyOnBehalfOf, ob)
	}

	// 流程变量载荷:优先用调用方传入的 variables;为空(nil/空 map)时回退到实例存储的启动
	// 业务变量(instance.Variables)。return/jump 等路径传 nil,若直接用空串会让重新生成的任务
	// 丢失全部业务变量(msg.Data 空),审批人回退后看不到原始表单数据。
	var taskVars *string
	if len(variables) > 0 {
		raw := cast.ToString(variables)
		taskVars = &raw
	}
	dataPayload := resolveDriveVariables(taskVars, processInstance.Variables)
	msg := types.NewMsg(0, processInstanceID, types.JSON, md, dataPayload)

	// fork-join 拓扑：当 startNodeId 处于 fork → suspend node(s) → join 拓扑时，
	// 单节点重启会让 join 的 TellCollect 丢失 fork 父上下文，永远收不齐分支消息。
	// 因此改走 multi-node 恢复路径（与 RestoreProcessInstance 同一路径），
	// 让 processRestoreNodes 通过 LCA 自动重建 fork 父上下文。
	// 详见 docs/parallel-limitations.md。
	outcome, err := s.analyzeForkResume(ctx, processInstance, startNodeId)
	if err != nil {
		// 不支持的拓扑（嵌套 fork / 分支无暂停节点）：返回错误让上层暴露问题，
		// 不静默 fallback 到 broken 的单节点路径。
		logrus.WithError(err).
			WithField("instanceId", processInstanceID).
			WithField("startNodeId", startNodeId).
			Error("ExecuteNext: unsupported fork topology")
		return err
	}
	switch outcome.decision {
	case forkResumeMulti:
		s.driveForkRestore(ctx, processInstance, outcome, "fork-resume", startNodeId)
	case forkResumeNatural:
		// 各分支的消息都在引擎当前这轮驱动里，join 自己放行
		s.verifyNaturalJoin(processInstanceID, startNodeId)
	case forkResumeSkip:
		// 等最后一个兄弟 approve/resume 时由它的 ExecuteNext 触发 multi-node 恢复。
		// INFO 级别（不是 Debug）让运维能排查"为什么用户都 approve 了实例还在 active"。
		logrus.WithField("instanceId", processInstanceID).
			WithField("startNodeId", startNodeId).
			WithField("pendingBranches", outcome.pendingBranches).
			Info("ExecuteNext: fork-join detected but siblings not all completed; waiting for pending branches")
	default:
		e.OnMsg(msg, types.WithStartNode(startNodeId), s.driveFailureLogger(ctx, processInstanceID, "execute-next"))
	}
	return nil
}

// ForceResumeInstance 管理员手动触发 multi-node 恢复：全部分支已了结却没有任何触发源
// 再来判定时（最后一个分支的事件丢失、驱动所在进程中途退出），实例卡在 active，
// 由它把 join 重新执行一次。各分支必须已了结，仍有在途任务时返回
// ErrForceResumeActiveBranches；实例不在分支网关里或分支网关嵌套时返回
// ErrUnsupportedForkTopology；实例已是终态时返回错误。
func (s *RuntimeServiceImpl) ForceResumeInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActorAPI(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	inst, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("get process instance: %w", err)
	}
	if inst == nil {
		return fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	}
	// 租户隔离：与其他 RuntimeService 方法保持一致（参考 RestartProcessInstance、
	// TerminateProcessInstance）。ForceResume 是危险操作，绝不能跨租户触发。
	if err := ensureTenantAccess(ctx, "process instance", inst.TenantID); err != nil {
		return err
	}
	if err := requireInstanceOwnerAuthorized(ctx, inst); err != nil {
		return err
	}
	if enums.IsTerminalInstanceStatus(enums.InstanceStatus(inst.Status)) {
		return fmt.Errorf("process instance is in terminal status: %s", inst.Status)
	}

	// 与 RestoreProcessInstance 同一读-判-驱窗口，须与对端副本的驱动互斥
	releaseGates, gerr := s.acquireDriveGates(ctx, processInstanceID)
	if gerr != nil {
		return fmt.Errorf("force resume process instance: %w", gerr)
	}
	defer releaseGates()
	// 等门闩期间实例可能被终止/挂起：复读状态，只有 Active 允许强制恢复
	if fresh, ierr := s.reloadInstanceForDrive(ctx, processInstanceID); ierr != nil {
		return fmt.Errorf("reload process instance: %w", ierr)
	} else if fresh == nil {
		return fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, processInstanceID)
	} else if fresh.Status != string(enums.InstanceStatusActive) {
		if enums.IsTerminalInstanceStatus(enums.InstanceStatus(fresh.Status)) {
			return fmt.Errorf("process instance is in terminal status: %s", fresh.Status)
		}
		return fmt.Errorf("process instance is %s, only active instances can be force-resumed: %w", fresh.Status, ErrConflict)
	} else {
		inst = fresh
	}

	e, err := s.GetExecution(ctx, inst.ProcessID)
	if err != nil {
		return err
	}

	graph, err := s.loadForkGraph(ctx, inst.ProcessID)
	if err != nil {
		return fmt.Errorf("load fork graph: %w", err)
	}

	// 找实例的 current_activity 所在的 fork 子树，作为强制恢复的入口。
	// 如果 current_activity 为空（aspect 来不及更新），fallback 到所有 fork 节点。
	candidateForks := make([]string, 0)
	if inst.CurrentActivity != nil && *inst.CurrentActivity != "" {
		if fid := graph.findForkAncestor(*inst.CurrentActivity); fid != "" {
			candidateForks = append(candidateForks, fid)
		}
	}
	if len(candidateForks) == 0 {
		// fallback：扫所有分支网关节点（fork / inclusive）
		for id, t := range graph.nodeType {
			if isBranchingNode(t) {
				candidateForks = append(candidateForks, id)
			}
		}
		slices.Sort(candidateForks)
	}
	if len(candidateForks) == 0 {
		return fmt.Errorf("%w: no fork/inclusive gateway found in process %s", ErrUnsupportedForkTopology, inst.ProcessID)
	}

	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, inst.ID)
	if err != nil {
		return fmt.Errorf("load tasks: %w", err)
	}
	tasksByKey := indexTasksByKey(tasks)

	// 各分支执行过的任务必须全部了结。还有未了结的任务说明实例没有卡死（还有
	// 正常在途的审批），此时恢复会让节点重入后继续等那张票（userTask 见到在途
	// 任务即挂起），既没救活又多一轮驱动。返回 ErrForceResumeActiveBranches
	// 提示调用方先确认。
	var activeBranches []string
	for _, forkID := range candidateForks {
		if len(graph.children[forkID]) < 2 {
			continue
		}
		for _, root := range sortedKeys(graph.children[forkID]) {
			activeBranches = append(activeBranches,
				graph.unsettledNodesInBranch(root, tasksByKey, func(nodeId string, rows []*model.WfTask) bool {
					return s.nodeSettled(ctx, inst, graph, nodeId, rows)
				})...)
		}
	}
	if len(activeBranches) > 0 {
		return fmt.Errorf("%w: branches %v still have unsettled tasks; "+
			"ForceResume is for stuck instances where all branches are settled but the join never fires; "+
			"if there are still active tasks, approve/reject them normally instead",
			ErrForceResumeActiveBranches, activeBranches)
	}

	// 对每个候选 fork 构造 multi-node reqs：恢复入口与正常合流恢复同一套选法
	// （见 planBranchRestore），纯同步分支不驱动。
	for _, forkID := range candidateForks {
		siblings := graph.children[forkID]
		if len(siblings) < 2 {
			continue
		}
		if nested := graph.nestedBranchingNode(forkID); nested != "" {
			return fmt.Errorf("%w: nested fork %s detected under fork %s; "+
				"flatten the workflow or avoid fork inside fork branches", ErrUnsupportedForkTopology, nested, forkID)
		}
		reqs := make([]types.NodeRequest, 0, len(siblings))
		for _, root := range sortedKeys(siblings) {
			if req, ok := s.branchRestoreRequest(inst, graph, root, tasksByKey); ok {
				reqs = append(reqs, req)
			}
		}
		if len(reqs) == 0 {
			continue
		}

		variablesStr := resolveDriveVariables(nil, inst.Variables)
		md := buildInstanceEnvelope(inst)
		defaultMsg := types.NewMsg(0, "FORCE_RESUME", types.JSON, md, variablesStr)

		// 管理员救援不受已派发记录约束，但要登记：之后同一份状态上的自动触发跳过恢复
		s.claimForkRestore(ctx, inst.ID, forkID, forkBranchRows(graph, sortedKeys(siblings), tasksByKey))
		logrus.WithField("instanceId", processInstanceID).
			WithField("forkId", forkID).
			WithField("branches", len(reqs)).
			Warn("ForceResumeInstance: manually triggering multi-node restore")
		e.OnMsg(defaultMsg, types.WithRestoreNodes(reqs...), s.driveFailureLogger(ctx, processInstanceID, "force-resume"))
		return nil
	}

	return fmt.Errorf("%w: no resumable fork branch found in instance %s",
		ErrUnsupportedForkTopology, processInstanceID)
}

// RestoreProcessInstance 恢复流程实例（需显式 actor：租户校验后重建消息并重驱引擎）。
func (s *RuntimeServiceImpl) RestoreProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}

	// 1. 获取流程实例
	instance, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	}
	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return err
	}
	// 属主校验：恢复（重驱动全部在办/待触发任务）会重新执行节点副作用，
	// 与实例生命周期级变更同口径（发起人/管理员/系统），防止同租户横向越权重驱动他人实例。
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return err
	}

	// 恢复的读-判-驱窗口须与对端副本的驱动互斥，避免基于过期任务快照重复 restore
	releaseGates, gerr := s.acquireDriveGates(ctx, processInstanceID)
	if gerr != nil {
		return fmt.Errorf("restore process instance: %w", gerr)
	}
	defer releaseGates()
	// 等门闩期间实例可能被终止/挂起：复读确认仍为 Active 再继续
	if fresh, ierr := s.reloadInstanceForDrive(ctx, processInstanceID); ierr != nil {
		return fmt.Errorf("reload process instance: %w", ierr)
	} else if fresh == nil {
		return fmt.Errorf("%w: process instance", ErrInstanceNotFound)
	} else if fresh.Status != string(enums.InstanceStatusActive) {
		return fmt.Errorf("process instance is %s, only active instances can be restored: %w", fresh.Status, ErrConflict)
	} else {
		instance = fresh
	}

	// 2. 获取该实例的所有任务
	tasks, err := s.taskDAO.GetByProcessInstanceID(ctx, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get tasks: %w", err)
	}

	var nodeRequests []types.NodeRequest
	var hasActiveTask bool

	isWaiting := func(status string) bool {
		return status == string(enums.TaskStatusActive) || status == string(enums.TaskStatusPending)
	}
	// 同一分支网关下有多个节点要恢复时，恢复请求带上恢复驱动标记：各节点各自续流
	// 到 join，合流恢复切面对它们跳过 multi-node 恢复（那会把 join 之后的节点重复
	// 执行）。只有一个时不标记——它续流后 join 还缺兄弟分支的消息，要靠切面补一次
	// 合流恢复。
	graph, graphErr := s.loadForkGraph(ctx, instance.ProcessID)
	gatewayOf := func(task *model.WfTask) string {
		if graphErr != nil || !isWaiting(task.Status) {
			return ""
		}
		return graph.branchGatewayOf(task.TaskDefKey)
	}
	restoredInGateway := make(map[string]int)
	for _, task := range tasks {
		if gw := gatewayOf(task); gw != "" {
			restoredInGateway[gw]++
		}
	}

	for _, task := range tasks {
		// 只处理 Active 或 Pending 状态的任务
		if isWaiting(task.Status) {
			hasActiveTask = true

			// 准备消息
			var msg types.RuleMsg
			// 优先使用任务变量
			variablesStr := resolveDriveVariables(task.Variables, instance.Variables)

			// 构建元数据
			md := buildInstanceEnvelope(instance)
			// 注入已有 task_id：TaskCreator aspect 在 Before 阶段会检查此字段，
			// 已存在则跳过 CreateTask，避免重启恢复时产生重复 wf_task 记录。
			md.PutValue(constants.KeyTaskID, task.ID)
			if gw := gatewayOf(task); gw != "" && restoredInGateway[gw] > 1 {
				md.PutValue(constants.KeyForkResume, "1")
			}

			msg = types.NewMsg(0, "wf_restore", types.JSON, md, variablesStr)

			// delay 任务恢复时注入已等待的时长，避免重启后从头重新计时（见 KeyDelayOffsetMs）
			if task.TaskType == constants.TaskTypeDelay {
				offset := time.Since(task.CreatedAt).Milliseconds()
				msg.Metadata.PutValue(constants.KeyDelayOffsetMs, fmt.Sprintf("%d", offset))
			}

			// 添加恢复请求
			// 使用 ExecuteNodeWithMsg 确保每个节点使用自己的上下文（变量）
			nodeRequests = append(nodeRequests, restoreNodeRequest(task.TaskDefKey, msg))
		}
	}

	if !hasActiveTask {
		return fmt.Errorf("no active tasks found for instance: %s", processInstanceID)
	}

	// 3. 初始化引擎
	processDef, err := s.processDAO.Get(ctx, instance.ProcessID)
	if err != nil {
		return fmt.Errorf("failed to get process definition: %w", err)
	}
	if processDef == nil {
		return fmt.Errorf("%w: %s (instance %s)", ErrProcessDefinitionNotFound, instance.ProcessID, instance.ID)
	}
	engine, err := s.initExecution(processDef.TenantID, processDef.ID, processDef.DefinitionJSON)
	if err != nil {
		return err
	}

	// 4. 执行恢复
	if err := ctx.Err(); err != nil {
		return err
	}
	variablesStr := resolveDriveVariables(nil, instance.Variables)
	defaultMsg := types.NewMsg(0, "RESTORE_TRIGGER", types.JSON, nil, variablesStr)
	engine.OnMsg(defaultMsg, types.WithRestoreNodes(nodeRequests...), s.driveFailureLogger(ctx, instance.ID, "restore"))

	return nil
}

// RestoreAllProcessInstances 恢复所有活跃的流程实例（跨租户全量扫描，仅限系统身份
// 或工作流管理员调用：典型场景是宿主启动时的一致性恢复巡检）。
func (s *RuntimeServiceImpl) RestoreAllProcessInstances(ctx context.Context, actor Actor) error {
	if !isAdminOrSystem(&actor) {
		return fmt.Errorf("%w: restore all instances requires system actor or workflow admin", ErrPermissionDenied)
	}
	ctx = bindActor(ctx, actor)
	page := 1
	pageSize := 100
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		query := &dto.ProcessInstanceQueryDTO{
			PageRequest: dto.PageRequest{
				Status:   []string{string(enums.InstanceStatusActive)},
				Page:     page,
				PageSize: pageSize,
			},
		}
		instances, total, err := s.GetProcessInstanceList(ctx, actor, query)
		if err != nil {
			return err
		}
		for _, instance := range instances {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.RestoreProcessInstance(ctx, actor, instance.ID); err != nil {
				logrus.Warnf("failed to restore process instance %s: %v", instance.ID, err)
			}
		}
		if int64(page*pageSize) >= total {
			break
		}
		page++
	}
	return nil
}

// GetStuckProcessInstances 找出"active 但无任何未决任务"的卡死实例。
//
// 成因：审批事务已提交（任务 Completed）但 post-commit 的引擎推进失败
// （客户端断连/DB 瞬断等）——任务没了、实例还 active、无待办可操作。
// 本方法为对账巡检与管理端救援提供发现能力。
func (s *RuntimeServiceImpl) GetStuckProcessInstances(ctx context.Context, actor Actor) ([]*model.WfInstance, error) {
	ctx = bindActor(ctx, actor)
	tenantID, err := requireInspectionTenant(&actor)
	if err != nil {
		return nil, err
	}
	db := s.instanceDAO.Underlying().WfInstance.UnderlyingDB().WithContext(ctx)
	// 上限截断：一次 DB 抖动可批量制造卡死实例，无界查询会放大成内存/驱动风暴；
	// 巡检按轮次消化，单轮上限与逾期巡检同量级
	// suspended 任务也是有人托管的在途票：单任务挂起时实例仍 active，
	// 按"无 active/pending 任务"判卡死会重驱动节点、另建新任务行。
	q := db.Table("wf_instance as i").
		Select("i.*").
		Where("i.status = ?", string(enums.InstanceStatusActive)).
		Where("NOT EXISTS (SELECT 1 FROM wf_task t WHERE t.process_instance_id = i.id AND t.status IN (?, ?, ?))",
			string(enums.TaskStatusActive), string(enums.TaskStatusPending), string(enums.TaskStatusSuspended)).
		Limit(limitsOf(s.workflowEngine).StuckInstanceBatchLimit)
	if tenantID != "" {
		q = q.Where("i.tenant_id = ?", tenantID)
	}
	var list []*model.WfInstance
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	// raw SQL 无 Preload，这里统一补 Process 并装配当前节点名（宿主同口径序列化）
	s.decorateCurrentActivityNames(ctx, list)
	return list, nil
}

// expiredDelayGracePeriod 超期判定的宽限期：过线未满宽限期的任务可能仍由
// 在途计时器正常收尾，不视为计时器丢失。
const expiredDelayGracePeriod = 60 * time.Second

// stuckInstanceBatchLimit 卡死/超期巡检单轮拉取上限默认值（见 config.DefaultLimits）：
// 病态积压按轮次消化，防单次无界查询（含 variables 大列）自放大。
const stuckInstanceBatchLimit = 500

// GetExpiredDelayTasks 找出超期未完成的 delay 任务。
//
// delay 计时器活在驱动它的副本进程内，副本崩溃后任务行停在未终态；due_date
// 早于当前时间减宽限期即视为计时器丢失。引擎建的 delay 行无办理人、初始即
// Pending，Active/Pending 一并纳入。
func (s *RuntimeServiceImpl) GetExpiredDelayTasks(ctx context.Context, actor Actor) ([]*model.WfTask, error) {
	ctx = bindActor(ctx, actor)
	tenantID, err := requireInspectionTenant(&actor)
	if err != nil {
		return nil, err
	}
	db := s.taskDAO.Underlying().WfTask.UnderlyingDB().WithContext(ctx)
	q := db.Table("wf_task").
		Where("task_type = ?", constants.TaskTypeDelay).
		Where("status IN (?, ?)", string(enums.TaskStatusActive), string(enums.TaskStatusPending)).
		Where("due_date IS NOT NULL AND due_date < ?", time.Now().Add(-expiredDelayGracePeriod)).
		Limit(limitsOf(s.workflowEngine).StuckInstanceBatchLimit)
	if tenantID != "" {
		q = q.Where("tenant_id = ?", tenantID)
	}
	var list []*model.WfTask
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// RescueExpiredDelayTask 救援超期的 delay 任务。
//
// 与 RestoreProcessInstance 同款注入：metadata 携带既有任务的 task_id
// （TaskCreator 见 task_id 跳过建行）与 _delayOffsetMs=now-CreatedAt，重入该
// delay 节点。已超期则节点立即放行、完成既有任务行继续流转；未超期则按
// "时长-偏移"重挂剩余计时器。经跨副本执行门闩与对端驱动互斥，拿到门闩后
// 重读任务，已被在途计时器收尾的幂等返回 nil。
func (s *RuntimeServiceImpl) RescueExpiredDelayTask(ctx context.Context, actor Actor, taskID string) error {
	return s.rescueDelayTask(ctx, actor, taskID, expiredDelayGracePeriod)
}

// rescueDelayTask 救援的实现。minOverdue 是判定计时器已丢的过期门槛：巡检留宽限期，
// 到点不久的可能仍由在途计时器收尾；挂起唤醒传 0，那一遍续流已经被停掉。
func (s *RuntimeServiceImpl) rescueDelayTask(ctx context.Context, actor Actor, taskID string, minOverdue time.Duration) error {
	ctx = bindActorAPI(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}
	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task %s", ErrNotFound, taskID)
	}
	if err := ensureTenantAccess(ctx, "task", task.TenantID); err != nil {
		return err
	}
	if task.TaskType != constants.TaskTypeDelay {
		return fmt.Errorf("task %s is %s, only delay tasks can be rescued", taskID, task.TaskType)
	}
	if !isDelayTaskWaiting(task.Status) {
		return fmt.Errorf("delay task %s is %s, only waiting tasks can be rescued", taskID, task.Status)
	}
	if task.DueDate == nil {
		return fmt.Errorf("delay task %s has no due date, cannot determine expiry", taskID)
	}
	if !task.DueDate.Before(time.Now().Add(-minOverdue)) {
		return fmt.Errorf("delay task %s is not expired yet (due at %s)", taskID, task.DueDate.Format(time.RFC3339))
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return fmt.Errorf("delay task %s has no process instance, cannot rescue", taskID)
	}
	instance, err := s.instanceDAO.Get(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: process instance %s", ErrInstanceNotFound, instanceID)
	}
	if instance.Status != string(enums.InstanceStatusActive) {
		return fmt.Errorf("process instance %s is %s, only active instances can be rescued", instanceID, instance.Status)
	}
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return err
	}

	// 判定与重驱须与对端副本的驱动互斥（同 RestoreProcessInstance），救援路径
	// 走严格模式：拿不到门闩说明计时器所属副本可能仍在驱动，让位等下一拍
	unlock, err := s.tryAcquireDriveGates(ctx, instanceID)
	if err != nil {
		return fmt.Errorf("rescue delay task %s: %w", taskID, err)
	}
	if unlock != nil {
		defer unlock()
	}
	// 等门闩期间任务可能已被在途计时器正常完成：重读确认仍是计时中状态
	fresh, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to re-check task: %w", err)
	}
	if fresh == nil || !isDelayTaskWaiting(fresh.Status) {
		logrus.WithField("taskId", taskID).
			Info("delay task already settled while waiting for exec gate, skip rescue")
		return nil
	}
	// 等门闩期间实例也可能已被终止/挂起：复读确认仍为 Active 再驱动
	freshInst, ierr := s.reloadInstanceForDrive(ctx, instanceID)
	if ierr != nil {
		return fmt.Errorf("failed to re-check process instance: %w", ierr)
	}
	if freshInst == nil || freshInst.Status != string(enums.InstanceStatusActive) {
		status := ""
		if freshInst != nil {
			status = freshInst.Status
		}
		logrus.WithField("instanceId", instanceID).WithField("status", status).
			Info("delay rescue skipped: instance is no longer active")
		return nil
	}
	task = fresh
	instance = freshInst

	// 变量优先取任务变量，回退实例变量（同 RestoreProcessInstance）
	variablesStr := resolveDriveVariables(task.Variables, instance.Variables)
	md := buildInstanceEnvelope(instance)
	// 注入既有 task_id：重入节点时不重复建行，完成的是这条既有任务
	md.PutValue(constants.KeyTaskID, task.ID)
	// 已等待时长作为恢复偏移：超期则节点立即放行，未超期则重挂剩余计时
	offsetMs := int64(0)
	if !task.CreatedAt.IsZero() {
		if offset := time.Since(task.CreatedAt).Milliseconds(); offset > 0 {
			offsetMs = offset
		}
	}
	md.PutValue(constants.KeyDelayOffsetMs, fmt.Sprintf("%d", offsetMs))
	msg := types.NewMsg(0, "wf_delay_rescue", types.JSON, md, variablesStr)

	logrus.WithFields(logrus.Fields{
		"instanceId": instanceID,
		"taskId":     taskID,
		"node":       task.TaskDefKey,
		"offsetMs":   offsetMs,
	}).Warn("rescue expired delay task")

	processDef, err := s.processDAO.Get(ctx, instance.ProcessID)
	if err != nil {
		return fmt.Errorf("failed to get process definition: %w", err)
	}
	if processDef == nil {
		return fmt.Errorf("%w: process definition %s", ErrNotFound, instance.ProcessID)
	}
	engine, err := s.initExecution(processDef.TenantID, processDef.ID, processDef.DefinitionJSON)
	if err != nil {
		return err
	}
	engine.OnMsg(msg, types.WithRestoreNodes(restoreNodeRequest(task.TaskDefKey, msg)), s.driveFailureLogger(ctx, instance.ID, "redrive"))
	return nil
}

// isDelayTaskWaiting 判断 delay 任务是否处于计时中（未终态且未挂起）。
// Suspended 的任务随实例挂起，救援须先恢复实例，不在本入口处理。
func isDelayTaskWaiting(status string) bool {
	return status == string(enums.TaskStatusActive) || status == string(enums.TaskStatusPending)
}

// ReDriveProcessInstance 重驱动卡死实例：从实例记录的当前节点重新执行引擎推进。
//
// 对"userTask 完成但流转未执行"的卡死态，等价于补跑缺失的那次 ExecuteNext：
// userTask 的 OnMsg 见无既有任务会重建审批任务（自愈）；若节点实为已完成，
// 引擎的幂等路径（已有任务则等待 / 终态保护）会拒绝重复推进。
// 变量传 nil 时引擎沿用实例变量。
func (s *RuntimeServiceImpl) ReDriveProcessInstance(ctx context.Context, actor Actor, processInstanceID string) error {
	ctx = bindActorAPI(ctx, actor)
	instance, err := s.GetProcessInstance(ctx, actor, processInstanceID)
	if err != nil {
		return fmt.Errorf("failed to get process instance: %w", err)
	}
	if instance == nil {
		return fmt.Errorf("%w: %s", ErrInstanceNotFound, processInstanceID)
	}
	if instance.Status != string(enums.InstanceStatusActive) {
		return fmt.Errorf("instance %s is %s, only active instances can be re-driven: %w", processInstanceID, instance.Status, ErrValidation)
	}
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return err
	}
	node := ""
	if instance.CurrentActivity != nil {
		node = *instance.CurrentActivity
	}
	if node == "" {
		// 首次驱动在提交/拿门闩阶段中断的实例没有 currentActivity 与任务：
		// 从定义首节点重新驱动，避免卡死巡检无法接管。
		e, gerr := s.GetExecution(ctx, instance.ProcessID)
		if gerr != nil {
			return fmt.Errorf("failed to resolve start node for %s: %w", processInstanceID, gerr)
		}
		node = firstStartNodeIDOfEngine(e)
		if node == "" {
			return fmt.Errorf("instance %s has no currentActivity and no start node", processInstanceID)
		}
	}
	// 出向路由体检：全部悬空时无论变量取值都推进不了，驱动前直接拒绝（否则空转会
	// 再写一条已完成任务行，巡检空转无法自愈）；只有部分悬空仍尝试驱动——实例变量
	// 可能命中健康分支，一刀切拒绝会放过本可救活的实例。
	health, herr := s.routeHealthForNode(ctx, instance.ProcessID, node)
	if herr != nil {
		return herr
	}
	if health.certainlyStuck() {
		return fmt.Errorf("节点 %s 的路由目标 %q 不存在（条件分支或连线悬空），无法推进: %w", node, health.firstDangling, ErrReDriveNoProgress)
	}
	// 流程停在发起人的「待修改」任务上时不是卡死：重驱会让流程跳过发起人的修改
	// 直接往下走，而那张待办留在原地成为死链。
	if pending, perr := s.hasPendingStarterResubmit(ctx, processInstanceID); perr != nil {
		return perr
	} else if pending {
		return fmt.Errorf("%w: instance %s is waiting for the starter to resubmit or abandon", ErrValidation, processInstanceID)
	}
	logrus.WithFields(logrus.Fields{
		"instance_id": processInstanceID,
		"node":        node,
	}).Warn("manual re-drive of possibly stuck instance")
	// 严格门闩：拿不到说明实例正被存活副本驱动（如同步节点执行中），
	// 让位返回 ErrExecGateBusy 由调用方择机重试
	ctx = WithStrictDistGate(ctx)
	if err := s.ExecuteNext(ctx, processInstanceID, node, nil); err != nil {
		return err
	}
	if err := s.verifyReDriveProgress(ctx, processInstanceID, node); err != nil {
		if errors.Is(err, ErrReDriveNoProgress) && health.firstDangling != "" {
			return fmt.Errorf("节点 %s 重驱后实例仍停在原节点且无未决任务，定义里存在悬空路由目标 %q: %w",
				node, health.firstDangling, ErrReDriveNoProgress)
		}
		return err
	}
	return nil
}

// casesRoutedNodeTypes 按 cases[].then 关系名路由的节点类型。jsSwitch/msgTypeSwitch
// 的关系由脚本/消息类型动态决定，不在 cases 里，无法静态体检。
var casesRoutedNodeTypes = map[string]bool{
	constants.NodeTypeSwitch:    true,
	constants.NodeTypeInclusive: true,
	"condition":                 true,
}

// nodeRouteHealth 节点出向路由体检结果。条件节点逐 case 核对 then 命中出边且目标
// 存在，Default 关系无 case 命中时必走、同样计入；其他节点逐条出边核对 toId。
type nodeRouteHealth struct {
	total, dangling int
	firstDangling   string
}

func (h *nodeRouteHealth) add(target string, reachable bool) {
	h.total++
	if reachable {
		return
	}
	h.dangling++
	if h.firstDangling == "" {
		if strings.TrimSpace(target) == "" {
			target = "(empty)"
		}
		h.firstDangling = target
	}
}

// certainlyStuck 出向路由全部悬空：无论变量取值节点都推进不了。
func (h nodeRouteHealth) certainlyStuck() bool {
	return h.total > 0 && h.dangling == h.total
}

// routeHealthForNode 体检实例当前节点的出向路由；定义读不到时原样报错，链结构
// 问题交给 ExecuteNext。
func (s *RuntimeServiceImpl) routeHealthForNode(ctx context.Context, processID, nodeID string) (nodeRouteHealth, error) {
	if s.processDAO == nil || processID == "" || nodeID == "" {
		return nodeRouteHealth{}, nil
	}
	def, err := s.processDAO.Get(ctx, processID)
	if err != nil {
		return nodeRouteHealth{}, fmt.Errorf("failed to load process definition for route check: %w", err)
	}
	if def == nil {
		return nodeRouteHealth{}, nil
	}
	chain, err := def.ToRuleChain()
	if err != nil {
		return nodeRouteHealth{}, nil
	}
	return routeHealthOf(chain, nodeID), nil
}

func routeHealthOf(chain *types.RuleChain, nodeID string) nodeRouteHealth {
	var h nodeRouteHealth
	if chain == nil || nodeID == "" {
		return h
	}
	nodeIDs := make(map[string]bool, len(chain.Metadata.Nodes))
	for _, n := range chain.Metadata.Nodes {
		if n != nil {
			nodeIDs[n.Id] = true
		}
	}
	conns := chain.Metadata.Connections
	// routeTarget 关系名对应的出边是否存在且目标节点在链里。不通时返回最能定位的
	// 目标名：有边但目标缺失给 toId，没有边给关系名。
	routeTarget := func(relation string) (string, bool) {
		target := ""
		for _, conn := range conns {
			if conn.FromId != nodeID || conn.Type != relation {
				continue
			}
			if nodeIDs[conn.ToId] {
				return "", true
			}
			if target == "" {
				target = conn.ToId
			}
		}
		if target == "" {
			target = relation
		}
		return target, false
	}
	var node *types.RuleNode
	for _, n := range chain.Metadata.Nodes {
		if n != nil && n.Id == nodeID {
			node = n
			break
		}
	}
	if node != nil && casesRoutedNodeTypes[node.Type] {
		cases, _ := map[string]interface{}(node.Configuration)["cases"].([]interface{})
		for _, raw := range cases {
			c, _ := raw.(map[string]interface{})
			if c == nil {
				continue
			}
			then, _ := c["then"].(string)
			target, ok := routeTarget(then)
			h.add(target, ok)
		}
		target, ok := routeTarget(types.DefaultRelationType)
		h.add(target, ok)
		return h
	}
	for _, conn := range conns {
		if conn.FromId == nodeID {
			h.add(conn.ToId, nodeIDs[conn.ToId])
		}
	}
	return h
}

// reDriveSettleWindow 重驱后等待节点异步落任务的上限。
const reDriveSettleWindow = time.Second

// verifyReDriveProgress 校验重驱是否产生实际进展：实例离开 active、当前节点变化或
// 出现未决任务均算进展；否则返回 ErrReDriveNoProgress，供巡检计入失败并停止空转。
//
// 节点自身的在办行分两段看：TaskCreator 切面给非人工节点（switch 等）也建 pending
// 任务行、节点跑完才完成，重驱落空时那行只存活几毫秒到几百毫秒，轮询撞上就会把
// 空转误判成进展，巡检永远不计失败。所以窗口内只认「下游任务 / 重建的人工任务」，
// 节点自身的在办行（delay 计时、子流程、服务节点执行中都靠它等待）只在窗口结束
// 仍未完成时才算进展。
func (s *RuntimeServiceImpl) verifyReDriveProgress(ctx context.Context, processInstanceID, node string) error {
	deadline := time.Now().Add(reDriveSettleWindow)
	for {
		progressed, err := s.reDriveProgressed(ctx, processInstanceID, node, false)
		if err != nil {
			return err
		}
		if progressed {
			return nil
		}
		if time.Now().After(deadline) {
			if progressed, err = s.reDriveProgressed(ctx, processInstanceID, node, true); err != nil {
				return err
			}
			if progressed {
				return nil
			}
			return fmt.Errorf("节点 %s 重驱后实例仍停在原节点且无未决任务: %w", node, ErrReDriveNoProgress)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("节点 %s 重驱进展确认被取消: %w", node, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// reDriveProgressed 重读实例与未决任务判定是否有进展；includeOwnNode 为 false 时
// 节点自身的非人工任务行（切面临时行）不算进展，人工任务行是重驱重建的待办、照算。
func (s *RuntimeServiceImpl) reDriveProgressed(ctx context.Context, processInstanceID, node string, includeOwnNode bool) (bool, error) {
	fresh, err := s.instanceDAO.Get(ctx, processInstanceID)
	if err != nil {
		return false, fmt.Errorf("failed to re-read process instance after re-drive: %w", err)
	}
	if fresh == nil || fresh.Status != string(enums.InstanceStatusActive) {
		return true, nil
	}
	if fresh.CurrentActivity != nil && *fresh.CurrentActivity != node {
		return true, nil
	}
	pending, err := listAllTasks(ctx, s.taskDAO, &dto.TaskQuery{
		InstanceID: &processInstanceID,
		PageRequest: dto.PageRequest{
			Status: []string{
				string(enums.TaskStatusActive),
				string(enums.TaskStatusPending),
				string(enums.TaskStatusSuspended),
			},
		},
	})
	if err != nil {
		return false, fmt.Errorf("failed to check tasks after re-drive: %w", err)
	}
	for _, t := range pending {
		if t == nil {
			continue
		}
		if !includeOwnNode && t.TaskDefKey == node && t.TaskType != constants.TaskTypeUserTask {
			continue
		}
		return true, nil
	}
	return false, nil
}

// firstStartNodeIDOfEngine 取流程定义首节点 ID（与 components.getStartNodeID 同口径）。
func firstStartNodeIDOfEngine(e types.RuleEngine) string {
	if e == nil {
		return ""
	}
	def := e.Definition()
	if idx := def.Metadata.FirstNodeIndex; idx >= 0 && idx < len(def.Metadata.Nodes) {
		return def.Metadata.Nodes[idx].Id
	}
	if len(def.Metadata.Nodes) > 0 {
		return def.Metadata.Nodes[0].Id
	}
	return ""
}

// hasPendingStarterResubmit 实例名下是否有在办的「待修改」任务：流程被退回发起人后
// 停在这张任务上等发起人办理，不属于卡死。
func (s *RuntimeServiceImpl) hasPendingStarterResubmit(ctx context.Context, instanceID string) (bool, error) {
	// 只查在办任务：历史上万条 completed 任务不必加载（大实例巡检曾因此耗时数十秒）。
	tasks, err := listAllTasks(ctx, s.taskDAO, &dto.TaskQuery{
		InstanceID: &instanceID,
		PageRequest: dto.PageRequest{
			Status: []string{string(enums.TaskStatusActive)},
		},
	})
	if err != nil {
		return false, err
	}
	for _, t := range tasks {
		if t != nil && t.Status == string(enums.TaskStatusActive) && IsStarterResubmitTask(t) {
			return true, nil
		}
	}
	return false, nil
}

// GetProcessInstanceList 获取流程实例列表
func (s *RuntimeServiceImpl) GetProcessInstanceList(ctx context.Context, actor Actor, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	// 与 GetTaskList 同口径：nil 查询条件按空条件处理，避免解引用 panic
	if request == nil {
		request = &dto.ProcessInstanceQueryDTO{}
	}
	// 强制以 actor 租户为查询范围：系统身份空租户＝平台级扫描，非系统空租户 fail-closed。
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	request.TenantID = actor.TenantID
	var (
		instances []*model.WfInstance
		total     int64
		err       error
	)
	if request.QueryHistory {
		instances, total, err = s.hiInstanceDAO.List(ctx, request)
	} else {
		instances, total, err = s.instanceDAO.List(ctx, request)
	}
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	return instances, total, nil
}

// GetProcessInstanceUnionList 获取流程实例列表（管理端视图：合并运行时表与历史归档表）。
//
// 背景：实例完成/终止/撤回后引擎会把行从 wf_instance 归档到 wf_hi_instance 并删除活表行，
// 只读活表的管理端列表会"看不见"已结束实例（无法审计追溯）。归档在单事务内完成
// （建历史行与删活行同 tx），两表不会有同 ID 双行，DAO 侧用 UNION ALL 免去去重开销。
func (s *RuntimeServiceImpl) GetProcessInstanceUnionList(ctx context.Context, actor Actor, request *dto.ProcessInstanceQueryDTO) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	// 与 GetProcessInstanceList 同口径：nil 查询条件按空条件处理
	if request == nil {
		request = &dto.ProcessInstanceQueryDTO{}
	}
	// 强制以 actor 租户为查询范围：系统身份空租户＝平台级扫描，非系统空租户 fail-closed。
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	request.TenantID = actor.TenantID
	// 实例（含归档历史行）挂在发起时的版本 ID 上，按 key 过滤须取该 key 全部版本 ID
	processIDs, noMatch, err := resolveProcessIDFilter(ctx, s.processDAO, actor.TenantID, request.ProcessKey, request.ProcessID)
	if err != nil {
		return nil, 0, err
	}
	if noMatch {
		return []*model.WfInstance{}, 0, nil
	}
	size := request.GetPageSize()
	offset := (request.GetPage() - 1) * size
	// 创建时间窗与发起人（DAO 侧比对 created_at / start_user_id）：宿主管理端
	// 列表以 createdAfter/createdBefore/startUserId 传参，丢弃会使筛选形同虚设
	instances, total, err := s.instanceDAO.GetInstancesUnionPagination(ctx, request.TenantID, processIDs, request.StartUserID, request.Status, request.Keyword, request.CreatedAfter, request.CreatedBefore, size, offset, request.InstanceID, request.BusinessKey, "")
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	return instances, total, nil
}

// resolveProcessIDFilter 把实例查询条件里的 processKey/processID 归一为
// processID 集合（IN 语义）。key 非空时取该 key 全部版本 ID；key 与 ID 同时
// 传入按 AND 处理——ID 不在该 key 的版本集内时 noMatch 为 true，调用方直接
// 返回空列表。两者都为空时返回 nil，表示查询不按流程定义过滤。
func resolveProcessIDFilter(ctx context.Context, store ProcessStore, tenantID, processKey, processID string) (ids []string, noMatch bool, err error) {
	if processKey == "" {
		if processID == "" {
			return nil, false, nil
		}
		return []string{processID}, false, nil
	}
	defs, _, err := store.List(ctx, &dto.ProcessQueryRequest{
		PageRequest: dto.PageRequest{Page: 1, PageSize: dto.MaxPageSize, TenantID: tenantID},
		ProcessKey:  processKey,
		AllVersion:  true,
	})
	if err != nil {
		return nil, false, fmt.Errorf("failed to resolve process key '%s': %w", processKey, err)
	}
	if len(defs) == 0 {
		return nil, true, nil
	}
	ids = make([]string, 0, len(defs))
	for _, def := range defs {
		ids = append(ids, def.ID)
	}
	if processID != "" && !slices.Contains(ids, processID) {
		return nil, true, nil
	}
	return ids, false, nil
}

// UpdateInstanceCurrentActivity 更新 active 实例的当前节点。
// 只在节点创建任务时由组件回调；失败仅记日志不阻塞主流程（监控字段，非关键路径）。
func (s *RuntimeServiceImpl) UpdateInstanceCurrentActivity(ctx context.Context, processInstanceID, activityKey string) error {
	return s.instanceDAO.SetCurrentActivity(ctx, processInstanceID, activityKey)
}

// GetProcessInstancesByTaskConditions 基于任务条件关联查询流程实例列表。
// 租户强制取自操作人 actor（而非调用方透传的 TaskQuery.TenantID），防止调用方
// 自填/空租户透传造成跨租户数据泄露——ListByTaskConditions 对空租户不设过滤。
func (s *RuntimeServiceImpl) GetProcessInstancesByTaskConditions(ctx context.Context, actor Actor, req *dto.TaskQuery) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if req == nil {
		return nil, 0, fmt.Errorf("task query cannot be nil")
	}
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	req.TenantID = actor.TenantID
	return s.instanceDAO.ListByTaskConditions(ctx, req)
}

// GetTodoProcessInstanceList 获取我的待办实例列表
// 含：① assignee=userID 的任务；② status=Pending 且 user 在候选人池的未签收任务（候选组模式）。
// 候选人池依赖 wf_task_assignee 表；表不存在时退化为仅 ①。
// 过滤不含 returned：退回任务生成即归档进历史表（活表无此状态），
// 列入过滤只会经 ListByTaskConditions 的历史分支把已结束实例捞回待办。
// 只认 active 实例：挂起/失败实例的任务不构成待办入口。
func (s *RuntimeServiceImpl) GetTodoProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	userID, tenantID := actor.UserID, actor.TenantID
	q := &dto.TaskQuery{
		Assignee:         userID,
		CandidateUser:    userID,
		CandidateRoleIDs: s.candidateRoleIDs(ctx, tenantID, userID),
		CandidateDeptIDs: identityDeptIDs(ctx, s.workflowEngine.GetIdentityService(), tenantID, userID),
		TenantID:         tenantID,
		Keyword:          keyword,
		StartUserIDs:     startUserIDs,
		InstanceStatuses: []string{string(enums.InstanceStatusActive)},
		PageRequest: dto.PageRequest{
			Page:      page,
			PageSize:  pageSize,
			OrderBy:   orderBy,
			OrderDesc: orderDesc,
			Status:    []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
		},
	}
	instances, total, err := s.instanceDAO.ListByTaskConditions(ctx, q)
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	return instances, total, nil
}

// candidateRoleIDs 取用户角色 ID 列表（候选组待办按 role 匹配）。
func (s *RuntimeServiceImpl) candidateRoleIDs(ctx context.Context, tenantID, userID string) []string {
	return identityRoleIDs(ctx, s.workflowEngine.GetIdentityService(), tenantID, userID)
}

// isUserCandidate 判断用户是否为该任务的候选成员（详情页 claim 可见性）。
// 复用 GetTaskCandidates 读 wf_task_assignee + role 展开；无候选记录时回退 true，
// 真正的候选资格由 claim API 兜底校验。
func (s *RuntimeServiceImpl) isUserCandidate(ctx context.Context, task *model.WfTask, userID string) bool {
	if task == nil {
		return true
	}
	// 系统节点的行不配候选人，不能按空池放行：否则停在子流程、延时等节点上的实例
	// 会对全租户可见，并把系统行当成查看人的当前任务下发
	if !isUserTaskRow(task.TaskType) {
		return false
	}
	if task.TaskDefKey == "" || task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" || userID == "" {
		return true
	}
	candidates, err := s.workflowEngine.GetTaskService().GetTaskCandidates(ctx, ActorFromCtx(ctx), *task.ProcessInstanceID, task.TaskDefKey)
	if err != nil {
		// 展开失败按非候选处理（fail-closed）：与认领校验同口径，
		// identity 不可用时不能把候选实例当空池对全租户放行。
		return false
	}
	// 空池任务与认领口径一致：不限定候选人，同租户可见
	if len(candidates) == 0 {
		return true
	}
	for _, c := range candidates {
		if c != nil && c.EntityID == userID {
			return true
		}
	}
	return false
}

// GetDoneProcessInstanceList 获取我的已办实例列表
// 退回也是已办动作：returned 任务只在历史表，实例结束后经历史分支在此可见。
// instanceStatus 实例状态筛选桶（active/completed/rejected/withdrawn），空为不过滤。
func (s *RuntimeServiceImpl) GetDoneProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool, instanceStatus string) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	userID, tenantID := actor.UserID, actor.TenantID
	q := &dto.TaskQuery{
		Assignee:     userID,
		TenantID:     tenantID,
		Keyword:      keyword,
		StartUserIDs: startUserIDs,
		// 已办口径含"我转办出去"与"我被改派换下"的实例：转办/改派都原地换
		// 受理人，转办人与原受理人凭轨迹行（prev_assignee）命中；委派/归还行
		// 不进已办（存续窗口内详情可读即可）。待办列表与任务量统计不启用
		// （转出/被换下的票不回流待办），已办页签计数与本列表同口径启用
		// （见 CountDoneByBuckets），链式转办 A→B→C 各转办人各自命中，UNION 去重
		TraceUser: userID,
		PageRequest: dto.PageRequest{
			Page:      page,
			PageSize:  pageSize,
			OrderBy:   orderBy,
			OrderDesc: orderDesc,
			Status:    []string{string(enums.TaskStatusCompleted), string(enums.TaskStatusReturned)},
		},
	}
	q.InstanceStatuses, q.EndReasonCodes, q.EndReasonExcludeCodes = instanceStatusScope(instanceStatus)
	if !storeSupportsEndReasonCodes(s.instanceDAO) {
		// 替换存储未声明机器码能力：回退旧前缀字段（与合并分页路径同口径），
		// 避免"已拒绝/已撤回/已终止"页签在旧实现上静默丢过滤
		q.EndReasonPrefix, q.EndReasonNotPrefixes = legacyEndReasonPrefixFilter(q.EndReasonCodes, q.EndReasonExcludeCodes)
		q.EndReasonCodes, q.EndReasonExcludeCodes = nil, nil
	}
	instances, total, err := s.instanceDAO.ListByTaskConditions(ctx, q)
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	return instances, total, nil
}

// instanceStatusScope 状态筛选桶翻译为实例状态集合与 end_reason 机器码条件。
// 拒绝/撤回落库为 terminated + 固定前缀，无法用实例状态直接表达；
// 「已终止」桶 = terminated 且排除拒绝/撤回（手动终止、系统终止等其余原因）。
func instanceStatusScope(bucket string) ([]string, []string, []string) {
	switch bucket {
	case string(enums.InstanceStatusActive):
		return []string{bucket}, nil, nil
	case string(enums.InstanceStatusCompleted):
		return []string{bucket}, nil, nil
	case string(enums.InstanceStatusSuspended):
		return []string{bucket}, nil, nil
	case string(enums.InstanceStatusDraft):
		return []string{bucket}, nil, nil
	case "rejected":
		return []string{string(enums.InstanceStatusTerminated)}, []string{constants.EndReasonCodeRejected}, nil
	case "withdrawn":
		return []string{string(enums.InstanceStatusTerminated)}, []string{constants.EndReasonCodeWithdrawn}, nil
	case string(enums.InstanceStatusTerminated):
		return []string{string(enums.InstanceStatusTerminated)}, nil, []string{constants.EndReasonCodeRejected, constants.EndReasonCodeWithdrawn}
	}
	return nil, nil, nil
}

// instanceStatusBuckets 状态桶全集：经 instanceStatusScope 翻译，保证桶条件与列表过滤同口径。
// withDraft 为 true 时含草稿桶（草稿实例无任务，仅「我的申请」视角可见）。
func instanceStatusBuckets(withDraft bool) []dao.InstanceStatusBucket {
	names := []string{"active", "completed", "rejected", "withdrawn", "suspended", "terminated"}
	if withDraft {
		names = append(names, "draft")
	}
	out := make([]dao.InstanceStatusBucket, 0, len(names))
	for _, name := range names {
		statuses, codes, excludeCodes := instanceStatusScope(name)
		out = append(out, dao.InstanceStatusBucket{Name: name, Statuses: statuses, EndReasonCodes: codes, EndReasonExcludeCodes: excludeCodes})
	}
	return out
}

// CountMyApplicationsByBuckets 我的申请页状态桶计数（与列表同口径：本人发起、排除已删除，含 keyword）
func (s *RuntimeServiceImpl) CountMyApplicationsByBuckets(ctx context.Context, actor Actor, keyword string) (map[string]int64, error) {
	ctx = bindActor(ctx, actor)
	userID, tenantID := actor.UserID, actor.TenantID
	if userID == "" {
		return nil, fmt.Errorf("user ID cannot be empty")
	}
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, err
	}
	return s.instanceDAO.CountInstancesUnionByBuckets(ctx, tenantID, "", userID, keyword, nil, nil, endReasonAwareBuckets(s.instanceDAO, instanceStatusBuckets(true)))
}

// CountDoneByBuckets 已办页状态桶计数（与已办列表同口径：我已办任务触达的实例，含 keyword 与申请人过滤）
func (s *RuntimeServiceImpl) CountDoneByBuckets(ctx context.Context, actor Actor, keyword string, startUserIDs []string) (map[string]int64, error) {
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
		// 与 GetDoneProcessInstanceList 同口径（含转办/改派轨迹行命中），页签
		// 计数不得与列表条数分叉
		TraceUser: actor.UserID,
		PageRequest: dto.PageRequest{
			Status: []string{string(enums.TaskStatusCompleted), string(enums.TaskStatusReturned)},
		},
	}
	return s.instanceDAO.CountTaskInstancesByBuckets(ctx, q, endReasonAwareBuckets(s.instanceDAO, instanceStatusBuckets(false)))
}

// GetCcProcessInstanceList 获取抄送给我的实例列表
func (s *RuntimeServiceImpl) GetCcProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword string, startUserIDs []string, orderBy string, orderDesc bool) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	userID, tenantID := actor.UserID, actor.TenantID
	q := &dto.TaskQuery{
		Assignee:     userID,
		TenantID:     tenantID,
		Keyword:      keyword,
		StartUserIDs: startUserIDs,
		ApprovalType: string(enums.ApprovalTypeCC),
		PageRequest: dto.PageRequest{
			Page:      page,
			PageSize:  pageSize,
			OrderBy:   orderBy,
			OrderDesc: orderDesc,
			Status:    []string{string(enums.TaskStatusCompleted)},
		},
	}
	instances, total, err := s.instanceDAO.ListByTaskConditions(ctx, q)
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	return instances, total, nil
}

// GetMyApplicationsProcessInstanceList 获取我发起的申请实例列表（按 start_user_id=发起人用户ID 过滤，与 token userId 同口径）
func (s *RuntimeServiceImpl) GetMyApplicationsProcessInstanceList(ctx context.Context, actor Actor, page, pageSize int, keyword, orderBy string, orderDesc bool, instanceStatus string) ([]*model.WfInstance, int64, error) {
	ctx = bindActor(ctx, actor)
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return nil, 0, err
	}
	userID, tenantID := actor.UserID, actor.TenantID
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = dto.DefaultPageSize
	}
	// 运行时+历史表合并查询（DAO 支持 tenantID/startUserID 条件）
	statuses, endReasonCodes, endReasonExcludeCodes := instanceStatusScope(instanceStatus)
	instances, total, err := s.listInstancesUnionByEndReasonCodes(ctx, tenantID, userID, statuses, keyword, pageSize, (page-1)*pageSize, endReasonCodes, endReasonExcludeCodes)
	if err != nil {
		return nil, 0, err
	}
	s.decorateCurrentActivityNames(ctx, instances)
	s.stripStarterHiddenVariablesForList(ctx, userID, instances)
	return instances, total, nil
}

// stripStarterHiddenVariablesForList 我发起的列表对发起人同口径剔除发起人节点表
// h 键的值：列表行跨流程定义，规则按 ProcessID 在本次调用内缓存；单行定义读取
// 失败放行该行，不阻断列表。
func (s *RuntimeServiceImpl) stripStarterHiddenVariablesForList(ctx context.Context, userID string, instances []*model.WfInstance) {
	if len(instances) == 0 || userID == "" {
		return
	}
	type listRulesEntry struct {
		rules  initiatorFormRules
		loaded bool
	}
	cache := map[string]listRulesEntry{}
	for _, inst := range instances {
		if inst == nil || inst.StartUserID != userID || inst.ProcessID == "" ||
			inst.Variables == nil || *inst.Variables == "" {
			continue
		}
		entry, ok := cache[inst.ProcessID]
		if !ok {
			entry.rules, entry.loaded = starterHiddenRulesForInstance(ctx, s.workflowEngine, inst.TenantID, inst.ProcessID)
			cache[inst.ProcessID] = entry
		}
		if !entry.loaded {
			continue
		}
		vars, err := ParseVariablesJSON(inst.Variables)
		if err != nil || len(vars) == 0 {
			continue
		}
		stripped, changed := stripHiddenKeysForStarter(vars, entry.rules)
		if !changed {
			continue
		}
		if serialized, merr := json.Marshal(stripped); merr == nil {
			out := string(serialized)
			inst.Variables = &out
		}
	}
}

// listInstancesUnionByEndReasonCodes 合并实例分页：内置 DAO 走机器码条件；
// 自定义存储未实现新方法时回退旧前缀参数（与改造前口径一致）。
func (s *RuntimeServiceImpl) listInstancesUnionByEndReasonCodes(ctx context.Context, tenantID, startUserID string, statuses []string, keyword string, limit, offset int, codes, excludeCodes []string) ([]*model.WfInstance, int64, error) {
	if store, ok := s.instanceDAO.(interface {
		GetInstancesUnionPaginationWithFilter(context.Context, *dao.InstanceUnionPageRequest) ([]*model.WfInstance, int64, error)
	}); ok {
		return store.GetInstancesUnionPaginationWithFilter(ctx, &dao.InstanceUnionPageRequest{
			TenantID:              tenantID,
			StartUserID:           startUserID,
			Statuses:              statuses,
			Keyword:               keyword,
			Limit:                 limit,
			Offset:                offset,
			EndReasonCodes:        codes,
			EndReasonExcludeCodes: excludeCodes,
		})
	}
	prefix, notPrefixes := legacyEndReasonPrefixFilter(codes, excludeCodes)
	return s.instanceDAO.GetInstancesUnionPagination(ctx, tenantID, nil, startUserID, statuses, keyword, nil, nil, limit, offset, "", "", prefix, notPrefixes...)
}

// legacyEndReasonPrefixFilter 机器码→旧中文前缀（兼容未实现机器码查询的替换存储）。
func legacyEndReasonPrefixFilter(codes, excludeCodes []string) (string, []string) {
	prefix := ""
	var notPrefixes []string
	for _, c := range codes {
		if legacy := constants.EndReasonLegacyPrefixes(c); len(legacy) > 0 && prefix == "" {
			prefix = legacy[0]
		}
	}
	for _, c := range excludeCodes {
		if legacy := constants.EndReasonLegacyPrefixes(c); len(legacy) > 0 {
			notPrefixes = append(notPrefixes, legacy[0])
		}
	}
	return prefix, notPrefixes
}

// storeSupportsEndReasonCodes 探测实例存储是否支持 end_reason 机器码条件；
// 内置 DAO 声明支持（SupportsEndReasonCodes），替换存储未声明时按不支持处理。
func storeSupportsEndReasonCodes(store InstanceStore) bool {
	aware, ok := store.(interface{ SupportsEndReasonCodes() bool })
	return ok && aware.SupportsEndReasonCodes()
}

// endReasonAwareBuckets 替换存储不支持机器码条件时，把桶里的机器码翻译回旧
// 前缀字段（与合并分页路径的回退口径一致），避免已办/我的申请页签计数静默丢过滤。
func endReasonAwareBuckets(store InstanceStore, buckets []dao.InstanceStatusBucket) []dao.InstanceStatusBucket {
	if storeSupportsEndReasonCodes(store) {
		return buckets
	}
	out := make([]dao.InstanceStatusBucket, len(buckets))
	copy(out, buckets)
	for i := range out {
		if len(out[i].EndReasonCodes) == 0 && len(out[i].EndReasonExcludeCodes) == 0 {
			continue
		}
		out[i].EndReasonPrefix, out[i].EndReasonNotPrefixes = legacyEndReasonPrefixFilter(out[i].EndReasonCodes, out[i].EndReasonExcludeCodes)
		out[i].EndReasonCodes, out[i].EndReasonExcludeCodes = nil, nil
	}
	return out
}

// CountMyApplications 统计我发起的申请数量（运行时+历史表合并，created_at ∈ [from,to]，
// from/to 为 nil 表示该侧不设界）。供统计页按日期范围取"总申请数"。
func (s *RuntimeServiceImpl) CountMyApplications(ctx context.Context, actor Actor, from, to *time.Time) (int64, error) {
	ctx = bindActor(ctx, actor)
	userID, tenantID := actor.UserID, actor.TenantID
	if userID == "" {
		return 0, fmt.Errorf("user ID cannot be empty")
	}
	if err := requireNonEmptyTenantForRealUser(&actor); err != nil {
		return 0, err
	}
	_, total, err := s.instanceDAO.GetInstancesUnionPagination(ctx, tenantID, nil, userID, nil, "", from, to, 1, 0, "", "", "")
	if err != nil {
		return 0, fmt.Errorf("failed to count my applications: %w", err)
	}
	return total, nil
}

// TerminateProcessInstance 终止流程实例并归档到历史表
func (s *RuntimeServiceImpl) TerminateProcessInstance(ctx context.Context, actor Actor, processInstanceID, reason string) error {
	// 保持 bindActor，不可换 bindActorAPI：驳回级联（node_topology）与失败级联
	// （create_task_aspect）以驳回人/触发人身份携 CallingModeInternal 进入，
	// TerminateInTx 的属主豁免依赖内部模式，降级会误拦这两条级联。
	ctx = bindActor(ctx, actor)
	if processInstanceID == "" {
		return fmt.Errorf("process instance ID cannot be empty")
	}
	if err := s.checkStarterProcessAction(ctx, actor, processInstanceID, "terminate"); err != nil {
		return err
	}
	if err := s.withInstanceTx(ctx, processInstanceID, func(scope *InstanceScope) error {
		evts, err := s.TerminateInTx(ctx, scope.Tx(), processInstanceID, reason)
		if err != nil {
			return err
		}
		for _, evt := range evts {
			if err := emitTaskEvent(s.workflowEngine, scope, ctx, *evt); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// 子失败传播:子实例被终止(如子流程 reject terminate)→ 通知父 subProcess 重入,
	// OnMsg 检测子 terminated 走父 Failure 边。事务提交后触发,避免脏读。
	s.resumeParentAfterChildTerminated(ctx, processInstanceID)
	return nil
}

// TerminateInTx 在调用方已持有实例行锁的事务内执行终止逻辑。
// 调用方契约：必须已通过 WithInstanceTx（或等价的 FOR UPDATE 事务）锁定 instance 行。
// 该方法是内部 API，仅供同 package（含跨服务级联调用，如 TaskService.Withdraw）
// 调用；外部调用方应使用 TerminateProcessInstance。
//
// 返回待派发的 terminated 事件列表（可为空）：被终止的每个实例（含级联子实例）
// 各一条，供通知作废按实例维度清理；事件必须在事务提交后派发，而本方法运行在
// 事务内，故由持有 InstanceScope 的调用方 AfterCommit 派发。
func (s *RuntimeServiceImpl) TerminateInTx(ctx context.Context, tx *query.Query, processInstanceID, reason string) ([]*TaskEvent, error) {
	if processInstanceID == "" {
		return nil, fmt.Errorf("process instance ID cannot be empty")
	}
	if tx == nil {
		return nil, fmt.Errorf("TerminateInTx: tx is nil")
	}

	// 在事务内读取实例（调用方已持锁）
	instance, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(processInstanceID)).First()
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("%w: process instance", ErrInstanceNotFound)
		}
		return nil, fmt.Errorf("failed to get process instance: %w", err)
	}

	if err := ensureTenantAccess(ctx, "process instance", instance.TenantID); err != nil {
		return nil, err
	}
	if err := requireInstanceOwnerAuthorized(ctx, instance); err != nil {
		return nil, err
	}

	// 幂等：已经是终态，直接返回（WithInstanceTx 已经挡掉 terminal 状态，
	// 但在跨服务级联调用时仍可能进入此路径——例如 Withdraw 调用时实例可能
	// 已被并发分支终止）
	if instance.Status == string(enums.InstanceStatusTerminated) {
		return nil, nil
	}
	if instance.Status == string(enums.InstanceStatusCompleted) {
		return nil, fmt.Errorf("cannot terminate completed process instance: %w", ErrInstanceTerminal)
	}
	// 草稿不可终止：与挂起同口径——草稿的生命周期动作是编辑、提交（激活）与删除，
	// 终止会把它挪进已结束列表，既不能提交也不能再走草稿删除。
	if instance.Status == string(enums.InstanceStatusDraft) {
		return nil, fmt.Errorf("draft instance %s cannot be terminated; submit or delete it instead: %w",
			processInstanceID, ErrValidation)
	}

	// 终止并归档本实例（任务置终态 + 双表归档 + 候选池清理 + 删活表行）
	liveAssignees, err := s.terminateAndArchiveInstanceInTx(ctx, tx, instance, reason, "")
	if err != nil {
		return nil, err
	}
	events := s.collectTerminatedEvents(ctx, instance, liveAssignees, reason)

	// 级联终止未结束的子实例（subProcess 嵌套）
	events, err = s.terminateChildTreeInTx(ctx, tx, processInstanceID, reason, "", events)
	if err != nil {
		return nil, err
	}

	// 实例终止后 best-effort 驱逐：若其版本已无其它活实例且非最新版，清理租户池链（收内存）。
	// 传事务 tx：走全局连接会与本事务互等死锁。
	s.evictStaleChain(ctx, tx, instance.TenantID, instance.ProcessID)

	return events, nil
}

// terminateChildTreeInTx 级联终止未结束的子实例（subProcess 嵌套）：父实例终止或作废后
// 子实例失去父侧恢复入口，不级联会永远悬挂。队列逐层展开防深嵌套递归；查询带行锁
// 防并发完成的子实例与归档撞主键；suspended 一并终止（父死后无从唤醒）；租户/属主
// 随父实例的本次终止动作连带授权。taskEndReason 为空时任务结束原因按事件来源推导。
// 返回追加后的待派发事件列表。
func (s *RuntimeServiceImpl) terminateChildTreeInTx(ctx context.Context, tx *query.Query, parentInstanceID, reason, taskEndReason string, events []*TaskEvent) ([]*TaskEvent, error) {
	seen := map[string]bool{parentInstanceID: true}
	queue := []string{parentInstanceID}
	for len(queue) > 0 {
		parentID := queue[0]
		queue = queue[1:]
		childQuery := tx.WfInstance.WithContext(ctx).
			Where(tx.WfInstance.ParentID.Eq(parentID)).
			Where(tx.WfInstance.Status.In(string(enums.InstanceStatusActive), string(enums.InstanceStatusSuspended)))
		childDB := childQuery.UnderlyingDB()
		var children []*model.WfInstance
		if cerr := childDB.Clauses(rowLockClause(ctx, childDB)).Find(&children).Error; cerr != nil {
			return nil, fmt.Errorf("failed to get child instances of %s: %w", parentID, cerr)
		}
		for _, child := range children {
			if seen[child.ID] {
				continue
			}
			seen[child.ID] = true
			childAssignees, terr := s.terminateAndArchiveInstanceInTx(ctx, tx, child, reason, taskEndReason)
			if terr != nil {
				return nil, terr
			}
			events = append(events, s.collectTerminatedEvents(ctx, child, childAssignees, reason)...)
			s.evictStaleChain(ctx, tx, child.TenantID, child.ProcessID)
			queue = append(queue, child.ID)
		}
	}
	return events, nil
}

// collectTerminatedEvents 组装单个实例的 terminated 事件：通知发起人与终止时
// 仍有未决工作的办理人。级联终止时父与子实例各产一条，消费方按 InstanceID
// 作废在途通知才不漏。无监听器或通知对象为空时返回 nil。
func (s *RuntimeServiceImpl) collectTerminatedEvents(ctx context.Context, instance *model.WfInstance, liveAssignees []string, reason string) []*TaskEvent {
	if s.workflowEngine.GetTaskEventListener() == nil {
		return nil
	}
	toUsers := []string{}
	if instance.StartUserID != "" {
		toUsers = append(toUsers, instance.StartUserID)
	}
	toUsers = append(toUsers, liveAssignees...)
	toUsers = uniqueStrings(toUsers)
	if len(toUsers) == 0 {
		return nil
	}
	// FromUser 取 ctx Actor；Source 区分 api/withdraw/reject 来源
	fromUser := ""
	if u := GetUserFromCtx(ctx); u != nil {
		fromUser = u.UserID
	}
	return []*TaskEvent{
		{
			Type:                TaskEventTerminated,
			InstanceID:          instance.ID,
			ProcessID:           instance.ProcessID,
			ProcessName:         instance.Name,
			StartUserID:         instance.StartUserID,
			InstanceStatusAfter: string(enums.InstanceStatusTerminated),
			TenantID:            instance.TenantID,
			ToUsers:             toUsers,
			FromUser:            fromUser,
			Reason:              reason,
			Source:              EventSourceFromCtx(ctx),
			Timestamp:           time.Now(),
		},
	}
}

// terminateAndArchiveInstanceInTx 终止并归档单个实例：未完结任务置 terminated、
// 任务/实例归档历史表、清理候选池、删除活表行。终态守卫与鉴权由调用方负责
// （入口路径逐实例校验；子实例级联随父实例的终止动作连带授权）。
// taskEndReason 非空时作为在途任务的结束原因，为空按事件来源推导。
// 返回终止时仍有未决工作的办理人，并入 terminated 事件通知。
func (s *RuntimeServiceImpl) terminateAndArchiveInstanceInTx(ctx context.Context, tx *query.Query, instance *model.WfInstance, reason, taskEndReason string) ([]string, error) {
	now := time.Now()
	username := s.GetUsernameFromCtx(ctx)
	endReason := "流程实例被终止"
	// 撤回级联终止：跨节点在途作废票与同节点同口径带 withdrawn 前缀，前端
	// 时间轴/已办据此显示「已作废（撤回）」
	if EventSourceFromCtx(ctx) == EventSourceWithdraw {
		endReason = string(enums.EndReasonWithdrawn)
		if rest := strings.TrimPrefix(reason, constants.EndReasonPrefixWithdrawn); rest != reason {
			endReason = string(enums.EndReasonWithdrawn) + ": " + strings.TrimPrefix(rest, "：")
		}
	}
	if taskEndReason != "" {
		endReason = taskEndReason
	}
	// 与 CompleteProcessInstance 同口径用 int64 毫秒（int32 约 24.8 天溢出）
	duration := now.Sub(instance.CreatedAt).Milliseconds()

	// 终止所有未完结的任务；同时收集这些任务的办理人——终止通知只发给
	// 终止时尚有未决工作的办理人，已完成节点的历史审批人不再打扰。
	liveAssignees := make([]string, 0, 4)
	tasks, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(instance.ID)).Find()
	if err != nil {
		return nil, fmt.Errorf("failed to get tasks for termination: %w", err)
	}

	for _, t := range tasks {
		if t.Status == string(enums.TaskStatusActive) ||
			t.Status == string(enums.TaskStatusPending) ||
			t.Status == string(enums.TaskStatusSuspended) {
			if t.Assignee != nil && *t.Assignee != "" {
				liveAssignees = append(liveAssignees, *t.Assignee)
			}
			if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ID.Eq(t.ID)).Updates(map[string]interface{}{
				tx.WfTask.Status.ColumnName().String():    enums.TaskStatusTerminated,
				tx.WfTask.EndedAt.ColumnName().String():   &now,
				tx.WfTask.EndReason.ColumnName().String(): endReason,
				tx.WfTask.UpdatedBy.ColumnName().String(): username,
				tx.WfTask.UpdatedAt.ColumnName().String(): &now,
			}); err != nil {
				return nil, fmt.Errorf("failed to terminate task %s: %w", t.ID, err)
			}
			t.Status = string(enums.TaskStatusTerminated)
			t.EndedAt = &now
			t.EndReason = &endReason
			t.UpdatedBy = &username
			t.UpdatedAt = &now
		}
	}

	// 归档所有任务到历史表（批量插入，大会签实例免逐条往返）
	hiTasks := make([]*model.WfHiTask, 0, len(tasks))
	for _, task := range tasks {
		hiTasks = append(hiTasks, taskToHiTask(task))
	}
	if len(hiTasks) > 0 {
		if err := tx.WfHiTask.WithContext(ctx).CreateInBatches(hiTasks, archiveBatchSize); err != nil {
			return nil, fmt.Errorf("failed to archive tasks to history: %w", err)
		}
	}

	// 创建历史实例记录
	hiInstance := instanceToHiInstance(instance)
	hiInstance.Status = string(enums.InstanceStatusTerminated)
	hiInstance.UpdatedBy = &username
	hiInstance.UpdatedAt = &now
	hiInstance.EndReason = &reason
	hiInstance.Duration = &duration
	hiInstance.EndedAt = &now
	if err := tx.WfHiInstance.WithContext(ctx).Create(hiInstance); err != nil {
		return nil, fmt.Errorf("failed to archive instance to history: %w", err)
	}

	// 清理候选池 wf_task_assignee（避免孤儿）。清理失败随事务回滚：孤儿候选行
	// 没有补偿路径，warn-and-continue 会把已删任务的候选行永久留在池里
	taskIDs := make([]string, 0, len(tasks))
	for _, t := range tasks {
		taskIDs = append(taskIDs, t.ID)
	}
	if len(taskIDs) > 0 {
		if _, err := tx.WfTaskAssignee.WithContext(ctx).Where(tx.WfTaskAssignee.TaskID.In(taskIDs...)).Delete(); err != nil {
			return nil, fmt.Errorf("failed to clean wf_task_assignee: %w", err)
		}
	}

	// 删除原始任务记录
	if _, err := tx.WfTask.WithContext(ctx).Where(tx.WfTask.ProcessInstanceID.Eq(instance.ID)).Delete(); err != nil {
		return nil, fmt.Errorf("failed to delete original tasks: %w", err)
	}

	// 删除原始实例记录
	if _, err := tx.WfInstance.WithContext(ctx).Where(tx.WfInstance.ID.Eq(instance.ID)).Delete(); err != nil {
		return nil, fmt.Errorf("failed to delete original instance: %w", err)
	}

	return liveAssignees, nil
}
