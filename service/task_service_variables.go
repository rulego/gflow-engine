// This file contains task-variable management methods on TaskServiceImpl:
// GetTaskVariables, GetTaskVariable, SetTaskVariables / SetTaskVariable,
// and RemoveTaskVariable (each write path with its Internal variant).

package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	utils2 "github.com/rulego/gflow-engine/utils"
)

// GetTaskVariables 获取任务变量
func (s *TaskServiceImpl) GetTaskVariables(ctx context.Context, actor Actor, taskID string) (map[string]interface{}, error) {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return nil, fmt.Errorf("task ID cannot be empty")
	}

	// 获取任务
	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("failed to get task: %w", err)
	}

	if task == nil {
		return nil, fmt.Errorf("%w: task", ErrNotFound)
	}

	// 租户校验：非系统操作人必须与任务同租户（真实用户空租户 fail-closed；系统身份/
	// 无身份放行），跨租户按不存在处理，不泄露任务存在性。
	if u := GetUserFromCtx(ctx); u != nil && !IsSystemActor(u) && task.TenantID != u.TenantID {
		return nil, fmt.Errorf("%w: task", ErrNotFound)
	}

	vars, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return nil, err
	}
	// 发起人且无在办审批任务：h 键值不随任务变量读接口透出（待修改任务的快照
	// 可能带着审批人已填的 h 值）
	return s.stripStarterHiddenTaskVariables(ctx, actor, task, vars), nil
}

// stripStarterHiddenTaskVariables 任务变量读出口的发起人剔值（口径同实例读出口）。
// 任务行定位实例（经引擎读，含归档回退），实例 / 定义不可用时放行。
func (s *TaskServiceImpl) stripStarterHiddenTaskVariables(ctx context.Context, actor Actor, task *model.WfTask, vars map[string]interface{}) map[string]interface{} {
	if len(vars) == 0 || actor.UserID == "" || task == nil ||
		task.ProcessInstanceID == nil || *task.ProcessInstanceID == "" {
		return vars
	}
	instance := s.starterViewInstance(ctx, *task.ProcessInstanceID)
	if !starterViewRestrictedFor(ctx, s.taskDAO, instance, actor.UserID) {
		return vars
	}
	rules, loaded := starterHiddenRulesForInstance(ctx, s.workflowEngine, instance.TenantID, instance.ProcessID)
	if !loaded {
		return vars
	}
	stripped, _ := stripHiddenKeysForStarter(vars, rules)
	return stripped
}

// starterViewInstance 任务侧经引擎读变量所属实例（活表查不到回退归档表，同
// GetProcessInstance）；读取失败返回 nil（读出口按不剔放行）。
func (s *TaskServiceImpl) starterViewInstance(ctx context.Context, instanceID string) *model.WfInstance {
	if s.workflowEngine == nil {
		return nil
	}
	runtimeService := s.workflowEngine.GetRuntimeService()
	if runtimeService == nil {
		return nil
	}
	instance, err := runtimeService.GetProcessInstance(ctx, ActorFromCtx(ctx), instanceID)
	if err != nil {
		return nil
	}
	return instance
}

// GetTaskVariable 获取指定任务变量
func (s *TaskServiceImpl) GetTaskVariable(ctx context.Context, actor Actor, taskID, variableName string) (interface{}, error) {
	variables, err := s.GetTaskVariables(ctx, actor, taskID)
	if err != nil {
		return nil, err
	}

	value, exists := variables[variableName]
	if !exists {
		return nil, fmt.Errorf("%w: variable %s", ErrNotFound, variableName)
	}

	return value, nil
}

// authorizeTaskOperator 校验操作者是任务 assignee 且同租户（任务变量/操作鉴权，防篡改他人任务）
func (s *TaskServiceImpl) authorizeTaskOperator(ctx context.Context, task *model.WfTask) error {
	u := GetUserFromCtx(ctx)
	if u == nil {
		return fmt.Errorf("authentication required: %w", ErrPermissionDenied)
	}
	if task.TenantID != u.TenantID {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if task.Assignee == nil || *task.Assignee != u.UserID {
		return fmt.Errorf("only assignee can modify task: %w", ErrPermissionDenied)
	}
	return nil
}

// SetTaskVariables 设置任务变量
func (s *TaskServiceImpl) SetTaskVariables(ctx context.Context, actor Actor, taskID string, variables map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setTaskVariablesInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, variables)
	}
	ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, instanceID)
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setTaskVariablesInternal(ctx, scope, taskID, variables)
	})
}

func (s *TaskServiceImpl) setTaskVariablesInternal(ctx context.Context, scope *InstanceScope, taskID string, variables map[string]interface{}) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := s.authorizeTaskOperator(ctx, task); err != nil {
		return err
	}
	// 终态任务不再开放变量写：会签聚合在父任务收口时现读子票变量合并下传，
	// 投完票再改自己的票会污染下游路由数据；已完成任务改快照会让归档留痕失真。
	// 与 setAssignee 等变更入口的锁内终态复校同口径。
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, variables can no longer be modified: %w", task.Status, ErrConflict)
	}
	// 系统保留键不开放给办理人改写：reassign_* 是改派溯源标记（供宿主侧展示/
	// 审计，收回资格由收回路径的 assignee 判定保证，被改写会伪造/抹掉改派来源），
	// proxy_operator/proxy_time 是代审标记（被清除会让代审出的票重新取得收回
	// 资格），fallback_* 是审批人为空兜底留痕（伪造可骗过自动通过钩子），
	// _sequentialAssignees 是顺序审批推进缓存（被冲掉会卡死后续节点）。
	// 仅校验本次提交的键。
	for k := range variables {
		if isReservedTaskVariableKey(k) {
			return fmt.Errorf("variable %q is reserved by the engine: %w", k, ErrValidation)
		}
	}
	// 表单字段权限同口径校验：r/h 字段不得经变量接口改写（complete 提交侧
	// 已过滤，独立端点不设防即绕过通道）
	keys := make([]string, 0, len(variables))
	for k := range variables {
		keys = append(keys, k)
	}
	if err := s.rejectFormPermissionWrite(ctx, scope, task, keys...); err != nil {
		return err
	}
	// 合并而非整体替换：任务变量里存有引擎的运行时状态（如顺序审批的
	// _sequentialAssignees 缓存），整体覆盖会将其冲掉，后续推进丢失进度。
	// 损坏 JSON 按错误拒绝：静默清空会连带冲掉引擎运行时状态。
	merged, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	for k, v := range variables {
		merged[k] = v
	}
	return s.writeTaskVariables(ctx, taskDAO, task, merged)
}

// writeTaskVariables 序列化并落库合并后的任务变量。鉴权与保留键校验由调用方完成，
// 各写路径共享此处，保证 UpdatedBy/UpdatedAt 口径一致。
func (s *TaskServiceImpl) writeTaskVariables(ctx context.Context, taskDAO TaskStore, task *model.WfTask, merged map[string]interface{}) error {
	variablesJSON, err := utils2.ToJSON(merged)
	if err != nil {
		return fmt.Errorf("failed to serialize task variables: %w", err)
	}
	task.Variables = &variablesJSON
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	task.UpdatedBy = &username
	task.UpdatedAt = &now
	if err := taskDAO.Update(ctx, task); err != nil {
		return fmt.Errorf("failed to set task variables: %w", err)
	}
	return nil
}

// SetTaskVariable 设置指定任务变量
func (s *TaskServiceImpl) SetTaskVariable(ctx context.Context, actor Actor, taskID, variableName string, value interface{}) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.setTaskVariableInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, variableName, value)
	}
	ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, instanceID)
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.setTaskVariableInternal(ctx, scope, taskID, variableName, value)
	})
}

func (s *TaskServiceImpl) setTaskVariableInternal(ctx context.Context, scope *InstanceScope, taskID, variableName string, value interface{}) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := s.authorizeTaskOperator(ctx, task); err != nil {
		return err
	}
	// 终态任务不再开放变量写（与批量写入口同口径）
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, variables can no longer be modified: %w", task.Status, ErrConflict)
	}
	// 只校验被写的键：既有变量集含引擎保留键（如顺序审批推进缓存）属正常状态，
	// 整包校验会让带保留键的任务连任意新变量都写不进
	if isReservedTaskVariableKey(variableName) {
		return fmt.Errorf("variable %q is reserved by the engine: %w", variableName, ErrValidation)
	}
	// 表单字段权限同口径校验：r/h 字段不得经变量接口改写
	if err := s.rejectFormPermissionWrite(ctx, scope, task, variableName); err != nil {
		return err
	}
	merged, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	merged[variableName] = value
	return s.writeTaskVariables(ctx, taskDAO, task, merged)
}

// RemoveTaskVariable 删除任务变量
func (s *TaskServiceImpl) RemoveTaskVariable(ctx context.Context, actor Actor, taskID, variableName string) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	task, err := s.taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		return s.removeTaskVariableInternal(ctx, bareScope(s.taskDAO.Underlying()), taskID, variableName)
	}
	ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, instanceID)
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.removeTaskVariableInternal(ctx, scope, taskID, variableName)
	})
}

func (s *TaskServiceImpl) removeTaskVariableInternal(ctx context.Context, scope *InstanceScope, taskID, variableName string) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, taskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}
	if err := s.authorizeTaskOperator(ctx, task); err != nil {
		return err
	}
	// 终态任务不再开放变量删除（与批量写入口同口径）
	if isTerminalTaskStatus(task.Status) {
		return fmt.Errorf("task is %s, variables can no longer be modified: %w", task.Status, ErrConflict)
	}
	// 只校验被删除的键：既有变量集含引擎保留键（如顺序审批推进缓存）属正常状态，
	// 整包校验会让顺序审批任务删任何变量都报错；删除保留键本身才拒绝
	if isReservedTaskVariableKey(variableName) {
		return fmt.Errorf("variable %q is reserved by the engine: %w", variableName, ErrValidation)
	}
	// 表单字段权限同口径校验：r/h 字段不得经变量接口删除（删除即改写）
	if err := s.rejectFormPermissionWrite(ctx, scope, task, variableName); err != nil {
		return err
	}
	merged, err := ParseVariablesJSON(task.Variables)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrValidation, err)
	}
	delete(merged, variableName)
	return s.writeTaskVariables(ctx, taskDAO, task, merged)
}

// isReservedTaskVariableKey 引擎托管的任务变量键：办理人经 SetTaskVariables/
// RemoveTaskVariable 不得读写改名派溯源、代审标记、兜底留痕、加签留痕、转办
// 留痕、改派留痕与推进缓存。剥离键集与审批提交/流转出口共用
// isEngineReservedVarKey，外加顺序签推进缓存 _sequentialAssignees
// （推进依赖，剥离集刻意不含它）。
func isReservedTaskVariableKey(key string) bool {
	return constants.IsTaskMarkVarKey(key) || key == constants.KeySequentialAssignees
}
