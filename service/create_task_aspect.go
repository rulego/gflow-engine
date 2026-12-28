/*
 * Copyright 2025 The RuleGo Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package service

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/rulego/gflow-engine/utils/eltemplate"
	"github.com/rulego/gflow-engine/utils/lock"
	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cast"
)

var (
	// Compile-time check TaskCreator implements types.AroundAspect：节点守卫失败
	// 必须能跳过节点 OnMsg（Before 返回值无法阻止执行）。
	_ types.AroundAspect = (*TaskCreator)(nil)
	// Compile-time check TaskCreator implements types.AfterAspect.
	_ types.AfterAspect = (*TaskCreator)(nil)
)

type TaskCreator struct {
	instanceDAO    InstanceStore
	workflowEngine WorkflowEngine
}

// Order 切面执行顺序，值越高执行越晚。900 使其排在绝大多数切面之后。
func (aspect *TaskCreator) Order() int {
	return 900
}

// New 每条规则链使用独立的切面实例。
func (aspect *TaskCreator) New() types.Aspect {
	return &TaskCreator{
		workflowEngine: aspect.workflowEngine,
		instanceDAO:    aspect.instanceDAO,
	}
}

// Type 切面类型标识。
func (aspect *TaskCreator) Type() string {
	return "task_creator"
}

// endNodeDedupLock end 节点按实例去重的进程内键锁。LocalLock 非重入、带 TTL，
// 这里只用于 TryLock 抢占（抢不到即放弃），不存在重入/死锁问题；TTL 兜底防止
// 持锁方崩溃后锁永不释放（实例完成后 end 不应再执行，TTL 到期释放无副作用）。
var endNodeDedupLock = lock.DefaultKeyLock

// endDedupTTL end 去重锁 TTL：持锁方崩溃后兜底释放；须覆盖 CompleteProcessInstance
// 与 onCompleted 规则链（可能含 LLM 调用）的执行时长，锁先过期会让对端副本重复执行 end。
const endDedupTTL = 2 * time.Minute

// endDedupLocker 取 end 去重锁实现：宿主注入了分布式锁（多副本部署）则跨副本
// 生效，否则退回进程内 LocalLock（单机部署）。
func (aspect *TaskCreator) endDedupLocker() lock.Locker {
	if aspect.workflowEngine != nil {
		if l := aspect.workflowEngine.GetLocker(); l != nil {
			return l
		}
	}
	return endNodeDedupLock
}

func endNodeLockKey(instanceID string) string {
	return "bpm:end-dedup:" + instanceID
}

const endLockWatchdogMaxRenew = 10

// endLockWatchdogs 保存 end 去重锁的续期停止函数（key=lockVal）。
// 正常由 After 停止并删除；After 未执行时续期最多 endLockWatchdogMaxRenew 次
// 后退出并清理条目，锁由 TTL 到期释放。
var endLockWatchdogs sync.Map

func startEndLockWatchdog(locker lock.Locker, key, value string, ttl time.Duration) func() {
	extender, ok := locker.(lock.LockExtender)
	if !ok {
		return func() {}
	}
	stop := make(chan struct{})
	var once sync.Once
	stopFn := func() { once.Do(func() { close(stop) }) }
	endLockWatchdogs.Store(value, stopFn)
	go func() {
		ticker := time.NewTicker(ttl / 3)
		defer ticker.Stop()
		defer endLockWatchdogs.Delete(value)
		for i := 0; i < endLockWatchdogMaxRenew; i++ {
			select {
			case <-stop:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				renewed, err := extender.Extend(ctx, key, value, ttl)
				cancel()
				if err != nil {
					logrus.WithError(err).WithField("lockKey", key).
						Warn("end-node dedup: extend failed, will retry next tick")
					continue
				}
				if !renewed {
					logrus.WithField("lockKey", key).
						Error("end-node dedup: lock ownership lost, stop extending")
					return
				}
			}
		}
	}()
	return stopFn
}

// PointCut 确定此切面应用于哪些节点：TaskCreator 应用于所有节点；BPM 上下文
// 检查（metadata 中是否含 instance_id）放在 Before/After 内执行，便于在非 BPM
// 上下文（如编辑器测试、外部直接调用）跳过时输出 Debug 日志。
//
// 排除 fork/join 这类控制节点：它们的语义是"分发/合并"，本身不产生业务任务。
// join 节点会被每个父分支各 OnMsg 一次（第一次 TellCollect 返回 false 不放行，
// 第二次收齐才 TellSuccess），如果 aspect 给它们创建 wf_task，会产生永远停在
// Pending 的僵尸记录——因为第一次 OnMsg 不会触发 aspect.After 的 Complete。
func (aspect *TaskCreator) PointCut(ctx types.RuleContext, msg types.RuleMsg, relationType string) bool {
	nodeType := ctx.Self().Type()
	if nodeType == constants.NodeTypeFork || nodeType == constants.NodeTypeJoin {
		return false
	}
	// ccTask 节点自建逐用户抄送任务(approval_type=cc/status=completed/end_reason=cc)，
	// 若 aspect 再建一条 assignee=nil 的任务会产生审批类型错配(single)的幽灵记录，
	// 污染统计与审计。ccTask 的任务语义由节点自身负责，aspect 不介入。
	if nodeType == constants.TaskTypeCCTask {
		return false
	}
	// waitTask 节点自建并持有自己的等待任务行，aspect 不介入：Before 会在 Signal
	// 唤醒后的续跑重入时（metadata 无 task_id）重复建行，After 会把续流 TellSuccess
	// 当作任务完成、误把等待行标为完成。
	if nodeType == constants.NodeTypeWaitTask {
		return false
	}
	return true
}

// Around 在节点处理前执行：非用户任务节点抢 end 去重锁、更新 currentActivity、
// 创建 wf_task（用户任务的任务创建由节点自身负责）。建任务守卫失败时返回 false
// 跳过节点 OnMsg，避免终态/挂起竞态下继续执行下游副作用与建任务。
func (aspect *TaskCreator) Around(ctx types.RuleContext, msg types.RuleMsg, relationType string) (types.RuleMsg, bool) {
	// 非 BPM 上下文执行（如规则链测试运行、外部直接调用）时，metadata 中没有
	// instance_id，跳过当前活动节点更新与任务创建，避免用空 ID 触发无意义的 UPDATE
	instanceId := msg.GetMetadata().GetValue(constants.KeyInstanceID)
	if instanceId == "" {
		logrus.Debugf("TaskCreator.Around skipped: no instance_id in metadata, nodeId: %s", ctx.GetSelfId())
		return msg, true
	}
	// end 节点并发去重：并发 approve / fork-join 多分支恢复会让 end 被多次 OnMsg。
	// TryLock 按"首次执行"抢占：抢到者写入锁值并在 After 中执行完成实例等副作用；
	// 未抢到的重复执行直接跳过节点，保证 end 任务只创建一条、
	// CompleteProcessInstance / onCompleted 规则链只触发一次。
	if ctx.Self().Type() == types.NodeTypeEnd {
		lockVal, ok, err := aspect.endDedupLocker().TryLock(ctx.GetContext(), endNodeLockKey(instanceId), endDedupTTL)
		if err != nil {
			// 锁服务异常时放行执行，并写入非空 KeyEndExecLock，保证 After 完成实例归档。
			msg.GetMetadata().PutValue(constants.KeyEndExecLock, "end-dedup-unavailable")
			logrus.WithError(err).Warnf("end-node dedup TryLock error, allow execution without dedup, instanceId: %s", instanceId)
		} else if ok {
			msg.GetMetadata().PutValue(constants.KeyEndExecLock, lockVal)
			startEndLockWatchdog(aspect.endDedupLocker(), endNodeLockKey(instanceId), lockVal, endDedupTTL)
		} else {
			logrus.WithField("instanceId", instanceId).
				Info("TaskCreator.Around: duplicate end-node execution suppressed")
			return msg, false
		}
	}
	// 用户任务在其自身节点创建任务（失败走节点 TellFailure 链路），aspect 不介入
	if ctx.Self().Type() == constants.TaskTypeUserTask {
		return msg, true
	}
	data := msg.GetData()
	var name, desc string
	var nodeConfig types.Configuration
	if chainCtx, ok := ctx.RuleChain().(types.ChainCtx); ok {
		if ruleNode, ok := chainCtx.Definition().GetNode(ctx.GetSelfId()); ok {
			name = ruleNode.Name
			nodeConfig = ruleNode.Configuration
			if v, ok := ruleNode.GetAdditionalInfo(constants.KeyDescription); ok {
				desc = cast.ToString(v)
			}
		}
	}
	if err := aspect.setCurrentActivity(ctx.GetContext(), instanceId, ctx.GetSelfId()); err != nil {
		logrus.WithError(err).Errorf("update current activity error,instanceId: %s ,nodeId: %s", instanceId, ctx.GetSelfId())
	}
	// 恢复路径：metadata 里已有 task_id（由 RestoreProcessInstance 注入），
	// 说明该节点对应的 wf_task 已经存在（上次执行到一半被重启打断）。
	// 此时必须跳过 CreateTask，否则会产生重复 wf_task，且旧 task 永远停在 Pending。
	// 只有 task_id 属于当前节点才可跳过——上游节点（startTask/userTask）建行后
	// task_id 会沿消息传下来，残留值不能吞掉本节点的任务行。
	if existingTaskId := msg.GetMetadata().GetValue(constants.KeyTaskID); existingTaskId != "" {
		if t, err := aspect.workflowEngine.GetTaskService().GetTask(ctx.GetContext(), SystemActor(), existingTaskId); err == nil &&
			t != nil && t.TaskDefKey == ctx.GetSelfId() {
			return msg, true
		}
	}
	processId := msg.GetMetadata().GetValue(constants.KeyProcessID)
	// 记录任务
	createdAt := time.Now()
	task := &model.WfTask{
		ProcessInstanceID: &instanceId,
		ProcessID:         processId,
		TaskDefKey:        ctx.GetSelfId(),
		TaskType:          ctx.Self().Type(),
		Name:              name,
		Description:       &desc,
		Assignee:          nil,
		CreatedAt:         createdAt,
		CreatedBy:         constants.UserSystem,
		Status:            string(enums.TaskStatusPending),
		Variables:         &data,
		TenantID:          msg.GetMetadata().GetValue(constants.KeyTenantID),
	}
	// delay 任务建行时落到期时间：模板表达式只有此刻能求值，
	// 超期检测与救援据此判定
	if dueDate := delayTaskDueDate(ctx, msg, ctx.Self().Type(), nodeConfig, createdAt); dueDate != nil {
		task.DueDate = dueDate
	}
	// 节点自动创建任务：系统动作，操作人取 SystemActor
	if err := aspect.createNodeTask(ctx.GetContext(), task); err != nil {
		if isTerminalCreateTaskError(err) {
			logrus.WithError(err).WithFields(logrus.Fields{"instanceId": instanceId, "nodeId": ctx.GetSelfId()}).
				Info("TaskCreator.Around: instance no longer accepts tasks, skip node execution")
		} else {
			logrus.WithError(err).WithFields(logrus.Fields{"instanceId": instanceId, "nodeId": ctx.GetSelfId()}).
				Error("TaskCreator.Around: create task failed, skip node execution for inspection replay")
		}
		return msg, false
	}
	msg.GetMetadata().PutValue(constants.KeyTaskID, task.ID)
	return msg, true
}

// isTerminalCreateTaskError 实例已终态/不存在：不是故障，跳过节点即可。
func isTerminalCreateTaskError(err error) bool {
	return errors.Is(err, ErrTaskTerminated) ||
		errors.Is(err, ErrInstanceTerminal) ||
		errors.Is(err, ErrInstanceNotFound)
}

// createNodeTask 自动节点建任务：瞬时错误（实例状态读取失败/锁等待超时）短退避
// 重试两次；业务/终态错误直接返回，避免终态竞态下继续执行节点副作用。
func (aspect *TaskCreator) createNodeTask(ctx context.Context, task *model.WfTask) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * 150 * time.Millisecond)
		}
		_, err = aspect.workflowEngine.GetTaskService().CreateTask(ctx, SystemActor(), task)
		if err == nil {
			return nil
		}
		if isTerminalCreateTaskError(err) || IsUserError(err) || errors.Is(err, ErrStarterResubmitExists) {
			return err
		}
	}
	return err
}

// After 在节点处理后执行：完成任务；end 节点额外完成流程实例并触发
// onCompleted 规则链（经 KeyEndExecLock 去重，见 Before）。
func (aspect *TaskCreator) After(ctx types.RuleContext, msg types.RuleMsg, err error, relationType string) types.RuleMsg {
	// 非 BPM 上下文执行时跳过任务完成与流程实例完成逻辑（与 Before 对称）
	instanceId := msg.GetMetadata().GetValue(constants.KeyInstanceID)
	if instanceId == "" {
		logrus.Debugf("TaskCreator.After skipped: no instance_id in metadata, nodeId: %s", ctx.GetSelfId())
		return msg
	}
	// 与 Before 的 end 去重配对：只有抢到锁的首次执行才继续往下走（完成 end 任务、
	// 完成实例、触发 onCompleted 规则链）；重复执行没有锁值标记，直接跳过。
	if ctx.Self().Type() == types.NodeTypeEnd &&
		msg.GetMetadata().GetValue(constants.KeyEndExecLock) == "" {
		return msg
	}
	// 分支恢复"越过节点"续流：节点的任务早已完成，借它的出边只是为了把消息送进
	// join。按节点 ID 匹配，标记随消息传到下游也不影响别的节点
	if msg.GetMetadata().GetValue(constants.KeyForkResumeHop) == ctx.GetSelfId() {
		return msg
	}
	taskId := msg.GetMetadata().GetValue(constants.KeyTaskID)
	// 延时节点到点续流前先看一眼自己那行任务：恢复驱动会带着同一行重新计时并往下走，
	// 原驱动里还挂在计时器上的那遍执行到点时，任务行多半已经被恢复驱动处理完（终态，
	// 或随实例完结归档）。这遍执行再往下走，合流和后面的节点会被整体重跑一遍，所以
	// 就地停住。查任务出错时按原来的行为继续走。
	if ctx.Self().Type() == constants.NodeTypeDelay && taskId != "" && aspect.staleDelayContinuation(ctx, taskId) {
		logrus.WithField("instanceId", instanceId).WithField("nodeId", ctx.GetSelfId()).
			Info("TaskCreator.After: drop stale delay continuation, its task row was already settled by another drive")
		ctx.SetSkipTellNext(true)
		return msg
	}
	// 内部回调的显式操作人：优先沿用链执行 ctx 携带的身份（含租户，供租户校验/审计）；
	// ctx 无身份时按系统动作处理，并从链元数据补齐租户（租户校验依赖 TenantID）。
	internalActor := ActorFromCtx(ctx.GetContext())
	if internalActor.TenantID == "" {
		internalActor.TenantID = msg.GetMetadata().GetValue(constants.KeyTenantID)
	}
	// 非用户任务：将节点任务置为完成（用户任务由审批人显式完成后才走到 After）
	if ctx.Self().Type() != constants.TaskTypeUserTask {
		var variables map[string]interface{}
		if jsonData, err := msg.GetJsonData(); err == nil {
			if v, ok := jsonData.(map[string]interface{}); ok {
				variables = v
			}
		}
		// 更新任务完成
		// 引擎 aspect 调用 Complete 属于内部路径（节点自动推进），显式标记 CallingModeInternal
		// 避免误判为越权。
		// 链执行 ctx 不跟随原始请求取消：子流程完成后父 end 节点（及 fork-join 汇合）
		// 可能在请求返回后的异步续跑里执行归档，请求 ctx 已取消会让实例永久卡在
		// active（归档失败不发完成事件）。与 StartProcessInstanceByID 首驱复读的
		// WithoutCancel 同款处理：只剥离 cancel 信号，actor/租户/内部模式取值全保留。
		internalCtx := WithInternalCallingMode(context.WithoutCancel(ctx.GetContext()))
		if err := aspect.workflowEngine.GetTaskService().Complete(internalCtx, internalActor, taskId, variables); err != nil {
			// 延时在实例挂起期间到期：停住这一遍续流，否则下游节点会在挂起期间执行。
			// 由 resumeExpiredDelays 在唤醒时补上。只拦延时，其他节点类型停下后没有
			// 可靠的续接手段
			if ctx.Self().Type() == constants.NodeTypeDelay && aspect.instanceSuspended(ctx.GetContext(), instanceId) {
				logrus.WithField("instanceId", instanceId).WithField("nodeId", ctx.GetSelfId()).
					Info("TaskCreator.After: delay expired on suspended instance, hold until resumed")
				ctx.SetSkipTellNext(true)
				return msg
			}
			logrus.WithError(err).Errorf("complete task error, instanceId: %s, nodeId: %s", instanceId, ctx.GetSelfId())
			// 任务未完成不得继续下游（否则下游建任务/副作用越过未完成节点）；
			// 终态/并发完成由撤回/终止路径兜底，瞬时错误留待卡死巡检重驱动。
			ctx.SetSkipTellNext(true)
			return msg
		} else if len(variables) > 0 {
			// 节点产出（服务函数生成的单号、接口回执、AI 结论等）同步合并进实例变量：
			// 任务快照只挂在任务行上，业务侧与实例变量区读不到；合并是幂等的键覆盖，
			// 失败只记日志，不影响节点已完成的事实。
			// 消息载荷回带的引擎保留键由各自的专用路径维护，不并入实例变量
			output := nodeOutputForInstance(variables)
			if serr := aspect.workflowEngine.GetRuntimeService().SetProcessInstanceVariables(internalCtx, internalActor, instanceId, output); serr != nil {
				logrus.WithError(serr).Warnf("merge node output into instance variables error, instanceId: %s, nodeId: %s", instanceId, ctx.GetSelfId())
			}
		}
	}

	// 如果 relationType 等于 "Failure"：
	//   - 节点声明了 Failure 出边 = 设计者显式定义了失败分支（如 subProcess 子实例
	//     被终止 → 父流程经 Failure 边续跑下游），消息已沿边路由，【不】终止实例；
	//   - 无 Failure 出边 = 意外失败，消息将丢失、实例会永久卡死 → 终止实例留痕。
	//   - end 节点跳过该判定：它收到的 Failure 关系继承自上游失败节点（上游声明了
	//     Failure 边并路由到 end），按 end 正常完结处理，不得反判实例失败。
	if relationType == types.Failure && ctx.Self().Type() != types.NodeTypeEnd && !aspect.nodeHasFailureEdge(ctx, msg) {
		aspect.handleProcessInstanceFailure(ctx, msg, err)
	}
	if ctx.Self().Type() == types.NodeTypeEnd {
		lockVal := msg.GetMetadata().GetValue(constants.KeyEndExecLock)
		defer func() {
			// 续期必须覆盖 CompleteProcessInstance 与同步 onCompleted 的完整过程，结束后再停
			if stop, ok := endLockWatchdogs.LoadAndDelete(lockVal); ok {
				if fn, ok := stop.(func()); ok {
					fn()
				}
			}
			if err := aspect.endDedupLocker().Unlock(context.Background(), endNodeLockKey(instanceId), lockVal); err != nil {
				logrus.WithError(err).Debugf("end-node dedup unlock failed, instanceId: %s", instanceId)
			}
		}()
		// 链执行 ctx 不跟随原始请求取消：子流程完成后父 end 节点（及 fork-join 汇合）
		// 可能在请求返回后的异步续跑里执行归档，请求 ctx 已取消会让实例永久卡在
		// active（归档失败不发完成事件）。与 StartProcessInstanceByID 首驱复读的
		// WithoutCancel 同款处理：只剥离 cancel 信号，actor/租户/内部模式取值全保留。
		internalCtx := WithInternalCallingMode(context.WithoutCancel(ctx.GetContext()))
		runtimeSvc := aspect.workflowEngine.GetRuntimeService()
		// end 节点归档实例：操作人沿用链执行 ctx 身份（租户校验依赖其 TenantID）
		completedNow := true
		var processErr error
		if impl, ok := runtimeSvc.(*RuntimeServiceImpl); ok {
			completedNow, processErr = impl.completeProcessInstanceInternal(internalCtx, internalActor, instanceId, "")
		} else {
			processErr = runtimeSvc.CompleteProcessInstance(internalCtx, internalActor, instanceId, "")
		}
		if processErr != nil {
			logrus.WithError(processErr).Errorf("complete process instance error,instanceId: %s ,nodeId: %s", instanceId, ctx.GetSelfId())
			// 实例没归档成功就不算完成，不发完成事件
			return msg
		}
		if !completedNow {
			logrus.WithField("instanceId", instanceId).
				Debug("instance already completed; skip onCompleted re-trigger")
			return msg
		}
		// 审批流程完成后，触发关联的规则链
		aspect.triggerOnCompleted(ctx, msg, instanceId)
	}
	return msg
}

// instanceSuspended 实例是否挂起。读失败按"挂起"处理（fail-closed）：拦停的这一遍
// 是延时续流，误拦自愈——实例真在跑时延时行仍处等待态，宿主超期巡检最多约 90 秒
// 就会救援续流；反过来放行则下游会在挂起实例上执行，且唤醒救援会把同一延时再跑一遍。
// 实例行不存在（已删）按未挂起处理：没有要保护的实例，拦停没有意义。
func (aspect *TaskCreator) instanceSuspended(ctx context.Context, instanceID string) bool {
	if instanceID == "" {
		return false
	}
	inst, err := aspect.instanceDAO.Get(ctx, instanceID)
	if err != nil {
		return true
	}
	if inst == nil {
		return false
	}
	return inst.Status == string(enums.InstanceStatusSuspended)
}

func (aspect *TaskCreator) setCurrentActivity(ctx context.Context, processInstanceID, nodeID string) error {
	now := time.Now()
	var instance = &model.WfInstance{
		ID:              processInstanceID,
		UpdatedAt:       &now,
		CurrentActivity: &nodeID,
	}
	return aspect.instanceDAO.Update(ctx, instance)
}

// staleDelayContinuation 判断延时节点这遍执行是不是迟到的重复执行（是则调用方就地
// 停住，不再往下走）。任务行已是终态、或已随实例完结归档，都说明同一行已经被另一轮
// 驱动处理完。行的 taskDefKey 不是本节点时不判（上游残留的 task_id 不能拦住本节点
// 的正常执行）；除"查无此行"以外的查询错误也不判，保持原有行为。
func (aspect *TaskCreator) staleDelayContinuation(ctx types.RuleContext, taskId string) bool {
	t, err := aspect.workflowEngine.GetTaskService().GetTask(ctx.GetContext(), SystemActor(), taskId)
	if errors.Is(err, ErrNotFound) {
		return true
	}
	if err != nil {
		logrus.WithError(err).WithField("taskId", taskId).
			Debug("TaskCreator.After: delay task lookup failed, proceed as before")
		return false
	}
	if t.TaskDefKey != ctx.GetSelfId() {
		return false
	}
	return isTerminalTaskStatus(t.Status)
}

// handleProcessInstanceFailure 处理流程实例失败
func (aspect *TaskCreator) handleProcessInstanceFailure(ctx types.RuleContext, msg types.RuleMsg, err error) {
	instanceId := msg.GetMetadata().GetValue(constants.KeyInstanceID)
	if instanceId == "" {
		return
	}

	// 构建失败原因
	reason := "Process execution failed"
	if err != nil {
		reason = err.Error()
	}

	// 走完整终止链路（级联终止任务+归档+事件）：只改实例状态会把活跃任务留在
	// 候选人待办里（后续操作全被实例终态守卫拒绝），实例行也不归档
	internalCtx := WithInternalCallingMode(ctx.GetContext())
	actor := ActorFromCtx(internalCtx)
	if actor.TenantID == "" {
		actor.TenantID = msg.GetMetadata().GetValue(constants.KeyTenantID)
	}
	if terminateErr := aspect.workflowEngine.GetRuntimeService().TerminateProcessInstance(internalCtx, actor, instanceId, reason); terminateErr != nil {
		logrus.WithError(terminateErr).Errorf("Failed to terminate process instance: %s", instanceId)
	} else {
		logrus.Infof("Process instance terminated due to failure: %s, reason: %s", instanceId, reason)
	}
}

// triggerOnCompleted 审批流程完成后，触发关联的规则链
func (aspect *TaskCreator) triggerOnCompleted(ctx types.RuleContext, msg types.RuleMsg, instanceId string) {
	executor := aspect.workflowEngine.GetRuleChainExecutor()
	if executor == nil {
		return
	}
	processId := msg.GetMetadata().GetValue(constants.KeyProcessID)
	if processId == "" {
		return
	}
	process, err := aspect.workflowEngine.GetProcessService().Get(ctx.GetContext(), processId)
	if err != nil || process == nil || process.Ext == nil || *process.Ext == "" {
		return
	}

	var ext struct {
		OnCompleted *struct {
			ChainId string `json:"chainId"`
			Mode    string `json:"mode"`
		} `json:"onCompleted"`
	}
	if err := json.Unmarshal([]byte(*process.Ext), &ext); err != nil || ext.OnCompleted == nil || ext.OnCompleted.ChainId == "" {
		return
	}

	chainId := ext.OnCompleted.ChainId

	tenantID := msg.GetMetadata().GetValue(constants.KeyTenantID)
	if ext.OnCompleted.Mode == "sync" {
		start := time.Now()
		execErr := executor.Execute(chainId, msg)
		emitSPICallMetric(ctx.GetContext(), aspect.workflowEngine, "rule_chain_executor", "execute", tenantID, instanceId, "", "", time.Since(start), execErr)
		if execErr != nil {
			logrus.WithError(execErr).Errorf("trigger onCompleted rule chain error, chainId: %s, instanceId: %s", chainId, instanceId)
		}
	} else {
		start := time.Now()
		executor.ExecuteAsync(chainId, msg)
		emitSPICallMetric(ctx.GetContext(), aspect.workflowEngine, "rule_chain_executor", "execute_async", tenantID, instanceId, "", "", time.Since(start), nil)
	}
}

// nodeHasFailureEdge 判断当前失败节点在流程定义里是否声明了 Failure 出边。
// 有出边 = 设计者显式定义了失败分支（消息由 rulego 沿边路由到下游），实例继续；
// 无出边 = 意外失败，由调用方终止实例避免卡死。
// 定义读取失败时按"无出边"处理（fail-closed：宁可终止留痕，不可静默卡死）。
func (aspect *TaskCreator) nodeHasFailureEdge(ctx types.RuleContext, msg types.RuleMsg) bool {
	processId := msg.GetMetadata().GetValue(constants.KeyProcessID)
	if processId == "" {
		return false
	}
	process, err := aspect.workflowEngine.GetProcessService().Get(ctx.GetContext(), processId)
	if err != nil || process == nil {
		return false
	}
	selfId := ctx.GetSelfId()
	var doc struct {
		Metadata struct {
			Connections []struct {
				FromId string `json:"fromId"`
				ToId   string `json:"toId"`
				Type   string `json:"type"`
			} `json:"connections"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(process.DefinitionJSON), &doc); err != nil {
		return false
	}
	for _, conn := range doc.Metadata.Connections {
		if conn.FromId == selfId && conn.Type == types.Failure {
			return true
		}
	}
	return false
}

// delayTaskDueDate 计算 delay 任务行的到期时间（base + 时长）；非 delay 节点
// 或求不出时长时返回 nil，DueDate 留空。时长来源与 delay 节点自身口径一致：
// delayMs 优先（纯数字直取，模板表达式用消息上下文求值），兼容已废弃的
// periodInSeconds（×1000）。
func delayTaskDueDate(ctx types.RuleContext, msg types.RuleMsg, nodeType string, nodeConfig types.Configuration, base time.Time) *time.Time {
	if nodeType != constants.NodeTypeDelay {
		return nil
	}
	if ms, ok := delayDurationMs(ctx, msg, nodeConfig); ok {
		due := base.Add(time.Duration(ms) * time.Millisecond)
		return &due
	}
	logrus.Debugf("delay task due date unresolved, nodeId: %s", ctx.GetSelfId())
	return nil
}

// delayDurationMs 从节点配置解析延迟毫秒数：delayMs 纯数字直接取，模板表达式
// 按节点消息上下文求值后取整；均不可用时回退 periodInSeconds。解析失败返回 false。
func delayDurationMs(ctx types.RuleContext, msg types.RuleMsg, nodeConfig types.Configuration) (int64, bool) {
	delayMs := strings.TrimSpace(cast.ToString(nodeConfig["delayMs"]))
	if delayMs != "" {
		if v, err := strconv.ParseInt(delayMs, 10, 64); err == nil {
			return v, true
		}
		tmpl, err := eltemplate.NewTemplate(delayMs)
		if err != nil {
			return 0, false
		}
		rendered := strings.TrimSpace(tmpl.ExecuteAsString(ctx.GetEnv(msg, true)))
		if v, err := strconv.ParseInt(rendered, 10, 64); err == nil {
			return v, true
		}
		return 0, false
	}
	if seconds := cast.ToInt(nodeConfig["periodInSeconds"]); seconds > 0 {
		return int64(seconds) * 1000, true
	}
	return 0, false
}

// nodeOutputForInstance 节点产出里可并入实例变量的部分：引擎保留键由各自的专用路径
// 维护，消息载荷回带的同名键不并入。带保留键的整包会被变量校验拒绝，节点产出随之
// 整包丢失。只过滤返回的这一份，入参不动，下游节点还要读这些键。
func nodeOutputForInstance(variables map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(variables))
	for k, v := range variables {
		if !isReservedInstanceVariableKey(k) {
			out[k] = v
		}
	}
	return out
}
