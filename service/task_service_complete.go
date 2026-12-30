// This file contains task completion / approval methods on TaskServiceImpl:
// mergeVariables helper, CompleteWithApproval (and its Internal variant),
// the simpler Complete wrapper, and the Approve / Reject shortcuts.

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	utils2 "github.com/rulego/gflow-engine/utils"
)

// mergeVariables 合并任务变量。既有变量为合法 JSON 但非对象时（fork-join 后 end
// 节点的 variables 是 join 收集的分支消息数组）无法按键合并，跳过既有值只用新变量。
func (s *TaskServiceImpl) mergeVariables(existingVariables *string, newVariables map[string]interface{}) (*string, error) {
	if newVariables == nil {
		return existingVariables, nil
	}

	var merged map[string]interface{}

	// 解析现有变量
	if existingVariables != nil && *existingVariables != "" {
		var existing any
		if err := utils2.FromJSON(*existingVariables, &existing); err != nil {
			return nil, fmt.Errorf("failed to parse existing variables: %w", err)
		}
		if m, ok := existing.(map[string]interface{}); ok {
			merged = m
		} else {
			merged = make(map[string]interface{})
		}
	} else {
		merged = make(map[string]interface{})
	}

	// 合并新变量
	for key, value := range newVariables {
		merged[key] = value
	}

	// 序列化合并后的变量
	mergedJSON, err := utils2.ToJSON(merged)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize merged variables: %w", err)
	}

	return &mergedJSON, nil
}

// CompleteWithApproval 完成任务（带审批意见）
func (s *TaskServiceImpl) CompleteWithApproval(ctx context.Context, actor Actor, request *ApprovalRequest) error {
	// bindActorAPI：actor 绑进 ctx（内部管道读取身份/派发事件），未标记调用模式的
	// ctx 升级为 API 入口（缺身份时拒绝，而不是静默跳过校验）。
	// 引擎内部调用（create_task_aspect 等）以 WithInternalCallingMode 标记 ctx，
	// 纯系统上下文保持内部模式不变。
	ctx = bindActorAPI(ctx, actor)
	if request == nil {
		return fmt.Errorf("approval request cannot be nil")
	}
	if request.TaskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	// 读一次 task 用于解析 instanceID（廉价读）
	task, err := s.taskDAO.Get(ctx, request.TaskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}
	if task == nil {
		return s.errTaskMissing(ctx, actor, request.TaskID)
	}

	// 动作拦截器：事务前执行，可否决或改写请求内容。改写结果写进请求副本，
	// 不动调用方传入的 *ApprovalRequest。
	in := &ActionInput{
		Action:         taskActionOf(request),
		Task:           task,
		Actor:          actor,
		ApprovalResult: request.ApprovalResult,
		Variables:      request.Variables,
		Comment:        request.Comment,
		Attachments:    request.Attachments,
	}
	ran, err := s.interceptTaskAction(ctx, in)
	if err != nil {
		return err
	}
	if ran {
		rewritten := *request
		rewritten.Variables = in.Variables
		rewritten.Comment = in.Comment
		rewritten.Attachments = in.Attachments
		request = &rewritten
	}

	instanceID := ""
	if task.ProcessInstanceID != nil {
		instanceID = *task.ProcessInstanceID
	}
	if instanceID == "" {
		// 没有 instance 关联（孤儿任务）：无行可锁，用 bare scope 跑同样的逻辑；
		// 其 AfterCommit 回调在 bare scope 上立即内联执行（见 InstanceScope.AfterCommit）。
		scope := bareScope(s.taskDAO.Underlying())
		return s.completeWithApprovalInternal(ctx, scope, request)
	}
	if GetCallingMode(ctx) == CallingModeAPI {
		// 事务外预热模板 schema：事务内字段权限过滤命中 ctx 缓存，不再查宿主 resolver
		ctx = prewarmFormPolicySchemaForInstance(ctx, s.workflowEngine, instanceID)
	}
	return s.withInstanceTx(ctx, instanceID, func(scope *InstanceScope) error {
		return s.completeWithApprovalInternal(ctx, scope, request)
	})
}

// completeWithApprovalInternal 在已持有实例行锁的事务内执行 Complete 实际逻辑。
// 副作用（ExecuteNext）通过 scope.AfterCommit 推迟到事务提交后执行。
//
// 调用方必须通过 WithInstanceTx 进入；scope 内部 tx 是行锁事务的句柄。
func (s *TaskServiceImpl) completeWithApprovalInternal(ctx context.Context, scope *InstanceScope, request *ApprovalRequest) error {
	taskDAO := scope.Tasks()
	task, err := taskDAO.Get(ctx, request.TaskID)
	if err != nil {
		return fmt.Errorf("failed to get task: %w", err)
	}

	if task == nil {
		return fmt.Errorf("%w: task", ErrNotFound)
	}

	// 审批意图守卫：userTask 的普通完成不带审批结果，落库成 completed 而无
	// end_reason；节点计票只认 end_reason，会把这类完成判成拒绝并终止实例。
	// API 入口必须显式表达审批意图（approve/reject 或布尔 approved）；
	// 引擎内部调用（aspect 收尾、自动通过）不受限。
	if request.ApprovalResult == "" && GetCallingMode(ctx) == CallingModeAPI &&
		task.TaskType == constants.TaskTypeUserTask {
		return fmt.Errorf("%w: 审批任务不支持普通完成：请改用 approve/reject，或在 variables 中传布尔 approved 表达审批结果", ErrValidation)
	}

	// 幂等：任务已经 completed。
	// 内部调用（aspect 推进、节点回调）直接返回 nil 保持幂等，保证 client retry 安全；
	// API 路径（用户重复提交 / 并发抢占同一任务）必须返回 ErrTaskAlreadyCompleted，
	// 由控制器映射为 400。否则两个并发审批都会收到 200，与“同一任务只能被审批一次”
	// 的语义冲突（TestConcurrentApproval_OnlyOneSucceeds 即覆盖此场景）。
	if task.Status == string(enums.TaskStatusCompleted) {
		if GetCallingMode(ctx) == CallingModeAPI {
			return fmt.Errorf("task already completed: %w", ErrTaskAlreadyCompleted)
		}
		return nil
	}

	// Complete 与 Suspend 的竞态保护：管理员挂起实例时任务会被批量改成 Suspended，
	// 这里拒绝避免 aspect 在已挂起实例上推进 ExecuteNext 导致状态错乱。
	// 包一层 ErrConflict 让宿主映射 409（裸 error 会被当成 500"内部错误"）。
	if task.Status == string(enums.TaskStatusSuspended) {
		return fmt.Errorf("task is suspended, cannot complete until instance is resumed: %w", ErrConflict)
	}
	// Complete 与同节点清理的竞态保护：或签另一分支先通过（cancelSiblingActiveTasks）、
	// 会签/票签阈值达成（cancelRemainingCountersignSubTasks）、认领互斥都会把本任务置
	// Terminated。迟到的 complete 在锁内重读到的就是终态——放行会把已终止任务翻回
	// Completed+approved（审计失真）并二次触发 ExecuteNext。与实例级 ErrInstanceTerminal
	// 同口径，任何调用模式一律拒绝。
	if task.Status == string(enums.TaskStatusTerminated) {
		reason := ""
		if task.EndReason != nil {
			reason = *task.EndReason
		}
		return fmt.Errorf("%w (reason: %s), cannot complete", ErrTaskTerminated, reason)
	}
	// 发起人的「待修改」任务不是审批票：经本入口完成会被当成一次审批直接续流，
	// 绕过「修改后重新提交」；一律拒绝，任何调用模式都走 ResubmitReturned / AbandonReturned。
	if IsStarterResubmitTask(task) {
		return fmt.Errorf("%w: 该任务是退回给发起人的待修改任务，请使用重新提交或放弃", ErrValidation)
	}
	// Pending 是"还没轮到"（顺序会签未激活子任务、待认领池），放行会越序审批；
	// 仅拦 API——end/start 等系统节点任务初始即 Pending，After aspect 的内部
	// Complete 靠它收尾归档
	if task.Status == string(enums.TaskStatusPending) && GetCallingMode(ctx) == CallingModeAPI {
		return fmt.Errorf("task is pending, cannot complete until it is activated or claimed: %w", ErrConflict)
	}
	// 检查所属实例状态：API 路径拒绝挂起/终态实例上的用户操作。
	// WithInstanceTx 的终态闸在进回调前已拒绝全部终态实例，这里的
	// Terminated/Cancelled/Failed 分支正常不可达，属纵深防御（防未来出现绕过
	// WithInstanceTx 的直调路径）；Suspended 非终态、能进回调，本分支是 API
	// 拒绝挂起实例办理的权威位置。Completed 无需列内：end 节点是先完成尾任务
	// 再由 aspect 落实例终态，回调里见不到已 Completed 的实例
	if task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" {
		instance, instErr := scope.Instances().Get(ctx, *task.ProcessInstanceID)
		if instErr == nil && instance != nil {
			callingModeForInstanceCheck := GetCallingMode(ctx)
			blockForAPI := callingModeForInstanceCheck == CallingModeAPI
			if blockForAPI {
				switch instance.Status {
				case string(enums.InstanceStatusSuspended):
					return fmt.Errorf("process instance is suspended, cannot complete until instance is resumed: %w", ErrConflict)
				case string(enums.InstanceStatusTerminated),
					string(enums.InstanceStatusCancelled),
					string(enums.InstanceStatusFailed):
					return fmt.Errorf("process instance is already %s, cannot complete task: %w", instance.Status, ErrInstanceTerminal)
				}
			}
		}
	}

	// 检查任务是否已分配
	// 按 CallingMode 区分：API 入口下任何无 Assignee 的 userTask/ccTask 都必须先 claim；
	// engine 内部调用（completeInternal）不受此限制（aspect 调用合法）。
	// 会签/票签的聚合行是 active 但无 Assignee，会走到这里：与上方 pending 分支同哨兵、
	// 同措辞片段，宿主映射成同一条「任务尚未签收」提示（裸 error 会被当成 500）。
	if task.Assignee == nil || *task.Assignee == "" {
		if task.TaskType == constants.TaskTypeUserTask && GetCallingMode(ctx) == CallingModeAPI {
			return fmt.Errorf("task is not assigned, cannot complete until it is activated or claimed: %w", ErrConflict)
		}
	}

	// 检查当前用户是否有权限完成任务
	// API 入口必须校验 assignee；内部调用（CallingModeInternal，引擎 aspect 等）跳过校验。
	// CompleteWithApproval 入口已把未标记的 ctx 升级为 API 模式。
	callingMode := GetCallingMode(ctx)
	if callingMode == CallingModeAPI {
		// 操作人：bindActor 已把显式 actor 绑定进 ctx，直接读取
		operatorID := ""
		if u := GetUserFromCtx(ctx); u != nil {
			operatorID = u.UserID
		}
		if operatorID == "" {
			return ErrAuthenticationRequired
		}
		// 代审通道按双信号判定（proxyAuditFromCtx）：被代人标记 + proxy 事件来源。
		// 普通 approve/reject 即使 WorkflowAdmin 也走下方 assignee 校验，不隐式获得代审权。
		if proxyAuditFromCtx(ctx) {
			onBehalfOf := OnBehalfOfFromCtx(ctx)
			if task.Assignee == nil || *task.Assignee == "" {
				return fmt.Errorf("task has no assignee, cannot audit on behalf: %w", ErrValidation)
			}
			if *task.Assignee != onBehalfOf {
				return fmt.Errorf("task assigned to %s, on-behalf target %s: %w", *task.Assignee, onBehalfOf, ErrValidation)
			}
		} else if task.Assignee != nil && *task.Assignee != "" && *task.Assignee != operatorID {
			return fmt.Errorf("task assigned to %s, operator %s: %w", *task.Assignee, operatorID, ErrPermissionDenied)
		}
		// 租户隔离：有身份的操作人租户非空时任务必须同租户。
		// 仅靠 assignee 相等校验挡不住"无 assignee 的候选/抄送类任务被跨租户完成"；
		// 放在身份校验之后，保证无身份时仍返回 ErrAuthenticationRequired（fail-closed 语义不变）。
		if err := ensureTenantAccess(ctx, "task", task.TenantID); err != nil {
			return err
		}
	}

	// 动作附件校验链：开关/数量/大小/path 租户归属（不带附件直接放行）。
	// 放在委派归还分支之前——被委派人的 approve/reject 同样可携带凭证，
	// 校验不过整单拒绝，不产生半提交状态。
	if err := s.validateActionAttachments(ctx, scope, task, formPolicyActionForApprovalResult(request.ApprovalResult), request.Attachments); err != nil {
		return err
	}

	// 委派归还：被委派人(approve/reject)应把任务归还原审批人(Owner)，不直接完成流转。
	// delegatee 若直接 complete+advance，原 owner 将永不审查，因此走 resolveDelegatedApproval。
	// 代审与委派归还语义纠缠（Complete 会归还而非出票），入口与锁内双拦。
	// 引擎内部自动办理（如超时自动通过/拒绝）直接落票，不归还给原审批人。
	if task.Owner != nil && *task.Owner != "" && GetCallingMode(ctx) != CallingModeInternal {
		if proxyAuditFromCtx(ctx) {
			return fmt.Errorf("%w: 任务协办中，暂不支持代审", ErrValidation)
		}
		return s.resolveDelegatedApproval(ctx, scope, task, request)
	}

	// 加签守卫：主任务（无 ParentID）存在未决加签子任务时不能直接完成。
	// 否则审批人加签后又自己点通过，主任务会被直接完成并流转——加签人从未参与
	// （实例 completed，加签待办被归档吞掉）。
	// 加签人必须先审；全部子任务完成后原审批人再通过。
	// 不适用于会签/票签子任务路径（它们带 ParentID，在下方分支按阈值判定）。
	// 查询失败必须拒绝完成（fail-closed），否则守卫被静默绕过。
	// 子任务行集在下方合并变量处复用（加签收口并入子票），不重复查库。
	var mainSubTasks []*model.WfTask
	if task.ParentID == nil || *task.ParentID == "" {
		subs, serr := taskDAO.GetByParentID(ctx, task.ID)
		if serr != nil {
			return fmt.Errorf("failed to check pending add-sign sub-tasks: %w", serr)
		}
		mainSubTasks = subs
		for _, st := range subs {
			if st == nil {
				continue
			}
			if st.Status == string(enums.TaskStatusActive) || st.Status == string(enums.TaskStatusPending) ||
				st.Status == string(enums.TaskStatusSuspended) {
				signer := ""
				if st.Assignee != nil {
					signer = *st.Assignee
				}
				return fmt.Errorf("task has pending add-sign sub-tasks (signer %s); wait for all signers before completing: %w", signer, ErrTaskNotClaimable)
			}
		}
	}

	// 合并变量（API 审批按表单字段权限过滤：只读/隐藏字段不允许审批人覆盖）
	reqVars := request.Variables
	if callingMode == CallingModeAPI {
		filtered, ferr := s.filterVariablesByFormPermissions(ctx, scope, task, formPolicyActionForApprovalResult(request.ApprovalResult), request.Variables)
		if ferr != nil {
			return ferr
		}
		reqVars = filtered
		stripClientReservedVars(reqVars)
	}
	// 加签子票变量并入（单任务加签收口）：原审批人直批走主路径，此前只带
	// 自己的快照下传，加签人改过的表单值不会流向下游。先并子票、后叠本次
	// 提交——原审批人最后表态，其改动不被子票旧值盖回。会签/票签父任务在
	// 下方子任务分支聚合，此处不重复。
	if len(mainSubTasks) > 0 {
		if err := s.mergeCountersignSubTaskVariables(ctx, scope, task); err != nil {
			return err
		}
	}
	mergedVariables, err := s.mergeVariables(task.Variables, reqVars)
	if err != nil {
		return fmt.Errorf("failed to merge variables: %w", err)
	}
	// 同步局部 task.Variables 为合并后的值：下方 ExecuteNext 下传读 task.Variables，
	// 若不同步，会下传审批前的旧变量(审批人提交的覆盖值丢失)。
	task.Variables = mergedVariables

	// 代审留痕：proxy_operator/proxy_time 写入任务变量（callingMode 必须 API——
	// 代审后的 ExecuteNext 沿用本 ctx，下游 autoApprove 等 internal 路径不得被打标记）。
	// 标记只留在任务行上，随 hi_task 归档存续；流转出口由 stripReservedTaskVars 剥离
	if callingMode == CallingModeAPI && proxyAuditFromCtx(ctx) {
		operatorID := ""
		if u := GetUserFromCtx(ctx); u != nil {
			operatorID = u.UserID
		}
		marked, mErr := proxyMarkVariables(mergedVariables, operatorID, time.Now())
		if mErr != nil {
			return mErr
		}
		mergedVariables = marked
		task.Variables = mergedVariables
	}

	// 创建更新任务对象，只更新必要字段
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	now := time.Now()
	updatedTask := &model.WfTask{
		ID:        task.ID,
		Status:    string(enums.TaskStatusCompleted), // 更新任务状态
		Variables: mergedVariables,
		UpdatedAt: &now,
		EndedAt:   &now,
		UpdatedBy: &username,
	}
	// 处理时长（毫秒）：以任务创建时间为起点。created_at 在 gorm autoCreateTime 路径下
	// 必然存在；created_at 零值时兜底返回 0，避免负数 duration 污染历史归档。
	updatedTask.Duration = completedTaskDuration(task.CreatedAt, now)

	if request.ApprovalResult != "" {
		endReason := string(request.ApprovalResult)
		updatedTask.EndReason = &endReason
	}

	if request.Comment != "" {
		updatedTask.Comment = &request.Comment
	}

	// 保存任务更新
	if err := taskDAO.Update(ctx, updatedTask); err != nil {
		return fmt.Errorf("failed to complete task: %w", err)
	}
	// 内部调用绕过协办归还直接完成时，一并清掉协办关系，避免归档任务仍被标成协办中。
	if task.Owner != nil && *task.Owner != "" && callingMode == CallingModeInternal {
		qa := taskDAO.Underlying().WfTask
		if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).Updates(map[string]interface{}{
			"owner": nil, "delegate_from": nil, "delegate_reason": nil, "delegate_time": nil,
		}); err != nil {
			return fmt.Errorf("failed to clear delegated state on internal completion: %w", err)
		}
	}

	// 审批意见同事务落评论表：task.Comment 只是快照字段，评论表才能在任务
	// 归档后继续查询完整时间线
	commentOperator := ""
	if u := GetUserFromCtx(ctx); u != nil {
		commentOperator = u.UserID
	}
	commentAt := time.Now()
	if err := s.recordApprovalCommentAt(ctx, scope, task, commentOperator, request.Comment, request.Attachments, commentAt); err != nil {
		return fmt.Errorf("failed to record approval comment: %w", err)
	}

	// 代审系统评论落 wf_task_comment：operator=代审管理员，随票（票面归被代人）归档
	if callingMode == CallingModeAPI && proxyAuditFromCtx(ctx) {
		onBehalfOf := OnBehalfOfFromCtx(ctx)
		action := "通过"
		if request.ApprovalResult == enums.ApprovalResultRejected {
			action = "驳回"
		}
		sys := fmt.Sprintf("代审：管理员 %s 代 %s %s该审批",
			s.displayUserName(ctx, task.TenantID, commentOperator), s.displayUserName(ctx, task.TenantID, onBehalfOf), action)
		// 代审系统行不带附件（附件已随上方本人意见行落库），且落行时间锚定本人
		// 意见行 +1ms：时间线意见源取同任务最早行，系统行必须排在本人意见之后。
		// 不能用更早捕获的 now 偏移——本人行写入耗时可能超过 1ms，反而让系统行超前
		if err := s.recordApprovalCommentAt(ctx, scope, task, commentOperator, sys, nil, commentAt.Add(time.Millisecond)); err != nil {
			return fmt.Errorf("failed to record proxy audit comment: %w", err)
		}
	}

	// 审批通过 → 通知发起人进度（发起人不能只在驳回/终止时收到通知，
	// 通过方向也要可见）。仅在 API 审批路径派发，避免内部自动完成（ccTask 等）刷通知；
	// 事务提交后才派发（AfterCommit），回滚不产生幽灵通知。
	if request.ApprovalResult == enums.ApprovalResultApproved && callingMode == CallingModeAPI &&
		task.ProcessInstanceID != nil && *task.ProcessInstanceID != "" &&
		s.workflowEngine != nil && s.workflowEngine.GetTaskEventListener() != nil {
		if instance, iErr := scope.Instances().Get(ctx, *task.ProcessInstanceID); iErr == nil && instance != nil && instance.StartUserID != "" {
			approverID := ""
			if u := GetUserFromCtx(ctx); u != nil {
				approverID = u.UserID
			}
			// 自审（发起人批准自己的流程）无需自我通知
			if instance.StartUserID != approverID {
				evtInst := *task.ProcessInstanceID
				evt := TaskEvent{
					Type:                TaskEventApproved,
					TaskID:              task.ID,
					TaskDefKey:          task.TaskDefKey,
					InstanceID:          evtInst,
					ProcessID:           task.ProcessID,
					TenantID:            instance.TenantID,
					ProcessName:         instance.Name,
					StartUserID:         instance.StartUserID,
					InstanceStatusAfter: instance.Status,
					TaskName:            task.Name,
					ToUsers:             []string{instance.StartUserID},
					FromUser:            approverID,
					Source:              EventSourceFromCtx(ctx),
					Reason:              request.Comment,
					Timestamp:           time.Now(),
				}
				if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
					return err
				}
			}
		}
	}
	// 如果子任务都完成，则更新主流程状态（已被 instance 行锁串行化保护）。
	if task.ParentID != nil && *task.ParentID != "" {
		approvalRuleStr := s.getApprovalRuleString(task.ApprovalRule)
		rule, err := s.parseCountersignRule(approvalRuleStr)
		if err != nil {
			return fmt.Errorf("%w: parse approval rule: %v", ErrCountersignRule, err)
		}

		if task.TaskType == constants.TaskTypeUserTask {
			// 早期一票否决：仅"全员会签"(CountersignTypeAll)——一人 reject 注定不通过，可立即结束父任务。
			// 阈值类(Any/Majority/Percent/Count，如票签 vote)不适用：少数 reject 不终止，落入下方 rule 阈值判定。
			// 注：子任务完成后不重新触发 OnMsg，故此分支承担 userTask 一票否决的触发职责。
			// 加签子票挂在带 assignee 的原审批任务下（不是会签聚合父行）：否决不能
			// 直接替原审批人定局，与下方完成分支同口径等原审批人表态。
			if request.ApprovalResult == enums.ApprovalResultRejected && enums.CountersignType(rule.Type) == enums.CountersignTypeAll {
				parentTask, perr := taskDAO.Get(ctx, *task.ParentID)
				if perr != nil {
					return fmt.Errorf("failed to load parent task for early veto: %w", perr)
				}
				if parentTask != nil &&
					(parentTask.Assignee == nil || *parentTask.Assignee == "") &&
					parentTask.Status != string(enums.TaskStatusCompleted) {
					// 先校验父任务变量：损坏数据 fail-closed，回滚事务。
					// merge 会把 variables 重建为合法 JSON，放在校验前会掩盖损坏。
					vars, err := ParseVariablesJSON(parentTask.Variables)
					if err != nil {
						return fmt.Errorf("failed to parse parent task variables on early veto: %w", err)
					}
					now := time.Now()
					parentTask.Status = string(enums.TaskStatusCompleted)
					parentTask.EndedAt = &now
					parentTask.Duration = completedTaskDuration(parentTask.CreatedAt, now)
					endReason := string(enums.ApprovalResultRejected)
					parentTask.EndReason = &endReason
					if err := s.mergeCountersignSubTaskVariables(ctx, scope, parentTask); err != nil {
						return err
					}
					if err := taskDAO.Update(ctx, parentTask); err != nil {
						return fmt.Errorf("failed to update parent task on early veto: %w", err)
					}
					// merge 后重新解析：ExecuteNext 必须带上子任务的 approved/comment
					// （与下方完成分支一致），否则下游路由看不到否决结果
					vars, err = ParseVariablesJSON(parentTask.Variables)
					if err != nil {
						return fmt.Errorf("failed to re-parse parent task variables after merge on early veto: %w", err)
					}
					vars = stripReservedTaskVars(vars)
					parentInst := parentTask.ProcessInstanceID
					parentKey := parentTask.TaskDefKey
					// 父任务已定局，剩余未决子任务一并终止，否则留下幽灵待办且 fork 分支凑不齐
					if cerr := s.cancelRemainingCountersignSubTasks(ctx, scope, parentTask.ID); cerr != nil {
						return fmt.Errorf("failed to cancel remaining sub-tasks after early veto: %w", cerr)
					}
					// 孤儿任务无实例可驱动，无可注册的流转副作用
					if parentInst != nil {
						scope.AfterCommit(func() error {
							s.driveAfterCommit(ctx, *parentInst, parentKey, vars)
							return nil
						})
					}
				}
				return nil
			}
			isCompleted, approved, err := s.checkCountersignSubTaskCompletionInternal(ctx, scope, *task.ParentID, approvalRuleStr)
			if err != nil {
				return fmt.Errorf("failed to check countersign completion: %w", err)
			}
			if isCompleted {
				parentTask, perr := taskDAO.Get(ctx, *task.ParentID)
				if perr != nil {
					return fmt.Errorf("failed to load parent task for completion: %w", perr)
				}
				if parentTask != nil {
					// 加签语义（父任务自身有 assignee）：子任务全部完成还不够——
					// 原审批人自己的批准是必要条件。若子任务批完即完成父任务并流转，
					// 原审批人的审批会被静默跳过（反向绕过）。等原审批人随后通过时，
					// 加签守卫（子任务已全部完成）放行，节点才真正结束。
					if parentTask.Assignee != nil && *parentTask.Assignee != "" &&
						parentTask.Status != string(enums.TaskStatusCompleted) {
						logrus.WithFields(logrus.Fields{
							"parentTaskID": *task.ParentID,
							"signer":       task.Assignee,
						}).Info("all add-sign sub-tasks completed; waiting for original assignee approval before node completion")
						return nil
					}
					// 二次确认：行锁保护下再次检查父任务是否已被并发分支完成
					if parentTask.Status == string(enums.TaskStatusCompleted) {
						logrus.WithField("parentTaskID", *task.ParentID).Warn("Countersign parent already completed by concurrent branch, skip duplicate ExecuteNext")
						return nil
					}
					now := time.Now()
					parentTask.Status = string(enums.TaskStatusCompleted)
					parentTask.EndedAt = &now
					parentTask.Duration = completedTaskDuration(parentTask.CreatedAt, now)
					if approved {
						endReason := string(enums.ApprovalResultApproved)
						parentTask.EndReason = &endReason
					} else {
						endReason := string(enums.ApprovalResultRejected)
						parentTask.EndReason = &endReason
					}
					if err := s.mergeCountersignSubTaskVariables(ctx, scope, parentTask); err != nil {
						return err
					}
					if err := taskDAO.Update(ctx, parentTask); err != nil {
						return fmt.Errorf("failed to update parent task on countersign completion: %w", err)
					}
					// 阈值达成即终止：会签/票签父任务完成后，同父节点下仍未投票的
					// active/pending 子任务必须一并终止（置 Terminated + 注明原因）。
					// 否则这些"幽灵待办"会永远留在审批人列表里：点同意返回 200 但
					// 无任何效果，审批记录也失真（投票发生在节点结束后）。
					if cerr := s.cancelRemainingCountersignSubTasks(ctx, scope, parentTask.ID); cerr != nil {
						return fmt.Errorf("failed to cancel remaining countersign sub-tasks: %w", cerr)
					}
					vars, err := ParseVariablesJSON(parentTask.Variables)
					if err != nil {
						return fmt.Errorf("failed to parse parent task variables on countersign completion: %w", err)
					}
					// 子任务（可能被代审）的标记键不随父任务变量下传
					vars = stripReservedTaskVars(vars)
					parentInst := parentTask.ProcessInstanceID
					parentKey := parentTask.TaskDefKey
					// 孤儿任务无实例可驱动，无可注册的流转副作用
					if parentInst != nil {
						scope.AfterCommit(func() error {
							s.driveAfterCommit(ctx, *parentInst, parentKey, vars)
							return nil
						})
					}
				}
				return nil
			}
			// 阈值未达、节点未定局：普通自投驳回本人自知，代审驳回必须让被代审人
			// 知情，不能等节点定局才可见。ToUsers 留空——宿主的代审定向通知按
			// OnBehalfOf 发给被代审人，不进逐用户循环，避免误发"流程已驳回"
			if proxyAuditFromCtx(ctx) && request.ApprovalResult == enums.ApprovalResultRejected &&
				task.ProcessInstanceID != nil && s.workflowEngine != nil && s.workflowEngine.GetTaskEventListener() != nil {
				evtTaskID := task.ID
				evtDefKey := task.TaskDefKey
				evtInstance := *task.ProcessInstanceID
				evtProcessID := task.ProcessID
				evtTenantID := task.TenantID
				evtTaskName := task.Name
				evtComment := request.Comment
				evtFrom := commentOperator
				evtOnBehalf := OnBehalfOfFromCtx(ctx)
				// 该事件仅在节点未定局时派发，实例必为运行中；流程名/发起人一并
				// 携带，listener 免回查
				evtProcessName, evtStartUser := "", ""
				if inst, iErr := scope.Instances().Get(ctx, evtInstance); iErr == nil && inst != nil {
					evtProcessName = inst.Name
					evtStartUser = inst.StartUserID
				}
				evt := TaskEvent{
					Type:                TaskEventRejected,
					TaskID:              evtTaskID,
					TaskDefKey:          evtDefKey,
					InstanceID:          evtInstance,
					ProcessID:           evtProcessID,
					TenantID:            evtTenantID,
					ProcessName:         evtProcessName,
					StartUserID:         evtStartUser,
					InstanceStatusAfter: string(enums.InstanceStatusActive),
					TaskName:            evtTaskName,
					FromUser:            evtFrom,
					OnBehalfOf:          evtOnBehalf,
					Reason:              evtComment,
					Comment:             evtComment,
					Timestamp:           time.Now(),
				}
				if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
					return err
				}
			}
			return nil
		}
		return nil
	}

	// 如果是userTask节点，则通知下一个节点/或者userTask节点，做是否都审批完检查
	if task.TaskType == constants.TaskTypeUserTask {
		// 或签：任一完成即节点完成，即时终止同节点其他活跃候选任务，避免幽灵待办
		if task.ApprovalType == string(enums.ApprovalTypeAny) {
			if cerr := s.cancelSiblingActiveTasks(ctx, scope, task); cerr != nil {
				return fmt.Errorf("failed to cancel sibling tasks after or-sign completion: %w", cerr)
			}
		}
		vars, err := ParseVariablesJSON(task.Variables)
		if err != nil {
			return err
		}
		// 代审标记不下传：下一节点任务的变量快照来自这里
		vars = stripReservedTaskVars(vars)
		inst := task.ProcessInstanceID
		key := task.TaskDefKey
		// 孤儿任务无实例可驱动，无可注册的流转副作用
		if inst != nil {
			scope.AfterCommit(func() error {
				s.driveAfterCommit(ctx, *inst, key, vars)
				return nil
			})
		}
	}

	return nil
}

// mergeCountersignSubTaskVariables 把已审批会签/票签子任务的变量合并进 parentTask.Variables。
// 流转前 ExecuteNext 的 vars 取自 parentTask.Variables，原为创建快照、不含子任务审批写入的
// approved/comment，导致会签节点后的 switch(msg.approved) 等条件路由拿不到审批结果。
// 这里在父任务完成时聚合所有已审批(EndReason 非空)子任务的变量，写回 parentTask.Variables。
//
// 合并按三方合并口径：子票继承的创建快照里未修改的键不参与覆盖——逐键盲覆盖
// 会让未投票子票/未改字段的子票用创建时的旧值盖掉他人已改的值（加签子票
// 创建序在前必被覆盖即此病灶）。同一键被多张子票修改时按投票时间后投者赢。
// 查询/序列化失败返回错误让调用方回滚（fail-closed）：吞错会让父任务带着
// 未聚合的变量定局流转，审批结果不进下游路由；父任务变量损坏同样返回错误，
// 按空基线合并会丢失基线键并让未改字段的子票旧值盖掉他人已改的值。单张
// 子票 JSON 损坏只跳过该票并告警（父任务变量承载全单数据，不能因一张坏票
// 整体卡死）。
func (s *TaskServiceImpl) mergeCountersignSubTaskVariables(ctx context.Context, scope *InstanceScope, parentTask *model.WfTask) error {
	if parentTask == nil {
		return nil
	}
	base, perr := ParseVariablesJSON(parentTask.Variables)
	if perr != nil {
		return fmt.Errorf("failed to parse parent task variables on countersign completion: %w", perr)
	}
	if base == nil {
		base = map[string]interface{}{}
	}
	merged := make(map[string]interface{}, len(base))
	for k, v := range base {
		merged[k] = v
	}
	// 父任务自身的留痕键（如审批人为空兜底写入的 fallback_*）是合法归档数据，
	// 先快照：子票的保留键属于子票自己的票不许合并，但父行自身的留痕要在
	// 剥离后回填——与单任务节点归档自身变量的口径一致
	parentOwned := make(map[string]interface{}, len(constants.ReservedVars))
	for k, v := range merged {
		if isEngineReservedVarKey(k) {
			parentOwned[k] = v
		}
	}
	subTasks, err := scope.Tasks().GetByParentID(ctx, parentTask.ID)
	if err != nil {
		return fmt.Errorf("failed to list countersign sub-tasks for variable merge: %w", err)
	}
	// 按投票时间稳定排序，同键多票修改时后投的票赢；无结束时间的行排最后
	sort.SliceStable(subTasks, func(i, j int) bool {
		ei, ej := subTasks[i].EndedAt, subTasks[j].EndedAt
		if ei != nil && ej != nil {
			return ei.Before(*ej)
		}
		return ei != nil && ej == nil
	})
	for _, st := range subTasks {
		if st.EndReason == nil || st.Variables == nil || *st.Variables == "" {
			continue
		}
		sv, serr := ParseVariablesJSON(st.Variables)
		if serr != nil {
			logrus.WithError(serr).WithField("taskId", st.ID).
				Warn("countersign sub-task variables corrupted; skipped in merge")
			continue
		}
		for k, v := range sv {
			bv, inBase := base[k]
			// 键值与创建快照一致 = 子票未改此键，不覆盖（保住其他子票的修改）；
			// 新增键或修改键才写入
			if inBase && bytes.Equal(snapshotValueBytes(bv), snapshotValueBytes(v)) {
				continue
			}
			merged[k] = v
		}
	}
	// 代审/兜底/加签/转办/改派标记属于子任务自己的票，不合并进父任务：父行沾上
	// 会被时间线误标（如把子票的转办渲染到会签节点本体），也不再向任何
	// 流转出口泄漏（出口另有 stripReservedTaskVars 兜底）
	stripEngineReservedVars(merged)
	for k, v := range parentOwned {
		merged[k] = v
	}
	out, err := json.Marshal(merged)
	if err != nil {
		return fmt.Errorf("failed to serialize merged countersign variables: %w", err)
	}
	str := string(out)
	parentTask.Variables = &str
	return nil
}

// proxyMarkVariables 在任务变量上写入代审标记（proxy_operator/proxy_time）。
// 纯逻辑不触 DAO；解析失败按损坏数据拒绝——标记丢失的代审票会被 recall 守卫放行。
func proxyMarkVariables(vars *string, operator string, now time.Time) (*string, error) {
	m, err := ParseVariablesJSON(vars)
	if err != nil {
		return nil, fmt.Errorf("failed to parse task variables for proxy mark: %w", err)
	}
	m[constants.VarsProxyOperator] = operator
	m[constants.VarsProxyTime] = now.Format(constants.TimeFormatLayout)
	out, err := utils2.ToJSON(m)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize proxy mark: %w", err)
	}
	return &out, nil
}

// isEngineReservedVarKey 判断任务变量键是否属于引擎保留集：任务级保留标记
// 注册表（含 reassign_* 前缀族）。审批提交剥离（stripEngineReservedVars）、
// 流转出口剥离（stripReservedTaskVars）与变量接口禁写（isReservedTaskVariableKey）
// 共用本口径，不得各自维护键集。
func isEngineReservedVarKey(key string) bool {
	return constants.IsTaskMarkVarKey(key)
}

// stripEngineReservedVars 就地剥除审批提交变量里的引擎保留键，防伪造代审
// 留痕或预埋兜底标记骗过自动通过钩子。
func stripEngineReservedVars(vars map[string]interface{}) {
	if vars == nil {
		return
	}
	for k := range vars {
		if isEngineReservedVarKey(k) {
			delete(vars, k)
		}
	}
}

// stripClientReservedVars 调用方提交变量的入口剥离：引擎保留键之外再剥顺序签推进
// 缓存 _sequentialAssignees。推进取各任务里最长的名单（sequentialAssigneesFrom），
// 办理人经审批或重新提交接口带上加长、换人的名单，即可指定后续由谁审批。缓存只由
// 引擎建任务时写入，流转出口（stripReservedTaskVars）必须保留，故不并入共用键集。
func stripClientReservedVars(vars map[string]interface{}) {
	stripEngineReservedVars(vars)
	delete(vars, constants.KeySequentialAssignees)
}

// isFlowStrippedReservedVarKey 流转出口剥离的任务级保留标记：注册表 TaskMark
// 且 Stripped 的键；_starter 组织快照 Stripped=false 需沿旗下传，不在剥离集。
func isFlowStrippedReservedVarKey(key string) bool {
	spec, ok := constants.ReservedVarSpecOf(key)
	return ok && spec.TaskMark && spec.Stripped
}

// stripReservedTaskVars 流转出口剥离引擎保留标记键：标记只随任务行归档，
// 下传会误标时间线、误拦收回，还会把下游"审批人恰为发起人"的常规任务
// 骗进兜底自动通过。无标记时原样返回。
func stripReservedTaskVars(m map[string]interface{}) map[string]interface{} {
	found := false
	for k := range m {
		if isFlowStrippedReservedVarKey(k) {
			found = true
			break
		}
	}
	if !found {
		return m
	}
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		if !isFlowStrippedReservedVarKey(k) {
			out[k] = v
		}
	}
	return out
}

// resolveDelegatedApproval 处理被委派人(approve/reject)的归还：不完成 task、不流转，
// 把 assignee 还原为 Owner 并清空 Owner，合并 delegatee 的意见到变量供原审批人参考。
func (s *TaskServiceImpl) resolveDelegatedApproval(ctx context.Context, scope *InstanceScope, task *model.WfTask, request *ApprovalRequest) error {
	taskDAO := scope.Tasks()
	// 提交变量与审批主路径同口径过滤：API 审批按表单字段权限过滤 + 剥离引擎
	// 保留键。委派归还在主路径过滤之前提前 return，须自持同一防线，否则被委派
	// 人可借 variables 伪造 transfer_from/proxy_operator 等留痕（内部调用不携带
	// 用户变量，不受影响）
	reqVars := request.Variables
	if GetCallingMode(ctx) == CallingModeAPI {
		filtered, ferr := s.filterVariablesByFormPermissions(ctx, scope, task, formPolicyActionForApprovalResult(request.ApprovalResult), request.Variables)
		if ferr != nil {
			return ferr
		}
		reqVars = filtered
		stripClientReservedVars(reqVars)
	}
	// 变量合并失败必须拒绝归还（fail-closed）：静默吞掉会丢弃被委派人提交的
	// 审批意见，与审批主路径对损坏变量的口径一致
	merged, err := s.mergeVariables(task.Variables, reqVars)
	if err != nil {
		return fmt.Errorf("failed to merge variables: %w", err)
	}
	task.Variables = merged
	// 归还前的 assignee（被委派人）先取快照，轨迹行 prev_assignee 据此落库
	prevAssignee := derefStr(task.Assignee)
	task.Assignee = task.Owner
	// gorm Updates(struct) 忽略 nil 字段,用空串指针强制清空 owner。owner=="" 语义等同无 owner:
	// resolve 触发条件 *Owner != "" 见空串即不再重触发。否则 owner 永不清 → 每次 approve 重走
	// resolveDelegatedApproval 把任务归还给自己 → 节点永不完成、实例卡死。
	emptyOwner := ""
	task.Owner = &emptyOwner
	operator := ""
	if u := GetUserFromCtx(ctx); u != nil {
		operator = u.UserID
	}
	now := time.Now()
	task.UpdatedBy = &operator
	task.UpdatedAt = &now
	// 被委派人的审批意见落两处：task.Comment 快照让详情时间线立即可见（原审批人
	// 带意见完成时按完成语义覆盖）；评论表留档，不随任务归档丢失
	if request.Comment != "" {
		task.Comment = &request.Comment
	}
	if err := taskDAO.Update(ctx, task); err != nil {
		return err
	}
	// 归还后清空协办留痕字段，避免原审批人终审前任务仍显示协办中。
	qa := taskDAO.Underlying().WfTask
	if _, err := qa.WithContext(ctx).Where(qa.ID.Eq(task.ID)).Updates(map[string]interface{}{
		"delegate_from": nil, "delegate_reason": nil, "delegate_time": nil,
	}); err != nil {
		return fmt.Errorf("failed to clear delegate fields: %w", err)
	}
	// 归还轨迹行：被委派人审结把任务归还原办理人，与委派行成对呈现过程留痕。
	// 意见不随轨迹行携带——同一文本已落 task.Comment 快照与评论表，时间线
	// 两者各渲染一次会双行重复
	if err := s.writeActionTraceRow(ctx, scope, task, constants.TaskTypeDelegate, string(enums.EndReasonResolved),
		operator, prevAssignee, "", now, map[string]interface{}{
			constants.VarsTraceOperator: operator,
		}); err != nil {
		return err
	}
	if err := s.recordApprovalComment(ctx, scope, task, operator, request.Comment, request.Attachments); err != nil {
		return err
	}

	// 归还事件：原审批人需感知任务已回到名下（与显式 Resolve 同口径）
	if listener := s.workflowEngine.GetTaskEventListener(); listener != nil && task.Assignee != nil && *task.Assignee != "" {
		instanceID := ""
		if task.ProcessInstanceID != nil {
			instanceID = *task.ProcessInstanceID
		}
		evtProcessName, evtStartUser, evtInstStatus := "", "", ""
		if inst, iErr := scope.Instances().Get(ctx, instanceID); iErr == nil && inst != nil {
			evtProcessName = inst.Name
			evtStartUser = inst.StartUserID
			evtInstStatus = inst.Status
		}
		evt := TaskEvent{
			Type:                TaskEventResolved,
			TaskID:              task.ID,
			TaskDefKey:          task.TaskDefKey,
			InstanceID:          instanceID,
			ProcessID:           task.ProcessID,
			TenantID:            task.TenantID,
			ProcessName:         evtProcessName,
			StartUserID:         evtStartUser,
			InstanceStatusAfter: evtInstStatus,
			TaskName:            task.Name,
			ToUsers:             []string{*task.Assignee},
			FromUser:            operator,
			Reason:              request.Comment,
			OpinionAction:       string(request.ApprovalResult),
			Timestamp:           time.Now(),
		}
		if err := emitTaskEvent(s.workflowEngine, scope, ctx, evt); err != nil {
			return err
		}
	}
	return nil
}

// cancelSiblingActiveTasks 终止同实例同节点(TaskDefKey)的其他活跃任务。
// 用于或签节点完成后清理剩余候选任务，避免幽灵待办。
func (s *TaskServiceImpl) cancelSiblingActiveTasks(ctx context.Context, scope *InstanceScope, completed *model.WfTask) error {
	// 无实例的孤儿任务没有"同实例"范围：空实例 ID 会让 DAO 跳过实例过滤，
	// 按 TaskDefKey 扫到全库其他实例/租户的任务。
	if completed == nil || completed.ProcessInstanceID == nil || *completed.ProcessInstanceID == "" {
		return nil
	}
	taskDAO := scope.Tasks()
	siblings, err := listAllTasks(ctx, taskDAO, &dto.TaskQuery{
		InstanceID: completed.ProcessInstanceID,
		TaskDefKey: completed.TaskDefKey,
		TenantID:   completed.TenantID,
		PageRequest: dto.PageRequest{
			Status: []string{string(enums.TaskStatusActive), string(enums.TaskStatusSuspended)},
		},
	})
	if err != nil {
		return err
	}
	now := time.Now()
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	reason := "cancelled by sibling completion"
	for _, st := range siblings {
		if st.ID == completed.ID {
			continue
		}
		st.Status = string(enums.TaskStatusTerminated)
		st.EndedAt = &now
		st.EndReason = &reason
		st.UpdatedBy = &username
		st.UpdatedAt = &now
		if err := taskDAO.Update(ctx, st); err != nil {
			return fmt.Errorf("failed to cancel sibling task %s: %w", st.ID, err)
		}
	}
	return nil
}

// countersignThresholdEndReason 会签/票签阈值达成终止剩余子任务写入的 end_reason。
// 收回路径据此识别哪些同侪是"被阈值终止"而需要复活。
const countersignThresholdEndReason = "terminated by countersign threshold reached"

// cancelRemainingCountersignSubTasks 会签/票签父任务完成后终止其剩余未决子任务。
// 阈值类规则（majority/percent/count/any）与全员会签达标后，未投票子任务留在
// wf_task 会形成幽灵待办；统一置 Terminated 并注明由阈值达成终止，保留审计痕迹。
func (s *TaskServiceImpl) cancelRemainingCountersignSubTasks(ctx context.Context, scope *InstanceScope, parentTaskID string) error {
	if parentTaskID == "" {
		return nil
	}
	subTasks, err := scope.Tasks().GetByParentID(ctx, parentTaskID)
	if err != nil {
		return err
	}
	now := time.Now()
	username := ""
	if u := GetUserFromCtx(ctx); u != nil {
		username = u.UserName
	}
	reason := countersignThresholdEndReason
	cancelled := 0
	for _, st := range subTasks {
		if st.Status != string(enums.TaskStatusActive) &&
			st.Status != string(enums.TaskStatusPending) &&
			st.Status != string(enums.TaskStatusSuspended) {
			continue
		}
		st.Status = string(enums.TaskStatusTerminated)
		st.EndedAt = &now
		st.EndReason = &reason
		st.UpdatedBy = &username
		st.UpdatedAt = &now
		if err := scope.Tasks().Update(ctx, st); err != nil {
			return fmt.Errorf("failed to cancel countersign sub-task %s: %w", st.ID, err)
		}
		cancelled++
	}
	if cancelled > 0 {
		logrus.WithFields(logrus.Fields{
			"parentTaskID": parentTaskID,
			"cancelled":    cancelled,
		}).Info("cancelled remaining countersign sub-tasks after threshold reached")
	}
	return nil
}

// Complete 完成任务（简化版本）
//
// 审批意图解释：variables["approved"] 为 bool 时
// 视为审批意图——true 走 approved、false 走 rejected 的 CompleteWithApproval 路径，
// 保证 EndReason/审批评论按审批语义落库；审批意见取 variables["comment"]（string）。
// 无该键或类型非 bool 时保持纯 Complete 语义（ApprovalResult 为空，不写 EndReason）。
func (s *TaskServiceImpl) Complete(ctx context.Context, actor Actor, taskID string, variables map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	if taskID == "" {
		return fmt.Errorf("task ID cannot be empty")
	}

	// 构造审批请求对象
	request := &ApprovalRequest{
		TaskID:    taskID,
		Variables: variables,
	}

	// 从variables中提取审批结果
	if approved, ok := variables["approved"]; ok {
		if approvedBool, ok := approved.(bool); ok {
			if approvedBool {
				request.ApprovalResult = enums.ApprovalResultApproved
			} else {
				request.ApprovalResult = enums.ApprovalResultRejected
			}
		}
	}

	// 从variables中提取审批意见
	if comment, ok := variables["comment"]; ok {
		if commentStr, ok := comment.(string); ok {
			request.Comment = commentStr
		}
	}

	// approved/comment 是控制面约定键（表达审批意图），提取完成后从业务变量中
	// 移除，避免作为流程变量下传污染网关条件上下文。在副本上移除：调用方传入的
	// map 往往还要复用（审计、重试、日志），不能被本次调用静默改写。
	businessVars := make(map[string]interface{}, len(variables))
	for k, v := range variables {
		if k == "approved" || k == "comment" {
			continue
		}
		businessVars[k] = v
	}
	request.Variables = businessVars

	// 调用带审批的完成方法
	return s.CompleteWithApproval(ctx, actor, request)
}

// Approve 审批通过任务
func (s *TaskServiceImpl) Approve(ctx context.Context, actor Actor, taskID, comment string, variables map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	return s.CompleteWithApproval(ctx, actor, &ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultApproved,
		Comment:        comment,
		Variables:      variables,
	})
}

// Reject 审批拒绝任务
func (s *TaskServiceImpl) Reject(ctx context.Context, actor Actor, taskID, comment string, variables map[string]interface{}) error {
	ctx = bindActor(ctx, actor)
	return s.CompleteWithApproval(ctx, actor, &ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultRejected,
		Comment:        comment,
		Variables:      variables,
	})
}

// completedTaskDuration 任务完成时长（毫秒）：以创建时间为起点。
// created_at 零值或无有效间隔时返回 0，避免负数 duration 污染统计与归档。
func completedTaskDuration(createdAt, endedAt time.Time) *int64 {
	durMs := int64(0)
	if !createdAt.IsZero() {
		durMs = endedAt.Sub(createdAt).Milliseconds()
		if durMs < 0 {
			durMs = 0
		}
	}
	return &durMs
}
