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
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// TaskAction 任务动作名，取 ActionInput.Action。
type TaskAction string

const (
	TaskActionApprove    TaskAction = "approve"    // 审批通过（含管理员代审）
	TaskActionReject     TaskAction = "reject"     // 审批拒绝
	TaskActionComplete   TaskAction = "complete"   // 不带审批结果的完成
	TaskActionTransfer   TaskAction = "transfer"   // 转办
	TaskActionDelegate   TaskAction = "delegate"   // 协办
	TaskActionResolve    TaskAction = "resolve"    // 归还协办
	TaskActionReassign   TaskAction = "reassign"   // 改派
	TaskActionClaim      TaskAction = "claim"      // 认领
	TaskActionUnclaim    TaskAction = "unclaim"    // 取消认领
	TaskActionWithdraw   TaskAction = "withdraw"   // 发起人撤回
	TaskActionReturn     TaskAction = "return"     // 退回指定节点
	TaskActionAddSign    TaskAction = "addSign"    // 加签
	TaskActionReduceSign TaskAction = "reduceSign" // 减签
)

// ActionInput 动作拦截器入参：公共入口取到的任务快照、操作人与请求内容。
// approve / reject / complete 可改写 Variables、Comment、Attachments，引擎按改写后的值
// 执行；其余动作的入参只读。Variables 为 nil 时需先赋一个新 map 再写键。
type ActionInput struct {
	Action           TaskAction
	Task             *model.WfTask
	Actor            Actor
	ApprovalResult   enums.ApprovalResult // approve / reject / complete 携带
	Variables        map[string]interface{}
	Comment          string
	Attachments      []dto.ApprovalAttachment
	Reason           string   // 转办/协办/改派/撤回/退回/加减签原因
	TargetUserIDs    []string // 转办/协办/改派目标人、加减签名单
	TargetActivityID string   // 退回目标节点
}

// ActionInterceptor 任务动作拦截器。公共入口取到任务后、进入状态机事务之前同步调用，
// 返回 error 即终止本次动作，错误透出给调用方。它不替代引擎自身的鉴权与状态校验，
// 此时调用方未必有权执行该动作：涉及外部调用或敏感数据前，先比对 in.Task 的受理人
// 与 in.Actor。in.Task 是入口快照，只读；写路径以事务内重读的任务为准。
//
// 返回的错误分两类：带引擎业务哨兵（ErrActionBlocked / ErrValidation /
// ErrPermissionDenied / ErrConflict / ErrNotFound，errors.Is 识别）的按否决处理，
// 保留原类别透出，宿主映射 4xx；不带业务哨兵的错误与 panic 都按执行故障处理，
// 包装为 ErrInterceptorFailed 透出，宿主映射 5xx。要把拒绝表达为否决，必须带业务
// 哨兵返回，裸 error 会被当成故障而不是否决。
//
// 内部调用模式且操作人为系统身份的调用不执行拦截器（节点自动推进、超时巡检、
// 事件后的自动改投）。
type ActionInterceptor interface {
	Intercept(ctx context.Context, in *ActionInput) error
}

// ActionInterceptorFunc 函数适配器。
type ActionInterceptorFunc func(ctx context.Context, in *ActionInput) error

// Intercept 实现 ActionInterceptor。
func (f ActionInterceptorFunc) Intercept(ctx context.Context, in *ActionInput) error {
	return f(ctx, in)
}

// ErrActionBlocked 拦截器否决动作。业务错误，宿主映射 HTTP 400。
var ErrActionBlocked = errors.New("action blocked by interceptor")

// ErrInterceptorFailed 拦截器执行故障：返回了不带业务哨兵的错误，或者 panic。
// 服务端错误，宿主映射 5xx；动作没有执行，调用方可重试。
var ErrInterceptorFailed = errors.New("action interceptor failed")

// actionInterceptorProvider 引擎可选能力：返回按注册顺序排列的动作拦截器。
type actionInterceptorProvider interface {
	GetActionInterceptors() []ActionInterceptor
}

// actionInterceptors 已注册的动作拦截器；引擎未提供该能力时为 nil。
func (s *TaskServiceImpl) actionInterceptors() []ActionInterceptor {
	if s.workflowEngine == nil {
		return nil
	}
	if p, ok := s.workflowEngine.(actionInterceptorProvider); ok {
		return p.GetActionInterceptors()
	}
	return nil
}

// interceptTaskAction 依次执行已注册的动作拦截器。未注册拦截器或系统发起的调用
// 返回 (false, nil)；返回 true 时入口采用改写后的入参。Variables 先浅拷贝再交给
// 拦截器，就地增删键不会作用到调用方传入的 map。
func (s *TaskServiceImpl) interceptTaskAction(ctx context.Context, in *ActionInput) (bool, error) {
	interceptors := s.actionInterceptors()
	if len(interceptors) == 0 || systemInitiatedCall(ctx) {
		return false, nil
	}
	if in.Variables != nil {
		in.Variables = maps.Clone(in.Variables)
	}
	for _, it := range interceptors {
		start := time.Now()
		err := invokeInterceptor(it, ctx, in)
		tenantID, instanceID, taskID := "", "", ""
		if in.Task != nil {
			tenantID = in.Task.TenantID
			taskID = in.Task.ID
			if in.Task.ProcessInstanceID != nil {
				instanceID = *in.Task.ProcessInstanceID
			}
		}
		emitSPICallMetric(ctx, s.workflowEngine, "action_interceptor", string(in.Action), tenantID, instanceID, taskID, "", time.Since(start), err)
		if err == nil {
			continue
		}
		// 已带类别（业务哨兵否决，或拦截器自己返回了 ErrInterceptorFailed）原样透出；
		// 其余归为执行故障，不进 IsUserError。
		if errors.Is(err, ErrInterceptorFailed) || IsUserError(err) {
			return true, fmt.Errorf("action %q: %w", in.Action, err)
		}
		return true, fmt.Errorf("action %q: %w: %w", in.Action, ErrInterceptorFailed, err)
	}
	return true, nil
}

// invokeInterceptor 调用一次拦截器，panic 转为 ErrInterceptorFailed。
func invokeInterceptor(it ActionInterceptor, ctx context.Context, in *ActionInput) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("interceptor panicked: %v: %w", p, ErrInterceptorFailed)
		}
	}()
	return it.Intercept(ctx, in)
}

// taskActionOf 审批请求对应的动作名。
func taskActionOf(request *ApprovalRequest) TaskAction {
	switch request.ApprovalResult {
	case enums.ApprovalResultApproved:
		return TaskActionApprove
	case enums.ApprovalResultRejected:
		return TaskActionReject
	default:
		return TaskActionComplete
	}
}
