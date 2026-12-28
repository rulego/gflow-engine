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
	"sync"

	"github.com/rulego/gflow-engine/model"
)

// ErrTimeoutActionAlreadyRegistered 自定义超时动作重复注册。幂等注册方以 errors.Is 判定。
var ErrTimeoutActionAlreadyRegistered = errors.New("timeout action already registered")

// TimeoutActionHandler 自定义超时动作：节点 timeout.action 不是内置动作时按名分发。
// 部署期校验只放行已注册的动作名。
type TimeoutActionHandler interface {
	// HandleTimeout 处理一条已过期的任务。返回 error 时计入失败，留待下一轮。
	HandleTimeout(ctx context.Context, task *model.WfTask) error
}

// TimeoutActionHandlerFunc 函数适配器。
type TimeoutActionHandlerFunc func(ctx context.Context, task *model.WfTask) error

// HandleTimeout 实现 TimeoutActionHandler。
func (f TimeoutActionHandlerFunc) HandleTimeout(ctx context.Context, task *model.WfTask) error {
	return f(ctx, task)
}

var (
	timeoutActionMu       sync.RWMutex
	timeoutActionHandlers = map[string]TimeoutActionHandler{}
)

// RegisterTimeoutActionHandler 注册自定义超时动作。内置动作名、空名、已注册名与
// nil 处理器一律拒绝。进程级注册表，先注册者生效。
//
// Deprecated: 进程级注册表，仅在「一进程一引擎」约束（D26 A）下可用；
// 同进程多引擎不隔离，后续版本计划迁移为 Builder 实例级注册。
func RegisterTimeoutActionHandler(action string, h TimeoutActionHandler) error {
	if h == nil {
		return fmt.Errorf("timeout action %q: handler cannot be nil", action)
	}
	switch action {
	case "":
		return errors.New("timeout action name cannot be empty")
	case TimeoutActionRemind, TimeoutActionAutoApprove, TimeoutActionAutoReject:
		return fmt.Errorf("%w: %s is a built-in timeout action", ErrTimeoutActionAlreadyRegistered, action)
	}
	timeoutActionMu.Lock()
	defer timeoutActionMu.Unlock()
	if _, ok := timeoutActionHandlers[action]; ok {
		return fmt.Errorf("%w: %s", ErrTimeoutActionAlreadyRegistered, action)
	}
	timeoutActionHandlers[action] = h
	return nil
}

// IsTimeoutActionRegistered 动作名是否已注册自定义处理器。
func IsTimeoutActionRegistered(action string) bool {
	timeoutActionMu.RLock()
	_, ok := timeoutActionHandlers[action]
	timeoutActionMu.RUnlock()
	return ok
}

// LookupTimeoutActionHandler 取动作名的处理器，未注册返回 nil。
func LookupTimeoutActionHandler(action string) TimeoutActionHandler {
	timeoutActionMu.RLock()
	defer timeoutActionMu.RUnlock()
	return timeoutActionHandlers[action]
}
