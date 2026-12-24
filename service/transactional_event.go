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
	"fmt"
	"runtime/debug"
	"time"

	"gorm.io/gorm"
)

// TransactionalTaskEventListener 事务内任务事件监听器。
//
// evt.InTx 为 true：在状态变更的事务内同步调用，tx 是该事务的句柄。监听器用 tx 把
// 事件写进自己的 outbox 一类的表，与状态变更同一事务提交。返回 error 或 panic 都使
// 整个事务回滚，本次动作对调用方报错。
//
// evt.InTx 为 false：事件在事务提交之后才产生，或本就没有事务。tx 是引擎为这次送达
// 单独开的短事务（引擎未连库时为 nil），返回 error 只回滚这一次送达并记日志；这类
// 事件是尽力投递。
//
// 监听器只应做一次同库写入：不要调外部接口（事务内调用会延长实例行锁的持有时间，
// 死锁重试还会再次调用），不要回调引擎的任务接口（会与持锁事务互等）。需要读引擎
// 状态时用传入的 tx 读，走别的连接读到的是提交前的旧值。
type TransactionalTaskEventListener func(ctx context.Context, evt TaskEvent, tx *gorm.DB) error

// transactionalListenerProvider 引擎可选能力：返回按注册顺序排列的事务内事件监听器。
type transactionalListenerProvider interface {
	GetTransactionalTaskEventListeners() []TransactionalTaskEventListener
}

func transactionalTaskEventListeners(engine WorkflowEngine) []TransactionalTaskEventListener {
	if engine == nil {
		return nil
	}
	if p, ok := engine.(transactionalListenerProvider); ok {
		return p.GetTransactionalTaskEventListeners()
	}
	return nil
}

// invokeTransactionalListener 调用单个事务内监听器，panic 转为 error：监听器是宿主
// 代码，异常不能带着未回滚的事务抛进调用方。
func invokeTransactionalListener(ctx context.Context, evt TaskEvent, tx *gorm.DB, l TransactionalTaskEventListener) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("transactional task event listener panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return l(ctx, evt, tx)
}

// emitTaskEvent 发出事务内产生的任务事件。已注册事务内监听器时先在当前事务内同步
// 交给它们（任一失败即返回 error，调用方须让它终止事务回调），再登记提交后的异步
// 派发，两条渠道共用同一个 EventID。未注册时只登记异步派发。
//
// bare scope 没有事务可回滚，只走提交后路径（InTx 为 false）。
func emitTaskEvent(engine WorkflowEngine, scope *InstanceScope, ctx context.Context, evt TaskEvent) error {
	if len(transactionalTaskEventListeners(engine)) == 0 || scope.bare {
		scope.AfterCommit(func() error {
			DispatchTaskEvent(engine.GetTaskEventListener(), evt, ctx)
			return nil
		})
		return nil
	}
	if evt.EventID == "" {
		// 与异步派发同源：事件 ID 一律取进程级默认生成器，宿主经 SetDefaultIDGenerator 定制
		evt.EventID = getDefaultIDGenerator().GenerateID()
	}
	if evt.Timestamp.IsZero() {
		evt.Timestamp = time.Now()
	}
	// 与异步派发同一注入：代审事件的 OnBehalfOf 在两条渠道上一致
	applyOnBehalfOfFromCtx(&evt, ctx)
	evt.InTx = true
	for _, l := range transactionalTaskEventListeners(engine) {
		if err := invokeTransactionalListener(ctx, evt, scope.Tx().RawDB(), l); err != nil {
			return err
		}
	}
	scope.AfterCommit(func() error {
		DispatchTaskEvent(engine.GetTaskEventListener(), evt, ctx)
		return nil
	})
	return nil
}
