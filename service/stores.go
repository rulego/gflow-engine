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
	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/query"
)

// Stores 存储实现注入：字段为 nil 时该项回落内置 DAO。自定义实现须满足 store.go
// 的窄接口。各存储经 Underlying 返回参与事务的 *query.Query：行锁事务
// （WithInstanceTx）经它开启，各存储不共用同一个 Query 时事务内读写会落在事务之外。
type Stores struct {
	Tasks         TaskStore
	HiTasks       HiTaskStore
	Instances     InstanceStore
	HiInstances   HiInstanceStore
	Processes     ProcessStore
	TaskAssignees TaskAssigneeStore
	TaskComments  TaskCommentStore
}

func (s *Stores) tasks(q *query.Query) TaskStore {
	if s != nil && s.Tasks != nil {
		return s.Tasks
	}
	return dao.NewTaskDAOWithQuery(q)
}

func (s *Stores) hiTasks(q *query.Query) HiTaskStore {
	if s != nil && s.HiTasks != nil {
		return s.HiTasks
	}
	return dao.NewHiTaskDAOWithQuery(q)
}

func (s *Stores) instances(q *query.Query) InstanceStore {
	if s != nil && s.Instances != nil {
		return s.Instances
	}
	return dao.NewInstanceDAOWithQuery(q)
}

func (s *Stores) hiInstances(q *query.Query) HiInstanceStore {
	if s != nil && s.HiInstances != nil {
		return s.HiInstances
	}
	return dao.NewHiInstanceDAOWithQuery(q)
}

func (s *Stores) processes(q *query.Query) ProcessStore {
	if s != nil && s.Processes != nil {
		return s.Processes
	}
	return dao.NewProcessDAOWithQuery(q)
}

func (s *Stores) taskAssignees(q *query.Query) TaskAssigneeStore {
	if s != nil && s.TaskAssignees != nil {
		return s.TaskAssignees
	}
	return dao.NewTaskAssigneeDAOWithQuery(q)
}

func (s *Stores) taskComments(q *query.Query) TaskCommentStore {
	if s != nil && s.TaskComments != nil {
		return s.TaskComments
	}
	return dao.NewTaskCommentDAOWithQuery(q)
}
