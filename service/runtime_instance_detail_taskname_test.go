package service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
)

// 历史会签子任务名带 _办理人ID 后缀：详情装配按父节点名还原，新数据（无后缀）原样保留。
func TestTask2ExecutionInfo_LegacyCountersignSubtaskName(t *testing.T) {
	uid := "480356541015265280"
	parent := &model.WfTask{ID: "p1", TaskDefKey: "node-review", TaskType: "user_task", Name: "审核人"}
	legacy := &model.WfTask{
		ID: "s1", ParentID: &parent.ID, TaskDefKey: "node-review", TaskType: "user_task",
		Name: "审核人_" + uid, Assignee: &uid, Status: "active",
	}
	clean := &model.WfTask{
		ID: "s2", ParentID: &parent.ID, TaskDefKey: "node-review", TaskType: "user_task",
		Name: "审核人", Assignee: &uid, Status: "active",
	}
	tasks := []*model.WfTask{parent, legacy, clean}

	require.Equal(t, "审核人", Task2ExecutionInfo(legacy, tasks).TaskName)
	require.Equal(t, "审核人", Task2ExecutionInfo(clean, tasks).TaskName)
}

// 父任务行缺失时，会签子任务仍能凭同节点子任务的多个用户ID后缀还原节点名。
func TestTask2ExecutionInfo_LegacyCountersignSubtaskNameWithoutParent(t *testing.T) {
	uidA, uidB := "480356541015265280", "480356539991855104"
	parentID := "p-missing"
	subA := &model.WfTask{ID: "s-a", ParentID: &parentID, TaskDefKey: "node-review", Name: "审核人_" + uidA, Assignee: &uidA}
	subB := &model.WfTask{ID: "s-b", ParentID: &parentID, TaskDefKey: "node-review", Name: "审核人_" + uidB, Assignee: &uidB}

	require.Equal(t, "审核人", Task2ExecutionInfo(subA, []*model.WfTask{subA, subB}).TaskName)
}

// 历史或签多任务名带 _序号 后缀：同节点存在多个不同序号时还原节点名。
func TestTask2ExecutionInfo_LegacyAnyModeIndexedName(t *testing.T) {
	t1 := &model.WfTask{ID: "t1", TaskDefKey: "node-any", TaskType: "user_task", Name: "审批_1"}
	t2 := &model.WfTask{ID: "t2", TaskDefKey: "node-any", TaskType: "user_task", Name: "审批_2"}
	tasks := []*model.WfTask{t1, t2}

	require.Equal(t, "审批", Task2ExecutionInfo(t1, tasks).TaskName)
	require.Equal(t, "审批", Task2ExecutionInfo(t2, tasks).TaskName)
}

// 节点本来就叫「审批_1」时（或签旧命名会变成 审批_1_1 / 审批_1_2），只剥掉追加的序号。
func TestTask2ExecutionInfo_AnyModeNodeNamedWithIndex(t *testing.T) {
	t1 := &model.WfTask{ID: "t1", TaskDefKey: "node-x", TaskType: "user_task", Name: "审批_1_1"}
	t2 := &model.WfTask{ID: "t2", TaskDefKey: "node-x", TaskType: "user_task", Name: "审批_1_2"}
	tasks := []*model.WfTask{t1, t2}

	require.Equal(t, "审批_1", Task2ExecutionInfo(t1, tasks).TaskName)
}

// 同节点单个任务 / 重复同一序号的旧数据不剥后缀，避免误伤本名以 _数字 结尾的节点。
func TestTask2ExecutionInfo_SingleOrRepeatedIndexNotStripped(t *testing.T) {
	single := &model.WfTask{ID: "t1", TaskDefKey: "node-single", Name: "审批_1"}
	require.Equal(t, "审批_1", Task2ExecutionInfo(single, []*model.WfTask{single}).TaskName)

	rerun1 := &model.WfTask{ID: "r1", TaskDefKey: "node-rerun", Name: "审批_1"}
	rerun2 := &model.WfTask{ID: "r2", TaskDefKey: "node-rerun", Name: "审批_1"}
	require.Equal(t, "审批_1", Task2ExecutionInfo(rerun1, []*model.WfTask{rerun1, rerun2}).TaskName)
}

// 普通节点名（含新数据）不受影响。
func TestTask2ExecutionInfo_PlainTaskNameUnchanged(t *testing.T) {
	task := &model.WfTask{ID: "t1", TaskDefKey: "node-plain", Name: "部门负责人审批"}
	require.Equal(t, "部门负责人审批", Task2ExecutionInfo(task, []*model.WfTask{task}).TaskName)
}

// 审批模式随任务下发给时间线，用于区分会签/票签聚合行。
func TestTask2ExecutionInfo_ApprovalType(t *testing.T) {
	task := &model.WfTask{ID: "t1", TaskDefKey: "node-review", Name: "审核人", ApprovalType: "all"}
	require.Equal(t, "all", Task2ExecutionInfo(task, []*model.WfTask{task}).ApprovalType)
}
