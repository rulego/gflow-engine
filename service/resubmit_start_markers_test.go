package service

// resubmitStartMarkers 的纯函数测试：重提后开始节点再留的标记行要被隐藏，且在
// 毫秒级同刻（DATETIME(3) 精度、接口自动化退回-重提）下行为确定。

import (
	"testing"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

func markerTask(id string, taskType string, status enums.TaskStatus, createdAt time.Time, resubmit bool) *model.WfTask {
	t := &model.WfTask{
		ID:        id,
		TaskType:  taskType,
		Status:    string(status),
		CreatedAt: createdAt,
	}
	if resubmit {
		vars := `{"` + constants.VarsStarterResubmit + `":"请修改"}`
		t.Variables = &vars
	}
	return t
}

// 常规时序：首行标记早于退回，重提后再留的标记行被隐藏，首行保持可见。
func TestResubmitStartMarkers_HidesMarkerAfterResubmit(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	returned := start.Add(2 * time.Hour)
	resubmitted := returned.Add(10 * time.Minute)
	tasks := []*model.WfTask{
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, start, false),
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, returned, true),
		markerTask("s2", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmitted, false),
	}
	hidden := resubmitStartMarkers(tasks)
	if len(hidden) != 1 || !hidden["s2"] {
		t.Fatalf("应只隐藏重提标记行 s2，实际 %v", hidden)
	}
}

// 毫秒级同刻回归：标记行与待修改任务行同刻创建时仍是合法候选（候选比较含相等），
// 同刻候选之间按 ID 定序——选中哪一行与输入顺序无关。
func TestResubmitStartMarkers_SameMillisecondStillDeterministic(t *testing.T) {
	at := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	returned := at.Add(time.Hour)
	resubmitted := returned.Add(5 * time.Minute)

	// 常规时序（无同刻）：重提标记行被隐藏，且与切片顺序无关
	untied := []*model.WfTask{
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, at, false),
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, returned, true),
		markerTask("s2", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmitted, false),
	}
	forward := resubmitStartMarkers(untied)
	reversed := resubmitStartMarkers([]*model.WfTask{untied[2], untied[1], untied[0]})
	if len(forward) != 1 || !forward["s2"] {
		t.Fatalf("常规时序应隐藏 s2，实际 %v", forward)
	}
	if len(reversed) != 1 || !reversed["s2"] {
		t.Fatalf("输入顺序不影响结果，实际 %v", reversed)
	}

	// 接口自动化的极端时序：实例发起与退回同一毫秒，首行标记 s1 与待修改行 t1
	// 同刻，s1 因此成为候选；s1("s1") 与 s2 谁被选中只随 ID 定序，不随切片顺序翻转。
	tied := []*model.WfTask{
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, at, false),
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, at, true),
		markerTask("s2", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmitted, false),
	}
	hidden := resubmitStartMarkers(tied)
	if len(hidden) != 1 {
		t.Fatalf("同刻场景只隐藏一行，实际 %v", hidden)
	}
	if !hidden["s1"] && !hidden["s2"] {
		t.Fatalf("同刻候选须隐藏 s1/s2 之一（ID 定序），实际 %v", hidden)
	}
	again := resubmitStartMarkers([]*model.WfTask{tied[2], tied[1], tied[0]})
	if len(again) != len(hidden) {
		t.Fatalf("同刻场景输入顺序不得改变隐藏行数，实际 %v vs %v", again, hidden)
	}
	for id := range hidden {
		if !again[id] {
			t.Fatalf("同刻场景选中的行应一致，实际 %v vs %v", again, hidden)
		}
	}
}

// 多次退回：每张待修改任务行各消费一张标记行，不重复压在同一行上。
func TestResubmitStartMarkers_EachResubmitConsumesOwnMarker(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	return1 := start.Add(time.Hour)
	resubmit1 := return1.Add(10 * time.Minute)
	return2 := resubmit1.Add(2 * time.Hour)
	resubmit2 := return2.Add(10 * time.Minute)
	tasks := []*model.WfTask{
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, start, false),
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, return1, true),
		markerTask("s2", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmit1, false),
		markerTask("t2", constants.TaskTypeUserTask, enums.TaskStatusCompleted, return2, true),
		markerTask("s3", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmit2, false),
	}
	hidden := resubmitStartMarkers(tasks)
	if len(hidden) != 2 || !hidden["s2"] || !hidden["s3"] {
		t.Fatalf("两次重提应各隐藏一张标记行 s2/s3，实际 %v", hidden)
	}
}

// 第二次退回与上一次重提的标记行同刻（接口自动化竞速）：两张标记行仍各归各的
// 待修改行，不重复也不漏。
func TestResubmitStartMarkers_TiedSecondReturnStillPairs(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	return1 := start.Add(time.Hour)
	resubmit1 := return1.Add(10 * time.Minute)
	return2 := resubmit1 // 同刻
	resubmit2 := return2.Add(10 * time.Minute)
	tasks := []*model.WfTask{
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, start, false),
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, return1, true),
		markerTask("s2", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmit1, false),
		markerTask("t2", constants.TaskTypeUserTask, enums.TaskStatusCompleted, return2, true),
		markerTask("s3", constants.TaskTypeStartTask, enums.TaskStatusCompleted, resubmit2, false),
	}
	hidden := resubmitStartMarkers(tasks)
	if len(hidden) != 2 || !hidden["s2"] || !hidden["s3"] {
		t.Fatalf("同刻的第二次退回应取下一张标记行 s3，实际 %v", hidden)
	}
}

// 无待修改任务行时无事可做；nil/零值行安全跳过。
func TestResubmitStartMarkers_NoopCases(t *testing.T) {
	if got := resubmitStartMarkers(nil); got != nil {
		t.Fatalf("空输入应返回 nil，实际 %v", got)
	}
	at := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	tasks := []*model.WfTask{
		nil,
		markerTask("s1", constants.TaskTypeStartTask, enums.TaskStatusCompleted, at, false),
		// 未完结的待修改行（正在办）不触发隐藏
		markerTask("t1", constants.TaskTypeUserTask, enums.TaskStatusActive, at.Add(time.Minute), true),
		// 不带退回标记的普通行不触发隐藏
		markerTask("a1", constants.TaskTypeUserTask, enums.TaskStatusCompleted, at.Add(time.Minute), false),
	}
	if got := resubmitStartMarkers(tasks); got != nil {
		t.Fatalf("无已完结待修改行应返回 nil，实际 %v", got)
	}
}
