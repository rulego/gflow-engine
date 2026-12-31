package service

// 草稿编辑保存（UpdateDraftVariables）与「发起人撤回且无人经手」删除权限位的单元测试。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// draftTestChain 带内联表单 schema 的流程：title 普通输入、amount 数值、
// auditNote 在发起人节点表配为只读（r，发起人不可填）。
const draftTestChain = `{"ruleChain":{"id":"proc-draft","name":"draft-test","additionalInfo":{"formType":"design","form":{"fields":[
 {"field":"title","type":"input"},
 {"field":"amount","type":"number"},
 {"field":"auditNote","type":"textarea"}
]}}},"metadata":{"firstNodeIndex":0,"nodes":[{"id":"gflow_start","type":"startTask","additionalInfo":{"formPermissions":{"auditNote":"r"}}}],"connections":[]}}`

// draftActor 草稿创建者（租户 t1）。
func draftActor() *Actor {
	return &Actor{UserID: "starter", UserName: "starter", TenantID: "t1"}
}

// seedDraftForUpdate 建带独立 SQLite 内存库的 RuntimeServiceImpl，落一条流程定义
// （draftTestChain）与一条创建者为 starter 的草稿，草稿变量按草稿创建口径准备。
func seedDraftForUpdate(t *testing.T, startVars map[string]interface{}) (*RuntimeServiceImpl, *gorm.DB, string) {
	t.Helper()
	rs, db := newPoolTestRS(t)
	require.NoError(t, db.Exec(
		`INSERT INTO wf_process (id, process_key, name, version, definition_json, tenant_id, created_by) VALUES (?, ?, ?, ?, ?, ?, 'tester')`,
		"proc-draft", "proc-draft", "draft-test", 1, draftTestChain, "t1").Error)

	rs.idGenerator = NewIDGenerator()
	draftID, err := rs.StartProcessInstanceByID(context.Background(), *draftActor(),
		"proc-draft", "", startVars, WithDraft())
	require.NoError(t, err)
	return rs, db, draftID
}

// draftRow 草稿实例行的 status 与 variables（直接读库，不经服务层装饰）。
func draftRow(t *testing.T, db *gorm.DB, id string) (string, map[string]interface{}) {
	t.Helper()
	var row struct {
		Status    string
		Variables string
	}
	require.NoError(t, db.Table("wf_instance").Select("status, variables").Where("id = ?", id).Scan(&row).Error)
	vars, err := ParseVariablesJSON(&row.Variables)
	require.NoError(t, err)
	return row.Status, vars
}

// 编辑保存整体替换草稿变量并与草稿创建同口径：清空的字段不残留，发起人不可填
// 字段与保留键被剔除，数值字符串归一为数值。
func TestUpdateDraftVariables_ReplacesAndPreparesLikeDraftStart(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, map[string]interface{}{"title": "old", "cleared": "leftover"})
	_, before := draftRow(t, db, draftID)
	require.Equal(t, "leftover", before["cleared"])

	ctx := SetUserToCtx(context.Background(), draftActor())
	err := rs.UpdateDraftVariables(ctx, *draftActor(), draftID, map[string]interface{}{
		"title": "new", "amount": "12", "auditNote": "not for starter",
		"_starter": map[string]interface{}{"deptPathIds": []string{"forged"}},
	})
	require.NoError(t, err)

	_, vars := draftRow(t, db, draftID)
	require.Equal(t, map[string]interface{}{"title": "new", "amount": float64(12)}, vars,
		"整体替换（cleared 不残留）+ 剔除发起人不可填字段与保留键 + 数值归一")
}

// 清空整张表单后保存：草稿变量归空，不残留任何旧键。
func TestUpdateDraftVariables_EmptyPayloadClearsAll(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, map[string]interface{}{"title": "old", "cleared": "leftover"})
	ctx := SetUserToCtx(context.Background(), draftActor())
	require.NoError(t, rs.UpdateDraftVariables(ctx, *draftActor(), draftID, nil))

	status, vars := draftRow(t, db, draftID)
	require.Equal(t, string(enums.InstanceStatusDraft), status)
	require.Empty(t, vars)
}

// 草稿保存后实例仍是草稿，状态不因编辑而变。
func TestUpdateDraftVariables_KeepsDraftStatus(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, nil)
	ctx := SetUserToCtx(context.Background(), draftActor())
	require.NoError(t, rs.UpdateDraftVariables(ctx, *draftActor(), draftID, map[string]interface{}{"title": "x"}))

	status, _ := draftRow(t, db, draftID)
	require.Equal(t, string(enums.InstanceStatusDraft), status)
}

// 草稿内容属于发起人：同租户他人不可改，变量保持原样。
func TestUpdateDraftVariables_RejectsNonCreator(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, map[string]interface{}{"title": "mine"})

	intruder := &Actor{UserID: "intruder", UserName: "intruder", TenantID: "t1"}
	ctx := SetUserToCtx(context.Background(), intruder)
	err := rs.UpdateDraftVariables(ctx, *intruder, draftID, map[string]interface{}{"title": "hijacked"})
	require.ErrorIs(t, err, ErrPermissionDenied)
	_, vars := draftRow(t, db, draftID)
	require.Equal(t, "mine", vars["title"])
}

// 仅草稿可编辑：已激活的实例拒绝（发起人本人也不行），变量不被改写。
func TestUpdateDraftVariables_RejectsNonDraft(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, map[string]interface{}{"title": "submitted"})
	require.NoError(t, db.Exec(`UPDATE wf_instance SET status = ? WHERE id = ?`, string(enums.InstanceStatusActive), draftID).Error)

	ctx := SetUserToCtx(context.Background(), draftActor())
	err := rs.UpdateDraftVariables(ctx, *draftActor(), draftID, map[string]interface{}{"title": "edited"})
	require.ErrorIs(t, err, ErrValidation)
	_, vars := draftRow(t, db, draftID)
	require.Equal(t, "submitted", vars["title"])
}

// 流程定义已删的孤儿草稿：明确按定义不存在拒绝，不落一份无法激活的半成品。
func TestUpdateDraftVariables_RejectsOrphanDraft(t *testing.T) {
	rs, db, draftID := seedDraftForUpdate(t, nil)
	require.NoError(t, db.Exec(`DELETE FROM wf_process WHERE id = ?`, "proc-draft").Error)

	ctx := SetUserToCtx(context.Background(), draftActor())
	err := rs.UpdateDraftVariables(ctx, *draftActor(), draftID, map[string]interface{}{"title": "x"})
	require.ErrorIs(t, err, ErrProcessDefinitionNotFound)
}

func TestWithdrawnInstanceUntouched(t *testing.T) {
	userTask := func(status string) *model.WfTask {
		return &model.WfTask{TaskType: constants.TaskTypeUserTask, Status: status}
	}
	withdrawn := func(reason string) *model.WfInstance {
		return &model.WfInstance{Status: string(enums.InstanceStatusTerminated), EndReason: &reason}
	}
	approved, rejected := "申请人撤回", "审批拒绝：终止流程"
	startMarker := &model.WfTask{TaskType: constants.TaskTypeStartTask, Status: string(enums.TaskStatusCompleted)}
	resubmitVars := `{"_starterResubmit":"请修改"}`
	starterResubmit := &model.WfTask{
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusCompleted), Variables: &resubmitVars,
	}

	cases := []struct {
		name     string
		instance *model.WfInstance
		tasks    []*model.WfTask
		want     bool
	}{
		{"撤回且仅有被撤回的在办任务", withdrawn(approved), []*model.WfTask{userTask(string(enums.TaskStatusWithdrawn))}, true},
		{"撤回且任务被系统终止", withdrawn(approved), []*model.WfTask{userTask(string(enums.TaskStatusTerminated))}, true},
		{"撤回带原因", withdrawn("申请人撤回：填错了"), []*model.WfTask{userTask(string(enums.TaskStatusWithdrawn))}, true},
		{"撤回前首任务尚未落库", withdrawn(approved), nil, true},
		{"开始节点标记行不算经手", withdrawn(approved), []*model.WfTask{startMarker, userTask(string(enums.TaskStatusWithdrawn))}, true},
		{"发起人待修改任务不算经手", withdrawn(approved), []*model.WfTask{starterResubmit}, true},
		{"撤回前已有审批人通过", withdrawn(approved), []*model.WfTask{userTask(string(enums.TaskStatusWithdrawn)), userTask(string(enums.TaskStatusCompleted))}, false},
		{"撤回前已被审批人退回", withdrawn(approved), []*model.WfTask{userTask(string(enums.TaskStatusReturned))}, false},
		{"审批拒绝不是撤回", &model.WfInstance{Status: string(enums.InstanceStatusTerminated), EndReason: &rejected}, nil, false},
		{"管理员终止不是撤回", &model.WfInstance{Status: string(enums.InstanceStatusTerminated), EndReason: nil}, nil, false},
		{"在办实例", &model.WfInstance{Status: string(enums.InstanceStatusActive)}, nil, false},
		{"nil 实例", nil, nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, withdrawnInstanceUntouched(c.instance, c.tasks))
		})
	}
}

// 撤回且无人经手的归档单：详情对发起人下发 delete 位；有人投过票的不下发。
// resubmit 位不受影响（两种情况都保留）。
func TestGetProcessInstanceDetail_WithdrawnUntouchedGrantsStarterDelete(t *testing.T) {
	for _, c := range []struct {
		name     string
		handled  bool
		wantDels bool
	}{
		{"无人经手", false, true},
		{"有人经手", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			q := secFixDB(t)
			ctx := context.Background()
			now := time.Now()
			instID := "inst-wd-" + map[bool]string{true: "handled", false: "untouched"}[c.handled]

			require.NoError(t, q.WfHiInstance.Create(&model.WfHiInstance{
				ID: instID, ProcessID: "proc-1", Name: "withdrawn_test",
				Status: string(enums.InstanceStatusTerminated), EndReason: secFixStrPtr("申请人撤回"),
				StartUserID: "userA", TenantID: "t1", CreatedBy: "userA", CreatedAt: now,
			}))
			// 发起人撤回时在办任务落的行：withdrawn
			require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
				ID: instID + "-wd", ProcessInstanceID: secFixStrPtr(instID), TaskDefKey: secFixStrPtr("node1"),
				Name: "一级审批", TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusWithdrawn),
				Assignee: secFixStrPtr("userZ"), TenantID: "t1", CreatedBy: "system", CreatedAt: now.Add(-2 * time.Minute),
			}))
			if c.handled {
				require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
					ID: instID + "-done", ProcessInstanceID: secFixStrPtr(instID), TaskDefKey: secFixStrPtr("node0"),
					Name: "前置审批", TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusCompleted),
					Assignee: secFixStrPtr("userY"), TenantID: "t1", CreatedBy: "system", CreatedAt: now.Add(-3 * time.Minute),
				}))
			}

			taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
			engine := &secFixEngine{taskSvc: taskSvc}
			rs := &RuntimeServiceImpl{
				instanceDAO:    dao.NewInstanceDAOWithQuery(q),
				hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
				taskDAO:        dao.NewTaskDAOWithQuery(q),
				workflowEngine: engine,
			}
			engine.runtimeSvc = rs

			aCtx := SetUserToCtx(ctx, &Actor{UserID: "userA", TenantID: "t1", UserName: "A"})
			resp, err := rs.GetProcessInstanceDetail(aCtx, Actor{UserID: "userA", TenantID: "t1"}, instID)
			require.NoError(t, err)
			require.Equal(t, true, resp.ActionPermissions["resubmit"], "撤回单始终可重新发起")
			got, has := resp.ActionPermissions["delete"]
			require.Equal(t, c.wantDels, has && got == true, "delete 位应按是否有人经手下发，got=%v has=%v", got, has)
		})
	}
}
