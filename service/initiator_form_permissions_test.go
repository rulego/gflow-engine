package service

// 发起人节点表单权限（startTask additionalInfo.formPermissions）测试：
// r/h 均表示发起人不可填（发起/草稿/重提剔除、写接口拒绝）；h 另表示发起人在
// 详情与我发起的列表里看不到值；未列出的键（含表单外键）不受限；w 与未知值忽略。

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// initiatorPermFormDSL 构造带发起人节点表单权限的流程定义：
// reason/memo 普通字段；review 只读、secret 隐藏（示例按 f_ id 键）；items 子表单
// 含 name/auditNote/secretNote 列；auditItems 整子表单；card_1 卡片内 nested。
func initiatorPermFormDSL(t *testing.T, startFP map[string]interface{}, approvalFP map[string]interface{}) string {
	t.Helper()
	fields := []interface{}{
		map[string]interface{}{"id": "f_reason", "field": "reason", "type": "input", "label": "事由"},
		map[string]interface{}{"id": "f_memo", "field": "memo", "type": "input", "label": "备注"},
		map[string]interface{}{"id": "f_review", "field": "review", "type": "input", "label": "审批核定"},
		map[string]interface{}{"id": "f_secret", "field": "secret", "type": "input", "label": "内部备注"},
		map[string]interface{}{
			"id": "f_items", "field": "items", "type": "subform", "label": "明细",
			"subFields": []interface{}{
				map[string]interface{}{"id": "sf_name", "field": "name", "type": "input", "label": "名称"},
				map[string]interface{}{"id": "sf_note", "field": "auditNote", "type": "input", "label": "核定说明"},
				map[string]interface{}{"id": "sf_sec", "field": "secretNote", "type": "input", "label": "核定密项"},
			},
		},
		map[string]interface{}{
			"id": "f_audit_items", "field": "auditItems", "type": "subform", "label": "审批明细",
			"subFields": []interface{}{
				map[string]interface{}{"id": "sf_a", "field": "a", "type": "input", "label": "A"},
			},
		},
		map[string]interface{}{
			"id": "card_1", "type": "card", "label": "审批区",
			"fields": []interface{}{
				map[string]interface{}{"id": "f_nested", "field": "nested", "type": "input", "label": "容器内字段"},
			},
		},
	}
	startNode := map[string]interface{}{"id": "gflow_start", "type": "startTask"}
	if startFP != nil {
		startNode["additionalInfo"] = map[string]interface{}{"formPermissions": startFP}
	}
	approvalNode := map[string]interface{}{"id": "node-a", "type": "userTask"}
	if approvalFP != nil {
		approvalNode["additionalInfo"] = map[string]interface{}{"formPermissions": approvalFP}
	}
	return actionPermMarshal(t, map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id": "p-initiator", "name": "p-initiator", "root": true,
			"additionalInfo": map[string]interface{}{
				"form": map[string]interface{}{"fields": fields},
			},
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          []interface{}{startNode, approvalNode},
			"connections":    []interface{}{},
		},
	})
}

func initiatorPermChain(t *testing.T, startFP map[string]interface{}) *model.WfProcess {
	t.Helper()
	return &model.WfProcess{ID: "p-initiator", ProcessKey: "p-initiator", TenantID: "t1",
		DefinitionJSON: initiatorPermFormDSL(t, startFP, nil)}
}

func keySet(keys []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, k := range keys {
		out[k] = struct{}{}
	}
	return out
}

func colSet(cols map[string][]string) map[string]map[string]struct{} {
	out := map[string]map[string]struct{}{}
	for k, v := range cols {
		out[k] = keySet(v)
	}
	return out
}

// 规则收集：id/数据键双口径、id 层覆盖、w 与畸形值忽略、整子表单与列级、容器内字段。
func TestCollectInitiatorFormRules(t *testing.T) {
	cases := []struct {
		name            string
		fp              map[string]interface{}
		defKey          string
		wantBlocked     []string
		wantBlockedCols map[string][]string
		wantHidden      []string
		wantHiddenCols  map[string][]string
	}{
		{"id 键 r/h", map[string]interface{}{"f_review": "r", "f_secret": "h"}, "",
			[]string{"review", "secret"}, nil, []string{"secret"}, nil},
		{"数据键 r/h", map[string]interface{}{"review": "h", "auditItems": "r"}, "",
			[]string{"review", "auditItems"}, nil, []string{"review"}, nil},
		{"id 层覆盖数据键", map[string]interface{}{"f_secret": "r", "secret": "h"}, "",
			[]string{"secret"}, nil, nil, nil},
		{"w 不限制", map[string]interface{}{"f_memo": "w"}, "", nil, nil, nil, nil},
		{"畸形值忽略", map[string]interface{}{"f_memo": "x", "f_review": 3}, "", nil, nil, nil, nil},
		{"整子表单隐藏", map[string]interface{}{"f_audit_items": "h"}, "",
			[]string{"auditItems"}, nil, []string{"auditItems"}, nil},
		{"子表单列级", map[string]interface{}{"sf_note": "r", "sf_sec": "h"}, "",
			nil, map[string][]string{"items": {"auditNote", "secretNote"}},
			nil, map[string][]string{"items": {"secretNote"}}},
		{"容器内字段", map[string]interface{}{"f_nested": "h"}, "",
			[]string{"nested"}, nil, []string{"nested"}, nil},
		{"未配置发起人表", nil, "", nil, nil, nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rc := processDefRuleChain(initiatorPermChain(t, c.fp))
			rules := collectInitiatorFormRules(formSchemaFields(rc), rc, c.defKey)
			require.Equal(t, keySet(c.wantBlocked), rules.blockedKeys)
			require.Equal(t, colSet(c.wantBlockedCols), rules.blockedCols)
			require.Equal(t, keySet(c.wantHidden), rules.hiddenKeys)
			require.Equal(t, colSet(c.wantHiddenCols), rules.hiddenCols)
		})
	}

	// 待修改任务按 TaskDefKey 定位发起人节点；节点无权限表时空规则
	rc := processDefRuleChain(initiatorPermChain(t, map[string]interface{}{"f_secret": "h"}))
	rules := collectInitiatorFormRules(formSchemaFields(rc), rc, "gflow_start")
	require.Equal(t, keySet([]string{"secret"}), rules.hiddenKeys)
	empty := collectInitiatorFormRules(formSchemaFields(rc), rc, "node-a")
	require.False(t, empty.hasRules())
}

// 发起侧剔值：受限键删除、子表单列逐行剔除、未列出键与表单外键保留、幂等。
func TestFilterInitiatorFormVars(t *testing.T) {
	rc := processDefRuleChain(initiatorPermChain(t, nil))
	rules := collectInitiatorFormRules(formSchemaFields(rc), rc, "")
	rules.blockedKeys = keySet([]string{"review", "secret"})
	rules.blockedCols = colSet(map[string][]string{"items": {"auditNote"}})

	vars := map[string]interface{}{
		"reason": "出差",
		"memo":   "keep",
		"review": "hack",
		"secret": "hack-secret",
		"items": []interface{}{
			map[string]interface{}{"name": "交通", "auditNote": "hack"},
			map[string]interface{}{"name": "住宿"},
		},
		"extra": "keep",
	}
	out, changed := filterInitiatorFormVars(vars, rules)
	require.True(t, changed)
	require.Equal(t, "出差", out["reason"])
	require.Equal(t, "keep", out["memo"])
	require.Equal(t, "keep", out["extra"], "表单外键不误删")
	require.NotContains(t, out, "review")
	require.NotContains(t, out, "secret")
	require.Equal(t, []interface{}{
		map[string]interface{}{"name": "交通"},
		map[string]interface{}{"name": "住宿"},
	}, out["items"])

	again, changedAgain := filterInitiatorFormVars(out, rules)
	require.False(t, changedAgain)
	require.Equal(t, out, again)

	// 空规则：原样返回
	same, changed := filterInitiatorFormVars(vars, initiatorFormRules{})
	require.False(t, changed)
	require.Equal(t, vars, same)
}

// 发起入口（含草稿保存）：发起人节点表 r/h 剔值；subProcess 子实例继承不裁剪。
func TestPrepareStartVariables_StripsInitiatorBlocked(t *testing.T) {
	proc := initiatorPermChain(t, map[string]interface{}{
		"f_review": "r", "f_secret": "h", "sf_note": "r",
	})
	rs := &RuntimeServiceImpl{}
	vars := map[string]interface{}{
		"reason": "出差",
		"review": "hack",
		"secret": "hack-secret",
		"items": []interface{}{
			map[string]interface{}{"name": "交通", "auditNote": "hack"},
			map[string]interface{}{"name": "住宿"},
		},
		"auditItems": []interface{}{map[string]interface{}{"a": "x"}},
		"extra":      "keep",
	}
	out, err := rs.prepareStartVariables(context.Background(), proc, Actor{UserID: "u1", TenantID: "t1"}, vars, true, "")
	require.NoError(t, err)
	require.Equal(t, "出差", out["reason"], "未列出的 schema 键保留")
	require.NotContains(t, out, "review")
	require.NotContains(t, out, "secret")
	require.Contains(t, out, "auditItems", "未配置的整子表单键保留")
	require.Equal(t, []interface{}{
		map[string]interface{}{"name": "交通"},
		map[string]interface{}{"name": "住宿"},
	}, out["items"])
	require.Equal(t, "keep", out["extra"])

	// subProcess 子实例继承父变量：不按子流程发起侧规则裁剪
	subOut, err := rs.prepareStartVariables(context.Background(), proc, Actor{UserID: "u1", TenantID: "t1"},
		map[string]interface{}{"reason": "出差", "review": "from-parent", "secret": "from-parent"}, true, "parent-inst")
	require.NoError(t, err)
	require.Equal(t, "from-parent", subOut["review"])
	require.Equal(t, "from-parent", subOut["secret"])
}

// 自动化发起（startProcess 节点 / 定时链，CallingModeInternal）不剔 r/h：限制针对
// 人工填写发起表单，与变量写守卫的内部调用豁免同口径；外部 API 发起仍剔；
// 子流程继承豁免不依赖调用模式；未标记调用模式的上下文按外部口径剔（fail-safe）。
func TestPrepareStartVariables_InternalCallerKeepsBlocked(t *testing.T) {
	proc := initiatorPermChain(t, map[string]interface{}{
		"f_review": "r", "f_secret": "h", "sf_note": "r",
	})
	rs := &RuntimeServiceImpl{}

	internal := WithInternalCallingMode(context.Background())
	out, err := rs.prepareStartVariables(internal, proc, Actor{UserID: "system", TenantID: "t1"},
		map[string]interface{}{
			"reason": "auto",
			"review": "from-automation",
			"secret": "from-automation",
			"items":  []interface{}{map[string]interface{}{"name": "n", "auditNote": "from-automation"}},
		}, false, "")
	require.NoError(t, err)
	require.Equal(t, "from-automation", out["review"], "内部发起 r 字段不剔")
	require.Equal(t, "from-automation", out["secret"], "内部发起 h 字段不剔")
	require.Equal(t, []interface{}{
		map[string]interface{}{"name": "n", "auditNote": "from-automation"},
	}, out["items"], "内部发起子表单列不剔")

	api := WithAPICallingMode(context.Background())
	out, err = rs.prepareStartVariables(api, proc, Actor{UserID: "u1", TenantID: "t1"},
		map[string]interface{}{"reason": "api", "review": "hack", "secret": "hack"}, false, "")
	require.NoError(t, err)
	require.Equal(t, "api", out["reason"])
	require.NotContains(t, out, "review", "外部 API 发起仍剔 r 字段")
	require.NotContains(t, out, "secret", "外部 API 发起仍剔 h 字段")

	// 子流程继承豁免与调用模式无关：内部发起子实例同样不裁剪
	subOut, err := rs.prepareStartVariables(internal, proc, Actor{UserID: "system", TenantID: "t1"},
		map[string]interface{}{"reason": "x", "review": "from-parent"}, false, "parent-inst")
	require.NoError(t, err)
	require.Equal(t, "from-parent", subOut["review"])

	unknown, err := rs.prepareStartVariables(context.Background(), proc, Actor{UserID: "u1", TenantID: "t1"},
		map[string]interface{}{"reason": "u", "secret": "hack"}, false, "")
	require.NoError(t, err)
	require.NotContains(t, unknown, "secret", "未标记调用模式按外部口径剔除")
}

type staticFormSchemaResolver struct {
	schemas map[string]string
}

func (r staticFormSchemaResolver) GetFormSchemaJSON(_ context.Context, tenantID, formKey string) (string, bool) {
	if tenantID != "t1" {
		return "", false
	}
	s, ok := r.schemas[formKey]
	return s, ok
}

type templateFormEngine struct {
	*actionPermEngine
	resolver FormSchemaResolver
}

func (e *templateFormEngine) GetFormSchemaResolver() FormSchemaResolver {
	return e.resolver
}

// 模板引用型表单（只存 formKey）：规则按宿主解析器取回的模板 schema 归一键口径。
func TestInitiatorBlocked_TemplateFormKeyResolver(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-tpl"
	def := actionPermMarshal(t, map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id": "p-initiator-tpl", "name": "p-initiator-tpl", "root": true,
			"additionalInfo": map[string]interface{}{"formType": "design", "formKey": "tpl-initiator"},
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []interface{}{
				map[string]interface{}{
					"id": "gflow_start", "type": "startTask",
					"additionalInfo": map[string]interface{}{
						"formPermissions": map[string]interface{}{"f_review": "r", "f_secret": "h"},
					},
				},
				map[string]interface{}{"id": "node-a", "type": "userTask"},
			},
			"connections": []interface{}{},
		},
	})
	actionPermSeedProcess(t, q, procID, def)
	tplSchema := `{"fields":[` +
		`{"id":"f_reason","field":"reason","type":"input"},` +
		`{"id":"f_memo","field":"memo","type":"input"},` +
		`{"id":"f_review","field":"review","type":"input"},` +
		`{"id":"f_secret","field":"secret","type":"input"}]}`
	eng := &templateFormEngine{
		actionPermEngine: actionPermNewEngine(q, map[string]string{procID: def}),
		resolver:         staticFormSchemaResolver{schemas: map[string]string{"tpl-initiator": tplSchema}},
	}
	rs := actionPermNewRuntimeSvc(q, eng)
	rs.processDAO = dao.NewProcessDAOWithQuery(q)
	rs.idGenerator = DefaultIDGenerator
	starter := Actor{UserID: "u1", UserName: "发起人", TenantID: "t1"}

	instID, err := rs.StartProcessInstanceByID(context.Background(), starter, procID, "", map[string]interface{}{
		"reason": "出差", "review": "hack", "secret": "hack-secret",
	}, WithDraft())
	require.NoError(t, err)
	inst, gerr := rs.instanceDAO.Get(context.Background(), instID)
	require.NoError(t, gerr)
	vars := parseTaskVariables(inst.Variables)
	require.Equal(t, "出差", vars["reason"])
	require.NotContains(t, vars, "review")
	require.NotContains(t, vars, "secret")
}

// 草稿保存与草稿激活：存量草稿变量里的 r/h 键按发起人节点表剔除。
func TestDraftSaveAndActivateStripInitiatorBlocked(t *testing.T) {
	rs, db := newPoolTestRS(t)
	rs.idGenerator = NewIDGenerator()
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h"}, nil)
	require.NoError(t, db.Exec(
		`INSERT INTO wf_process (id, process_key, name, version, definition_json, tenant_id, created_by) VALUES (?, ?, ?, ?, ?, ?, 'tester')`,
		"proc-initiator-draft", "proc-initiator-draft", "draft", 1, def, "t1").Error)
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}

	// 草稿创建（发起口径剔值）+ 编辑保存（整体替换前再剔一次）
	draftID, err := rs.StartProcessInstanceByID(context.Background(), starter, "proc-initiator-draft", "",
		map[string]interface{}{"reason": "出差", "secret": "hack"}, WithDraft())
	require.NoError(t, err)
	row := func() map[string]interface{} {
		var raw string
		require.NoError(t, db.Table("wf_instance").Select("variables").Where("id = ?", draftID).Scan(&raw).Error)
		vars, perr := ParseVariablesJSON(&raw)
		require.NoError(t, perr)
		return vars
	}
	require.NotContains(t, row(), "secret", "草稿创建按发起口径剔值")

	require.NoError(t, rs.UpdateDraftVariables(context.Background(), starter, draftID, map[string]interface{}{
		"reason": "出差", "review": "hack", "secret": "hack-secret",
	}))
	vars := row()
	require.Equal(t, "出差", vars["reason"])
	require.NotContains(t, vars, "review")
	require.NotContains(t, vars, "secret")

	// 激活预检：绕过保存口塞入的 r/h 键在激活前剔除
	require.NoError(t, db.Exec(`UPDATE wf_instance SET variables = ? WHERE id = ?`,
		`{"reason":"出差","review":"stale","secret":"stale"}`, draftID).Error)
	ctx, hit := rs.withDraftActivationPreflight(context.Background(), draftID)
	require.True(t, hit)
	pre, ok := ctx.Value(draftActivationPreflightKey{}).(*draftActivationPreflight)
	require.True(t, ok)
	require.NoError(t, pre.starterScopeErr)
	require.NoError(t, pre.prepareErr)
	preparedVars := parseTaskVariables(&pre.finalVariablesJSON)
	require.Equal(t, "出差", preparedVars["reason"])
	require.NotContains(t, preparedVars, "review")
	require.NotContains(t, preparedVars, "secret")
}

// 退回重提：先剔入参 r/h 键再与任务快照合并，审批人已填的值得以保留。
func TestResubmitReturned_StripsBlockedKeepsApproverValues(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-resubmit"
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h"}, nil)
	actionPermSeedProcess(t, q, procID, def)
	eng := actionPermNewEngine(q, map[string]string{procID: def})
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-initiator-resubmit", "task-initiator-resubmit"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	snapshot := `{"reason":"old","review":"approver-r","secret":"approver-h","` + constants.VarsStarterResubmit + `":"请修改"}`
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: taskID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
		TaskDefKey: "gflow_start", Name: "发起", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
		Assignee: secFixStrPtr("starter"), Variables: &snapshot, TenantID: "t1",
		CreatedBy: "system", CreatedAt: time.Now(),
	}))
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}
	ctx := SetUserToCtx(context.Background(), &starter)

	require.NoError(t, svc.ResubmitReturned(ctx, starter, taskID, "", map[string]interface{}{
		"reason": "new", "memo": "m1", "review": "hack", "secret": "hack",
	}))

	// 待修改任务办结即归档：从历史表取行
	done, gerr := q.WfHiTask.WithContext(context.Background()).Where(q.WfHiTask.ID.Eq(taskID)).First()
	require.NoError(t, gerr)
	vars := actionPermVarsOf(t, &model.WfTask{Variables: done.Variables, Status: done.Status})
	require.Equal(t, string(enums.TaskStatusCompleted), done.Status)
	require.Equal(t, "new", vars["reason"], "可填字段更新")
	require.Equal(t, "m1", vars["memo"])
	require.Equal(t, "approver-r", vars["review"], "r 字段入参被剔，审批人已填值保留")
	require.Equal(t, "approver-h", vars["secret"], "h 字段入参被剔，审批人已填值保留")
}

// 待修改任务的变量写接口：r/h 键拒绝，可填键放行。
func TestStarterResubmitVariableWrite_Guard(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-varwrite"
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h", "sf_note": "r"}, nil)
	actionPermSeedProcess(t, q, procID, def)
	eng := actionPermNewEngine(q, map[string]string{procID: def})
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-initiator-vw", "task-initiator-vw"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	marker := `{"` + constants.VarsStarterResubmit + `":"请修改","reason":"old","review":"approver-r"}`
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: taskID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
		TaskDefKey: "gflow_start", Name: "发起", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
		Assignee: secFixStrPtr("starter"), Variables: &marker, TenantID: "t1",
		CreatedBy: "system", CreatedAt: time.Now(),
	}))
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}
	ctx := SetUserToCtx(context.Background(), &starter)

	err := svc.SetTaskVariables(ctx, starter, taskID, map[string]interface{}{"review": "hack"})
	require.ErrorIs(t, err, ErrValidation, "r 字段应拒绝")
	err = svc.SetTaskVariables(ctx, starter, taskID, map[string]interface{}{"items": []interface{}{
		map[string]interface{}{"name": "x", "auditNote": "hack"},
	}})
	require.ErrorIs(t, err, ErrValidation, "含受限列的子表单键应拒绝")
	require.NoError(t, svc.SetTaskVariables(ctx, starter, taskID, map[string]interface{}{"reason": "new"}))

	vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
	require.Equal(t, "new", vars["reason"])
	require.Equal(t, "approver-r", vars["review"])
}

// 外部实例变量接口与信号：r/h 键拒绝（含受限列的子表单键），内部调用放行。
func TestInstanceVariableWrite_InitiatorBlockedGuard(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-instvar"
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h", "sf_note": "r"}, nil)
	actionPermSeedProcess(t, q, procID, def)
	instID := "inst-initiator-instvar"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))

	rs := &RuntimeServiceImpl{
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
		processDAO:    dao.NewProcessDAOWithQuery(q),
		taskDAO:       dao.NewTaskDAOWithQuery(q),
	}
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}
	ctx := SetUserToCtx(context.Background(), &starter)

	err := rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"review": "hack"})
	require.ErrorIs(t, err, ErrValidation, "外部接口写 r 字段应拒绝")
	err = rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"items": []interface{}{
		map[string]interface{}{"name": "x", "auditNote": "hack"},
	}})
	require.ErrorIs(t, err, ErrValidation, "含受限列的子表单写入应拒绝")
	err = rs.Signal(ctx, starter, instID, "go", map[string]interface{}{"secret": "hack"})
	require.ErrorIs(t, err, ErrValidation, "信号携带 h 字段应拒绝")
	require.NoError(t, rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"reason": "ok"}))
	vars, gerr := rs.GetProcessInstanceVariables(ctx, starter, instID)
	require.NoError(t, gerr)
	require.Equal(t, "ok", vars["reason"])
	require.NotContains(t, vars, "review")

	// 内部调用模式（节点产物 / 自动化回写）放行
	internalCtx := WithInternalCallingMode(context.Background())
	require.NoError(t, rs.SetProcessInstanceVariables(internalCtx, SystemActor(), instID, map[string]interface{}{"review": "internal", "secret": "internal"}))
	vars, gerr = rs.GetProcessInstanceVariables(ctx, starter, instID)
	require.NoError(t, gerr)
	require.Equal(t, "internal", vars["review"])
}

// 审批节点未列出的 schema 字段只读，显式 w 才可写。
func TestApprovalComplete_NoDefaultWritableForUnlisted(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-approval"
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h"},
		map[string]interface{}{"f_reason": "w"})
	actionPermSeedProcess(t, q, procID, def)
	eng := actionPermNewEngine(q, map[string]string{procID: def})
	svc := actionPermNewTaskSvc(q, eng)
	approver := Actor{UserID: "approver", UserName: "审批人", TenantID: "t1"}
	ctx := context.Background()
	initialVars := `{"reason":"old","memo":"m0","review":"r0","secret":"s0"}`

	instID, taskID := "inst-initiator-ap", "task-initiator-ap"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, approver.UserID, initialVars)

	err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultApproved,
		Variables:      map[string]interface{}{"reason": "new", "memo": "m1", "review": "r1", "secret": "s1"},
	})
	require.NoError(t, err)
	vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
	require.Equal(t, "new", vars["reason"], "显式 w 字段可写")
	require.Equal(t, "m0", vars["memo"], "未列出的 schema 字段缺省只读")
	require.Equal(t, "r0", vars["review"], "发起人 r 字段保留审批人填入值")
	require.Equal(t, "s0", vars["secret"], "发起人 h 字段保留审批人填入值")
}

// 子流程：启动不剔值（继承豁免已在 TestPrepareStartVariables_StripsInitiatorBlocked
// 覆盖）；回传把子实例产出的受限字段原样带回父实例（回传不按父定义剔除受限字段）。
func TestSubprocessWriteback_KeepsRestrictedFields(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-initiator-parent"
	def := initiatorPermFormDSL(t, map[string]interface{}{"f_review": "r", "f_secret": "h"}, nil)
	actionPermSeedProcess(t, q, procID, def)
	instID := "inst-initiator-parent"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))

	rs := actionPermNewRuntimeSvc(q, actionPermNewEngine(q, map[string]string{procID: def}))
	child := &model.WfInstance{ID: "inst-initiator-child", ProcessID: procID, TenantID: "t1",
		Variables: secFixStrPtr(`{"reason":"c","review":"child-r","secret":"child-h"}`)}
	merged := collectChildOutputVariables(child, []*model.WfTask{
		{ID: "child-task", Status: string(enums.TaskStatusCompleted),
			Variables: secFixStrPtr(`{"review":"task-r","items":[{"name":"n","auditNote":"c"}]}`)},
	})
	require.NoError(t, rs.mergeVariablesIntoInstance(context.Background(), instID, merged))

	parent, gerr := rs.instanceDAO.Get(context.Background(), instID)
	require.NoError(t, gerr)
	vars := parseTaskVariables(parent.Variables)
	require.Equal(t, "task-r", vars["review"], "回传保留子实例的 r 字段值")
	require.Equal(t, "child-h", vars["secret"], "回传保留子实例的 h 字段值")
	require.Equal(t, []interface{}{map[string]interface{}{"name": "n", "auditNote": "c"}}, vars["items"])
}

// initiatorDetailEngine compat 详情测试用：secFixEngine + 按进程 ID 返回定义。
type initiatorDetailEngine struct {
	*secFixEngine
	proc ProcessService
}

func (e *initiatorDetailEngine) GetProcessService() ProcessService { return e.proc }

// 发起人详情视角：h 键剔值（含子表单列）、r 键可见、starterFormPermissions 下发；
// 非发起人与持审批任务的发起人不受影响。
func TestGetProcessInstanceDetail_StarterHiddenFields(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-initiator-detail"
	def := initiatorPermFormDSL(t, map[string]interface{}{
		"f_review": "r", "f_secret": "h", "sf_sec": "h",
	}, nil)
	actionPermSeedProcess(t, q, procID, def)
	now := time.Now()
	startVars := `{"reason":"r1","review":"approver-r","secret":"s1","items":[{"name":"n1","secretNote":"sn1"}]}`

	seedInstance := func(instID string) {
		require.NoError(t, q.WfInstance.Create(&model.WfInstance{
			ID: instID, ProcessID: procID, Name: instID,
			Status: string(enums.InstanceStatusActive), StartUserID: "starter",
			TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
			Variables: secFixStrPtr(startVars),
		}))
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-start-" + instID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: "gflow_start", Name: "发起", TaskType: constants.TaskTypeStartTask,
			Status: string(enums.TaskStatusCompleted), Assignee: secFixStrPtr("starter"),
			TenantID: "t1", CreatedBy: "system", CreatedAt: now,
			ApprovalType: string(enums.ApprovalTypeSingle), Variables: secFixStrPtr(startVars),
		}))
	}

	mkRS := func() *RuntimeServiceImpl {
		taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
		eng := &initiatorDetailEngine{
			secFixEngine: &secFixEngine{taskSvc: taskSvc},
			proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		}
		rs := &RuntimeServiceImpl{
			instanceDAO:    dao.NewInstanceDAOWithQuery(q),
			hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
			taskDAO:        dao.NewTaskDAOWithQuery(q),
			processDAO:     dao.NewProcessDAOWithQuery(q),
			workflowEngine: eng,
		}
		eng.runtimeSvc = rs
		return rs
	}

	t.Run("发起人剔 h 值并下发 starterFormPermissions", func(t *testing.T) {
		seedInstance("inst-initiator-view")
		rs := mkRS()
		starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &starter), starter, "inst-initiator-view")
		require.NoError(t, err)
		require.NotContains(t, resp.Variables, "secret", "h 键值不得透出")
		require.Equal(t, "approver-r", resp.Variables["review"], "r 键值照常可见")
		require.Equal(t, "r1", resp.Variables["reason"])
		items, ok := resp.Variables["items"].([]interface{})
		require.True(t, ok)
		require.Equal(t, []interface{}{map[string]interface{}{"name": "n1"}}, items, "子表单按列剔除 h 列")
		require.Equal(t, map[string]string{"f_secret": "h", "sf_sec": "h"}, resp.StarterFormPermissions)
	})

	t.Run("非发起人视角不受影响", func(t *testing.T) {
		seedInstance("inst-initiator-other")
		rs := mkRS()
		admin := Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &admin), admin, "inst-initiator-other")
		require.NoError(t, err)
		require.Equal(t, "s1", resp.Variables["secret"])
		require.Nil(t, resp.StarterFormPermissions)
	})

	t.Run("持审批任务的发起人不受发起人节点表约束", func(t *testing.T) {
		seedInstance("inst-initiator-self")
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-approval-self", ProcessInstanceID: secFixStrPtr("inst-initiator-self"), ProcessID: procID,
			TaskDefKey: "node-a", Name: "审批", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
			Assignee: secFixStrPtr("starter"), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
			Variables: secFixStrPtr(startVars),
		}))
		rs := mkRS()
		starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &starter), starter, "inst-initiator-self")
		require.NoError(t, err)
		require.Equal(t, "s1", resp.Variables["secret"], "自审按审批人身份查看，不剔值")
		require.Nil(t, resp.StarterFormPermissions)
	})

	t.Run("待修改任务快照同样剔 h 值", func(t *testing.T) {
		seedInstance("inst-initiator-rsview")
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-rs-view", ProcessInstanceID: secFixStrPtr("inst-initiator-rsview"), ProcessID: procID,
			TaskDefKey: "gflow_start", Name: "发起", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
			Assignee: secFixStrPtr("starter"), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
			Variables: secFixStrPtr(`{"` + constants.VarsStarterResubmit + `":"请修改","reason":"r1","review":"approver-r","secret":"s1","items":[{"name":"n1","secretNote":"sn1"}]}`),
		}))
		rs := mkRS()
		starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &starter), starter, "inst-initiator-rsview")
		require.NoError(t, err)
		require.NotContains(t, resp.Variables, "secret")
		require.NotContains(t, resp.CurrentUserActivityTask.Variables, "secret", "待修改任务快照不透出 h 值")
		require.Equal(t, "approver-r", resp.CurrentUserActivityTask.Variables["review"])
		require.Equal(t, map[string]string{"f_secret": "h", "sf_sec": "h"}, resp.StarterFormPermissions)
	})

	t.Run("修改标记不计发起人看不见的键", func(t *testing.T) {
		const instID = "inst-initiator-mark"
		seedInstance(instID)
		ended := now.Add(time.Minute)
		// 审批人只改了 secret（发起人视角 h）：发起人不得看到「被修改过 1 处」
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-approval-mark", ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: "node-a", Name: "审批", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusCompleted), Assignee: secFixStrPtr("approver"),
			TenantID: "t1", CreatedBy: "system", CreatedAt: now, EndedAt: &ended,
			ApprovalType: string(enums.ApprovalTypeSingle),
			Variables:    secFixStrPtr(`{"reason":"r1","review":"approver-r","secret":"s2","items":[{"name":"n1","secretNote":"sn1"}]}`),
		}))
		marked := func(resp *dto.InstanceDetailResponse) (int, int) {
			rows, changes := 0, 0
			for _, row := range resp.Executions {
				if row.FormModified {
					rows++
					changes += row.FormChangedCount
				}
			}
			return rows, changes
		}
		rs := mkRS()
		starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &starter), starter, instID)
		require.NoError(t, err)
		rows, _ := marked(resp)
		require.Zero(t, rows, "只改了 h 键，发起人视角不应出现修改标记")

		admin := Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}
		resp, err = rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &admin), admin, instID)
		require.NoError(t, err)
		rows, changes := marked(resp)
		require.Equal(t, 1, rows, "管理员看得到 secret 的修改")
		require.Equal(t, 1, changes)
	})

	t.Run("待修改任务改派给代理：代理视角同样剔 h 值", func(t *testing.T) {
		seedInstance("inst-initiator-proxy")
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: "t-rs-proxy", ProcessInstanceID: secFixStrPtr("inst-initiator-proxy"), ProcessID: procID,
			TaskDefKey: "gflow_start", Name: "发起", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
			Assignee: secFixStrPtr("proxy"), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
			Variables: secFixStrPtr(`{"` + constants.VarsStarterResubmit + `":"请修改","reason":"r1","review":"approver-r","secret":"s1","items":[{"name":"n1","secretNote":"sn1"}]}`),
		}))
		rs := mkRS()
		proxy := Actor{UserID: "proxy", TenantID: "t1", UserName: "代理"}
		resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &proxy), proxy, "inst-initiator-proxy")
		require.NoError(t, err)
		require.NotContains(t, resp.Variables, "secret", "代理持待修改任务按发起人视角剔 h 值")
		require.NotContains(t, resp.CurrentUserActivityTask.Variables, "secret")
		require.Equal(t, map[string]string{"f_secret": "h", "sf_sec": "h"}, resp.StarterFormPermissions)
	})

	t.Run("我发起的列表剔除 h 值", func(t *testing.T) {
		seedInstance("inst-initiator-list")
		rs := mkRS()
		starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
		instances, total, err := rs.GetMyApplicationsProcessInstanceList(
			SetUserToCtx(ctx, &starter), starter, 1, 10, "inst-initiator-list", "", false, "")
		require.NoError(t, err)
		require.EqualValues(t, 1, total)
		require.Len(t, instances, 1)
		vars := parseTaskVariables(instances[0].Variables)
		require.NotContains(t, vars, "secret", "列表行 h 键值剔除")
		require.Equal(t, "approver-r", vars["review"])
		require.Equal(t, []interface{}{map[string]interface{}{"name": "n1"}}, vars["items"])
	})
}

// 读出口的发起人剔值：实例变量接口、任务变量接口与历史任务读出口（单查 / 列表）
// 对「发起人且无在办审批任务」剔除发起人节点表 h 键值，r 键照常可见；审批人、
// 管理员与持在办审批任务的发起人不受影响；归档实例同口径。
func TestStarterHiddenReadEndpoints(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-initiator-read"
	def := initiatorPermFormDSL(t, map[string]interface{}{
		"f_review": "r", "f_secret": "h", "sf_sec": "h",
	}, nil)
	actionPermSeedProcess(t, q, procID, def)
	now := time.Now()
	instVars := `{"reason":"r1","review":"approver-r","secret":"s1","items":[{"name":"n","secretNote":"sn"}]}`

	seedActiveInstance := func(instID string) {
		require.NoError(t, q.WfInstance.Create(&model.WfInstance{
			ID: instID, ProcessID: procID, Name: instID,
			Status: string(enums.InstanceStatusActive), StartUserID: "starter",
			TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
			Variables: secFixStrPtr(instVars),
		}))
	}
	seedActiveInstance("inst-read")
	seedActiveInstance("inst-read-self")
	seedActiveInstance("inst-task-read")
	// 归档实例：活表查不到，读接口经历史表回退后同口径剔值
	require.NoError(t, q.WfHiInstance.Create(&model.WfHiInstance{
		ID: "inst-read-arch", ProcessID: procID, Name: "inst-read-arch",
		Status: string(enums.InstanceStatusCompleted), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now, EndedAt: &now,
		Variables: secFixStrPtr(instVars),
	}))

	seedUserTask := func(taskID, instID, defKey, assignee, vars, status string, resubmit bool) {
		snapshot := vars
		if resubmit {
			snapshot = `{"` + constants.VarsStarterResubmit + `":"请修改",` + vars[1:]
		}
		require.NoError(t, q.WfTask.Create(&model.WfTask{
			ID: taskID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: defKey, Name: defKey, TaskType: constants.TaskTypeUserTask,
			Status: status, ApprovalType: string(enums.ApprovalTypeSingle),
			Assignee: secFixStrPtr(assignee), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
			Variables: secFixStrPtr(snapshot),
		}))
	}
	// 自审场景：发起人名下挂在办审批票 → 名下任务读 / 实例读均不剔值
	seedUserTask("task-self-ap", "inst-read-self", "node-a", "starter",
		instVars, string(enums.TaskStatusActive), false)
	// 待修改任务（发起人名下、非审批票）+ 审批人在办票，变量快照带审批人已填的 h 值
	taskVars := `{"reason":"old","review":"approver-r","secret":"approver-h"}`
	seedUserTask("task-rs-read", "inst-task-read", "gflow_start", "starter",
		taskVars, string(enums.TaskStatusActive), true)
	seedUserTask("task-ap-read", "inst-task-read", "node-a", "yi",
		taskVars, string(enums.TaskStatusActive), false)

	// 历史任务行：归档实例、在办实例（发起人无票）与在办实例（发起人自审）
	seedHiTaskRow := func(taskID, instID string) {
		require.NoError(t, q.WfHiTask.Create(&model.WfHiTask{
			ID: taskID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: secFixStrPtr("node-a"), Name: "审批", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusCompleted), Assignee: secFixStrPtr("yi"),
			TenantID: "t1", CreatedBy: "system", CreatedAt: now, EndedAt: &now,
			Variables: secFixStrPtr(taskVars),
		}))
	}
	seedHiTaskRow("hi-arch", "inst-read-arch")
	seedHiTaskRow("hi-active-clean", "inst-read")
	seedHiTaskRow("hi-active-self", "inst-read-self")

	eng := &initiatorDetailEngine{
		secFixEngine: &secFixEngine{},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		processDAO:     dao.NewProcessDAOWithQuery(q),
		workflowEngine: eng,
	}
	eng.runtimeSvc = rs
	svc := actionPermNewTaskSvc(q, eng)
	starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
	approver := Actor{UserID: "yi", TenantID: "t1", UserName: "乙"}
	admin := Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}

	t.Run("实例变量接口", func(t *testing.T) {
		cases := []struct {
			name       string
			actor      Actor
			instanceID string
			wantSecret bool
		}{
			{"发起人无在办任务剔 h 值", starter, "inst-read", false},
			{"发起人自审不剔", starter, "inst-read-self", true},
			{"审批人不剔", approver, "inst-read", true},
			{"管理员不剔", admin, "inst-read", true},
			{"归档实例同口径", starter, "inst-read-arch", false},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				vars, err := rs.GetProcessInstanceVariables(SetUserToCtx(ctx, &c.actor), c.actor, c.instanceID)
				require.NoError(t, err)
				require.Equal(t, c.wantSecret, vars["secret"] == "s1")
				require.Equal(t, "approver-r", vars["review"], "r 键照常可见")
				items, ok := vars["items"].([]interface{})
				require.True(t, ok)
				_, secretNoteLeft := items[0].(map[string]interface{})["secretNote"]
				require.Equal(t, c.wantSecret, secretNoteLeft, "子表单 h 列与顶层键同口径")
			})
		}

		// 单键读：h 键等同不存在（返回 nil 值、不报错，与缺失键同口径），r 键照常
		val, err := rs.GetProcessInstanceVariable(SetUserToCtx(ctx, &starter), starter, "inst-read", "secret")
		require.NoError(t, err)
		require.Nil(t, val, "h 键不得透出")
		missing, err := rs.GetProcessInstanceVariable(SetUserToCtx(ctx, &starter), starter, "inst-read", "no-such-key")
		require.NoError(t, err)
		require.Nil(t, missing, "缺失键口径：无值无错")
		val, err = rs.GetProcessInstanceVariable(SetUserToCtx(ctx, &starter), starter, "inst-read", "review")
		require.NoError(t, err)
		require.Equal(t, "approver-r", val)
		val, err = rs.GetProcessInstanceVariable(SetUserToCtx(ctx, &approver), approver, "inst-read", "secret")
		require.NoError(t, err)
		require.Equal(t, "s1", val, "非发起人单键读不受影响")
	})

	t.Run("任务变量接口", func(t *testing.T) {
		cases := []struct {
			name       string
			actor      Actor
			taskID     string
			wantSecret bool
		}{
			{"发起人读待修改任务剔 h 值", starter, "task-rs-read", false},
			{"发起人读审批人任务剔 h 值", starter, "task-ap-read", false},
			{"审批人读自己的任务不剔", approver, "task-ap-read", true},
			{"自审发起人读名下任务不剔", starter, "task-self-ap", true},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				vars, err := svc.GetTaskVariables(SetUserToCtx(ctx, &c.actor), c.actor, c.taskID)
				require.NoError(t, err)
				require.Equal(t, c.wantSecret, vars["secret"] != nil, "h 键可见性")
				require.Equal(t, "approver-r", vars["review"], "r 键照常可见")
			})
		}

		// 单键读：h 键按不存在拒绝（与缺失键同口径），r 键照常
		_, err := svc.GetTaskVariable(SetUserToCtx(ctx, &starter), starter, "task-ap-read", "secret")
		require.ErrorIs(t, err, ErrNotFound, "h 键不得透出")
		val, err := svc.GetTaskVariable(SetUserToCtx(ctx, &starter), starter, "task-ap-read", "review")
		require.NoError(t, err)
		require.Equal(t, "approver-r", val)
		val, err = svc.GetTaskVariable(SetUserToCtx(ctx, &approver), approver, "task-ap-read", "secret")
		require.NoError(t, err)
		require.Equal(t, "approver-h", val, "审批人单键读不受影响")
	})

	t.Run("历史任务单查", func(t *testing.T) {
		cases := []struct {
			name       string
			actor      Actor
			taskID     string
			wantSecret bool
		}{
			{"发起人读归档实例任务剔 h 值", starter, "hi-arch", false},
			{"发起人读在办实例历史行剔 h 值", starter, "hi-active-clean", false},
			{"自审发起人不剔", starter, "hi-active-self", true},
			{"审批人不剔", approver, "hi-arch", true},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				hi, err := rs2HistorySvc(q, eng).GetHistoricTaskInstance(SetUserToCtx(ctx, &c.actor), c.actor, c.taskID)
				require.NoError(t, err)
				require.Equal(t, c.wantSecret, hi.Variables["secret"] == "approver-h")
				require.Equal(t, "approver-r", hi.Variables["review"], "r 键照常可见")
			})
		}
	})

	t.Run("历史任务列表", func(t *testing.T) {
		on := true
		list, _, err := rs2HistorySvc(q, eng).GetHistoricTaskInstances(
			SetUserToCtx(ctx, &starter), starter, &HistoricTaskInstanceQuery{
				IncludeTaskLocalVariables: &on, PageSize: 10,
			})
		require.NoError(t, err)
		byID := map[string]*HistoricTaskInstance{}
		for _, row := range list {
			byID[row.ID] = row
		}
		require.NotContains(t, byID["hi-arch"].Variables, "secret", "发起人列表行 h 键剔除")
		require.Equal(t, "approver-r", byID["hi-arch"].Variables["review"])
		require.NotContains(t, byID["hi-active-clean"].Variables, "secret")
		require.Equal(t, "approver-h", byID["hi-active-self"].Variables["secret"], "自审行不剔")

		listYi, _, err := rs2HistorySvc(q, eng).GetHistoricTaskInstances(
			SetUserToCtx(ctx, &approver), approver, &HistoricTaskInstanceQuery{
				IncludeTaskLocalVariables: &on, PageSize: 10,
			})
		require.NoError(t, err)
		for _, row := range listYi {
			require.Equal(t, "approver-h", row.Variables["secret"], "审批人列表行不剔")
		}
	})
}

// rs2HistorySvc 构造带引擎与运行实例表的 HistoryServiceImpl（发起人剔值测试用）。
func rs2HistorySvc(q *query.Query, eng WorkflowEngine) HistoryService {
	return &HistoryServiceImpl{
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
		hiTaskDAO:     dao.NewHiTaskDAOWithQuery(q),
		processDAO:    dao.NewProcessDAOWithQuery(q),
		taskDAO:       dao.NewTaskDAOWithQuery(q),
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		engine:        eng,
	}
}

// initiatorSPIEngine 在 initiatorDetailEngine 上注入 FormPolicy 并声明 spi 模式。
type initiatorSPIEngine struct {
	*initiatorDetailEngine
	policy FormPolicy
}

func (e *initiatorSPIEngine) GetFormPolicy() FormPolicy             { return e.policy }
func (e *initiatorSPIEngine) GetFormPolicyMode() string             { return FormPolicyModeSPI }
func (e *initiatorSPIEngine) GetAttachmentPolicy() AttachmentPolicy { return NoopAttachmentPolicy{} }

// SPI 模式下读出口的隐藏集来自宿主 detail-starter 只读表（仅 h），剔值口径不变。
func TestStarterHiddenReadEndpoints_SPI(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-initiator-read-spi"
	def := actionPermFormDSL(t, map[string]interface{}{}, true)
	actionPermSeedProcess(t, q, procID, def)
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-read-spi", ProcessID: procID, Name: "spi",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
		Variables: secFixStrPtr(`{"reason":"r1","secret":"s1"}`),
	}))

	policy := &recordingFormPolicy{
		readonlyFn: func(in FormPolicyInput) (map[string]FieldAccess, error) {
			if in.Action == "detail-starter" {
				return map[string]FieldAccess{"f_secret": FieldAccessHidden}, nil
			}
			return map[string]FieldAccess{}, nil
		},
	}
	eng := &initiatorSPIEngine{
		initiatorDetailEngine: &initiatorDetailEngine{
			secFixEngine: &secFixEngine{},
			proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
		},
		policy: policy,
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		processDAO:     dao.NewProcessDAOWithQuery(q),
		workflowEngine: eng,
	}
	eng.runtimeSvc = rs
	starter := Actor{UserID: "starter", TenantID: "t1", UserName: "发起人"}
	approver := Actor{UserID: "yi", TenantID: "t1", UserName: "乙"}

	vars, err := rs.GetProcessInstanceVariables(SetUserToCtx(ctx, &starter), starter, "inst-read-spi")
	require.NoError(t, err)
	require.NotContains(t, vars, "secret", "detail-starter h 键剔除")
	require.Equal(t, "r1", vars["reason"])
	require.Contains(t, policy.actions, "detail-starter", "以 Action=detail-starter 调 ReadonlyFields")

	vars, err = rs.GetProcessInstanceVariables(SetUserToCtx(ctx, &approver), approver, "inst-read-spi")
	require.NoError(t, err)
	require.Equal(t, "s1", vars["secret"], "非发起人不受宿主隐藏表影响")
}

// 审批节点详情出口：子表单整表 w 的列继承 w（与发起人规则无关的继承保留）。
func TestApprovalDetailExit_SubformColumnInheritance(t *testing.T) {
	q := secFixDB(t)
	ctx := context.Background()
	const procID = "proc-initiator-inherit"
	def := initiatorPermFormDSL(t, nil, map[string]interface{}{"f_items": "w"})
	actionPermSeedProcess(t, q, procID, def)
	now := time.Now()
	require.NoError(t, q.WfInstance.Create(&model.WfInstance{
		ID: "inst-initiator-inherit", ProcessID: procID, Name: "继承",
		Status: string(enums.InstanceStatusActive), StartUserID: "starter",
		TenantID: "t1", CreatedBy: "starter", CreatedAt: now,
	}))
	require.NoError(t, q.WfTask.Create(&model.WfTask{
		ID: "t-inherit", ProcessInstanceID: secFixStrPtr("inst-initiator-inherit"), ProcessID: procID,
		TaskDefKey: "node-a", Name: "审批", TaskType: constants.TaskTypeUserTask,
		Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
		Assignee: secFixStrPtr("yi"), TenantID: "t1", CreatedBy: "system", CreatedAt: now,
		Variables: secFixStrPtr(`{"reason":"r1"}`),
	}))

	taskSvc := &TaskServiceImpl{taskDAO: dao.NewTaskDAOWithQuery(q), hiTaskDAO: dao.NewHiTaskDAOWithQuery(q)}
	eng := &initiatorDetailEngine{
		secFixEngine: &secFixEngine{taskSvc: taskSvc},
		proc:         actionPermProcessFake{defs: map[string]string{procID: def}},
	}
	rs := &RuntimeServiceImpl{
		instanceDAO:    dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO:  dao.NewHiInstanceDAOWithQuery(q),
		taskDAO:        dao.NewTaskDAOWithQuery(q),
		workflowEngine: eng,
	}
	eng.runtimeSvc = rs
	yi := Actor{UserID: "yi", TenantID: "t1", UserName: "乙"}
	resp, err := rs.GetProcessInstanceDetail(SetUserToCtx(ctx, &yi), yi, "inst-initiator-inherit")
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"f_items": "w", "sf_name": "w", "sf_note": "w", "sf_sec": "w",
	}, resp.CurrentUserActivityTask.FormPermissions, "整表 w 时列内字段继承 w，其余字段缺省只读不下发")
}

// 发起 / 实例变量 / 发起人详情没有任务节点，宿主策略按 NodeConfig 取发起人节点表。
func TestBuildFormPolicyInput_InitiatorScopeActionsCarryStartNode(t *testing.T) {
	startFP := map[string]interface{}{"f_review": "r", "f_secret": "h"}
	def := &model.WfProcess{ID: "p-initiator", ProcessKey: "p-initiator", TenantID: "t1",
		DefinitionJSON: initiatorPermFormDSL(t, startFP, map[string]interface{}{"f_reason": "w"})}
	rc, err := def.ToRuleChain()
	require.NoError(t, err)

	for _, action := range []string{"start", "resubmit", "instance-variable", "detail-starter"} {
		in := buildFormPolicyInput(context.Background(), nil, nil, nil, def, rc, "", "", "", action, nil, withoutFormSchema())
		require.Equal(t, startFP, in.NodeConfig["formPermissions"], action)
	}

	in := buildFormPolicyInput(context.Background(), nil, nil, nil, def, rc, "", "", "", "detail", nil, withoutFormSchema())
	require.Nil(t, in.NodeConfig)
	in = buildFormPolicyInput(context.Background(), nil, nil, nil, def, rc, "node-a", "", "", "detail", nil, withoutFormSchema())
	require.Equal(t, map[string]interface{}{"f_reason": "w"}, in.NodeConfig["formPermissions"])
}

// schema 不可用时权限表原始键按数据键生效；有 schema 时无 id 字段的键可按数据键命中。
func TestInitiatorHiddenRules_DataKeyFallback(t *testing.T) {
	rc := processDefRuleChain(initiatorPermChain(t, map[string]interface{}{"secret": "h", "review": "r"}))
	rawRules := collectInitiatorFormRules(nil, rc, "")
	require.Equal(t, keySet([]string{"secret", "review"}), rawRules.blockedKeys)
	require.Equal(t, keySet([]string{"secret"}), rawRules.hiddenKeys)

	fromDetailEmptySchema := initiatorHiddenRulesFromDetailPerms(nil, map[string]string{"secret": "h"})
	require.Equal(t, keySet([]string{"secret"}), fromDetailEmptySchema.hiddenKeys)
	require.Equal(t, keySet([]string{"secret"}), fromDetailEmptySchema.blockedKeys)

	fields := []interface{}{
		map[string]interface{}{"id": "f_secret", "field": "secret", "type": "input", "label": "密项"},
		map[string]interface{}{"field": "plain", "type": "input", "label": "无 id 字段"},
	}
	fromDetail := initiatorHiddenRulesFromDetailPerms(fields, map[string]string{"f_secret": "h", "plain": "h"})
	require.Equal(t, keySet([]string{"secret", "plain"}), fromDetail.hiddenKeys)
}

// compat 空权限表：审批节点未配置 formPermissions 时不拦截任何字段写入（缺省放开回归）。
func TestFormFieldWriteBlocked_EmptyTableAllows(t *testing.T) {
	dataKeys := map[string]struct{}{"amount": {}, "reason": {}}
	require.False(t, formFieldWriteBlocked(map[string]interface{}{}, dataKeys, "amount"))
	require.False(t, formFieldWriteBlocked(nil, dataKeys, "reason"))
	// 非空表：未列出的 schema 字段缺省只读
	require.True(t, formFieldWriteBlocked(map[string]interface{}{"reason": "w"}, dataKeys, "amount"))
	require.False(t, formFieldWriteBlocked(map[string]interface{}{"reason": "w"}, dataKeys, "reason"))
}

// 发起人视角判定：发起人无在办审批任务（含只有待认领候选）；待修改任务改派给代理后代理同口径。
func TestStarterViewsRestricted(t *testing.T) {
	inst := &model.WfInstance{ID: "inst-1", StartUserID: "starter"}
	assignee := func(s string) *string { return &s }
	activeUserTask := &model.WfTask{ID: "t1", TaskType: constants.TaskTypeUserTask, TaskDefKey: "node-a",
		Status: string(enums.TaskStatusActive), Assignee: assignee("starter")}
	pendingCandidate := &model.WfTask{ID: "t2", TaskType: constants.TaskTypeUserTask, TaskDefKey: "node-a",
		Status: string(enums.TaskStatusPending), Assignee: assignee("starter")}
	resubmitForProxy := &model.WfTask{ID: "t3", TaskType: constants.TaskTypeUserTask, TaskDefKey: "gflow_start",
		Status: string(enums.TaskStatusActive), Assignee: assignee("proxy"),
		Variables: secFixStrPtr(`{"` + constants.VarsStarterResubmit + `":"请修改"}`)}

	require.True(t, starterViewsRestricted(inst, "starter", nil), "无在办任务：发起人视角")
	require.True(t, starterViewsRestricted(inst, "starter", []*model.WfTask{pendingCandidate}), "待认领候选不算在办审批任务")
	require.False(t, starterViewsRestricted(inst, "starter", []*model.WfTask{activeUserTask}), "自审持有审批任务：按审批人视角")
	require.False(t, starterViewsRestricted(inst, "other", []*model.WfTask{pendingCandidate}), "非发起人不受限")
	require.True(t, starterViewsRestricted(inst, "proxy", []*model.WfTask{resubmitForProxy}), "待修改任务改派给代理：代理按发起人视角")
	require.False(t, starterViewsRestricted(inst, "proxy", nil), "无待修改任务的代理人不受限")
}

// 只改了发起人看不见的子表单列：修改标记不计数；改了可见列照常标记。
func TestMarkFormModified_StripsHiddenSubformColumns(t *testing.T) {
	base := time.Date(2026, 12, 31, 9, 0, 0, 0, time.Local)
	startRow := snapTask("t-start", base.Add(5*time.Minute), `{"items":[{"name":"机票","secretNote":"a"}]}`, base)
	startRow.TaskType = constants.TaskTypeStartTask
	hiddenOnly := snapTask("t-hidden", base.Add(10*time.Minute), `{"items":[{"name":"机票","secretNote":"b"}]}`, base)
	visibleCol := snapTask("t-visible", base.Add(20*time.Minute), `{"items":[{"name":"住宿","secretNote":"b"}]}`, base.Add(time.Minute))
	keys := map[string]struct{}{"items": {}}
	strip := map[string]map[string]struct{}{"items": {"secretNote": {}}}

	approvals := []dto.ExecutionInfo{{TaskID: "t-start"}, {TaskID: "t-hidden"}, {TaskID: "t-visible"}}
	markFormModified([]*model.WfTask{startRow, hiddenOnly, visibleCol}, approvals, keys, strip)
	require.False(t, approvals[1].FormModified, "只改隐藏列不标记")
	require.True(t, approvals[2].FormModified, "改可见列照常标记")
	require.Equal(t, 1, approvals[2].FormChangedCount)

	approvalsNoStrip := []dto.ExecutionInfo{{TaskID: "t-start"}, {TaskID: "t-hidden"}}
	markFormModified([]*model.WfTask{startRow, hiddenOnly}, approvalsNoStrip, keys, nil)
	require.True(t, approvalsNoStrip[1].FormModified, "不剥列时隐藏列变化照常计入（对照）")
}
