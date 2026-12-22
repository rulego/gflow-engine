package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

// approverOnlyFormDSL 构造带字段级「仅审批人填写」规则的流程定义：
// review/secret 为顶层仅审批人字段（secret 发起页隐藏）；
// items 子表单仅 auditNote 列仅审批人；auditItems 整个子表单仅审批人；
// card 容器仅审批人，其子字段 nested 继承规则。
func approverOnlyFormDSL(t *testing.T, nodeFP map[string]interface{}) string {
	t.Helper()
	fields := []interface{}{
		map[string]interface{}{"id": "f_reason", "field": "reason", "type": "input", "label": "事由"},
		map[string]interface{}{"id": "f_memo", "field": "memo", "type": "input", "label": "备注"},
		map[string]interface{}{"id": "f_review", "field": "review", "type": "input", "label": "审批核定", "fillableBy": "approver"},
		map[string]interface{}{"id": "f_secret", "field": "secret", "type": "input", "label": "内部备注", "fillableBy": "approver", "initiatorVisibility": "hidden"},
		map[string]interface{}{
			"id": "f_items", "field": "items", "type": "subform", "label": "明细",
			"subFields": []interface{}{
				map[string]interface{}{"id": "sf_name", "field": "name", "type": "input", "label": "名称"},
				map[string]interface{}{"id": "sf_note", "field": "auditNote", "type": "input", "label": "核定说明", "fillableBy": "approver"},
			},
		},
		map[string]interface{}{
			"id": "f_audit_items", "field": "auditItems", "type": "subform", "label": "审批明细", "fillableBy": "approver",
			"subFields": []interface{}{
				map[string]interface{}{"id": "sf_a", "field": "a", "type": "input", "label": "A"},
			},
		},
		map[string]interface{}{
			"id": "card_1", "type": "card", "label": "审批区", "fillableBy": "approver",
			"fields": []interface{}{
				map[string]interface{}{"id": "f_nested", "field": "nested", "type": "input", "label": "容器内字段"},
			},
		},
	}
	node := map[string]interface{}{"id": "node-a", "type": "userTask"}
	if nodeFP != nil {
		node["additionalInfo"] = map[string]interface{}{"formPermissions": nodeFP}
	}
	return actionPermMarshal(t, map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id": "p-approver-only", "name": "p-approver-only", "root": true,
			"additionalInfo": map[string]interface{}{
				"form": map[string]interface{}{"fields": fields},
			},
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          []interface{}{node},
			"connections":    []interface{}{},
		},
	})
}

func approverOnlyChain(t *testing.T, nodeFP map[string]interface{}) *model.WfProcess {
	t.Helper()
	return &model.WfProcess{ID: "p-approver-only", ProcessKey: "p-approver-only", TenantID: "t1",
		DefinitionJSON: approverOnlyFormDSL(t, nodeFP)}
}

func TestFilterInitiatorApproverOnlyVars(t *testing.T) {
	proc := approverOnlyChain(t, nil)
	rc := processDefRuleChain(proc)
	require.NotNil(t, rc)
	rules := collectFormFieldRulesFromFields(formSchemaFields(rc))

	vars := map[string]interface{}{
		"reason": "出差",
		"memo":   "keep",
		"review": "hack",
		"secret": "hack-secret",
		"items": []interface{}{
			map[string]interface{}{"name": "交通", "auditNote": "hack"},
			map[string]interface{}{"name": "住宿"},
		},
		"auditItems": []interface{}{
			map[string]interface{}{"a": "hack"},
		},
		"nested": "hack",
		"extra":  "keep",
	}
	out, changed := filterInitiatorApproverOnlyVarsWithRules(vars, rules)
	require.True(t, changed)
	require.Equal(t, "出差", out["reason"])
	require.Equal(t, "keep", out["memo"])
	require.Equal(t, "keep", out["extra"])
	require.NotContains(t, out, "review")
	require.NotContains(t, out, "secret")
	require.NotContains(t, out, "auditItems")
	require.NotContains(t, out, "nested")
	require.Equal(t, []interface{}{
		map[string]interface{}{"name": "交通"},
		map[string]interface{}{"name": "住宿"},
	}, out["items"])

	// 已过滤数据再过滤不应再变更（幂等）
	again, changedAgain := filterInitiatorApproverOnlyVarsWithRules(out, rules)
	require.False(t, changedAgain)
	require.Equal(t, out, again)
}

func TestPrepareStartVariables_FiltersApproverOnly(t *testing.T) {
	proc := approverOnlyChain(t, nil)
	rs := &RuntimeServiceImpl{}
	vars := map[string]interface{}{
		"reason": "出差",
		"review": "hack",
		"secret": "hack",
		"items":  []interface{}{map[string]interface{}{"name": "交通", "auditNote": "hack"}},
	}
	out, err := rs.prepareStartVariables(context.Background(), proc, Actor{UserID: "u1", TenantID: "t1"}, vars, true, "")
	require.NoError(t, err)
	require.Equal(t, "出差", out["reason"])
	require.NotContains(t, out, "review")
	require.NotContains(t, out, "secret")
	require.Equal(t, []interface{}{map[string]interface{}{"name": "交通"}}, out["items"])

	// subProcess 子实例继承父变量：不按子流程发起页规则裁剪
	inherited := map[string]interface{}{"reason": "出差", "review": "from-parent"}
	subOut, err := rs.prepareStartVariables(context.Background(), proc, Actor{UserID: "u1", TenantID: "t1"}, inherited, true, "parent-inst")
	require.NoError(t, err)
	require.Equal(t, "from-parent", subOut["review"])
}

func TestApprovalNodeFormPermissions(t *testing.T) {
	proc := approverOnlyChain(t, nil)
	rc := processDefRuleChain(proc)
	require.NotNil(t, rc)
	fields := formSchemaFields(rc)

	// 稀疏节点表：显式 r/h 尊重，未配置的仅审批人字段补 w，普通未配置字段不补
	out := approvalNodeFormPermissionsFromFields(fields, map[string]interface{}{
		"f_reason": "r",
		"f_review": "h",
	}, true)
	require.Equal(t, "r", out["f_reason"])
	require.Equal(t, "h", out["f_review"])
	require.Equal(t, "w", out["f_secret"], "未配置的仅审批人字段缺省可编辑")
	require.Equal(t, "w", out["f_nested"], "容器继承的仅审批人字段缺省可编辑")
	require.Equal(t, "w", out["sf_note"], "子表单仅审批人列缺省可编辑")
	require.NotContains(t, out, "f_memo", "普通字段不补缺省")

	// 节点无权限配置：只下发仅审批人字段的缺省 w（其余保持只读由渲染器缺省）
	out2 := approvalNodeFormPermissionsFromFields(fields, nil, false)
	require.Equal(t, map[string]string{
		"f_review": "w", "f_secret": "w", "card_1": "w", "f_nested": "w",
		"f_audit_items": "w", "sf_a": "w", "sf_note": "w",
	}, out2)

	// 无仅审批人字段的流程：保持原归一化结果
	plain := &model.WfProcess{ID: "p-plain", DefinitionJSON: actionPermFormDSL(t, map[string]interface{}{}, true)}
	plainOut := approvalNodeFormPermissionsFromFields(formSchemaFields(processDefRuleChain(plain)), map[string]interface{}{"f_reason": "r"}, true)
	require.Equal(t, map[string]string{"f_reason": "r"}, plainOut)

	// 子表单整表显式 w：列内未配置字段继承 w（稀疏表缺省只读的例外）
	outSub := approvalNodeFormPermissionsFromFields(fields, map[string]interface{}{"f_items": "w"}, true)
	require.Equal(t, "w", outSub["f_items"])
	require.Equal(t, "w", outSub["sf_name"], "子表单列应继承整表 w")
}

func TestApproverOnly_CompleteAndVariableWrite(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-approver-only"
	def := approverOnlyFormDSL(t, map[string]interface{}{"f_reason": "r"})
	actionPermSeedProcess(t, q, procID, def)
	eng := actionPermNewEngine(q, map[string]string{procID: def})
	svc := actionPermNewTaskSvc(q, eng)
	approver := Actor{UserID: "approver", UserName: "审批人", TenantID: "t1"}
	ctx := context.Background()
	initialVars := `{"reason":"old","memo":"m0","review":"r0","secret":"s0"}`

	t.Run("审批提交：仅审批人字段未显式配置时缺省可写，普通未配置字段仍只读", func(t *testing.T) {
		instID, taskID := "inst-ao-complete", "task-ao-complete"
		actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procID, approver.UserID, initialVars)

		err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables:      map[string]interface{}{"reason": "new", "memo": "m1", "review": "r1", "secret": "s1"},
		})
		require.NoError(t, err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "old", vars["reason"], "显式 r 字段不可覆盖")
		require.Equal(t, "m0", vars["memo"], "普通未配置字段缺省只读")
		require.Equal(t, "r1", vars["review"], "仅审批人字段缺省可写")
		require.Equal(t, "s1", vars["secret"], "仅审批人字段缺省可写")
	})

	t.Run("节点显式把仅审批人字段配为只读仍拦截", func(t *testing.T) {
		const procExplicit = "proc-approver-only-explicit"
		defExplicit := approverOnlyFormDSL(t, map[string]interface{}{"f_review": "r"})
		actionPermSeedProcess(t, q, procExplicit, defExplicit)
		eng2 := actionPermNewEngine(q, map[string]string{procExplicit: defExplicit})
		svc2 := actionPermNewTaskSvc(q, eng2)
		instID, taskID := "inst-ao-explicit", "task-ao-explicit"
		actionPermSeedInstance(t, q, instID, procExplicit, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procExplicit, approver.UserID, initialVars)

		err := svc2.CompleteWithApproval(ctx, approver, &ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Variables:      map[string]interface{}{"review": "new", "secret": "s1"},
		})
		require.NoError(t, err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "r0", vars["review"], "节点显式只读优先")
		require.Equal(t, "s1", vars["secret"])
	})

	t.Run("审批任务变量接口：仅审批人字段可写，普通未配置字段被拒", func(t *testing.T) {
		instID, taskID := "inst-ao-var", "task-ao-var"
		actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
		actionPermSeedTask(t, q, taskID, instID, procID, approver.UserID, initialVars)

		require.NoError(t, svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"review": "via-var"}))
		err := svc.SetTaskVariables(ctx, approver, taskID, map[string]interface{}{"memo": "hack"})
		require.True(t, errors.Is(err, ErrValidation), "普通未配置字段应拒绝，got %v", err)
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "via-var", vars["review"])
		require.Equal(t, "m0", vars["memo"])
	})

	t.Run("发起人待修改任务的变量接口：仅审批人字段被拒，普通字段可写", func(t *testing.T) {
		instID, taskID := "inst-ao-resubmit", "task-ao-resubmit"
		actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
		marker := `{"` + constants.VarsStarterResubmit + `":"请修改","reason":"old","review":"r0"}`
		task := &model.WfTask{
			ID: taskID, ProcessInstanceID: secFixStrPtr(instID), ProcessID: procID,
			TaskDefKey: "start", Name: "发起", TaskType: constants.TaskTypeUserTask,
			Status: string(enums.TaskStatusActive), ApprovalType: string(enums.ApprovalTypeSingle),
			Assignee: secFixStrPtr("starter"), Variables: &marker, TenantID: "t1",
			CreatedBy: "system", CreatedAt: time.Now(),
		}
		require.NoError(t, q.WfTask.Create(task))
		starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}

		err := svc.SetTaskVariables(ctx, starter, taskID, map[string]interface{}{"review": "hack"})
		require.True(t, errors.Is(err, ErrValidation), "仅审批人字段应拒绝，got %v", err)
		require.NoError(t, svc.SetTaskVariables(ctx, starter, taskID, map[string]interface{}{"reason": "new"}))
		vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
		require.Equal(t, "new", vars["reason"])
		require.Equal(t, "r0", vars["review"])
	})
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

func TestApproverOnly_TemplateFormKeyResolver(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-ao-template"
	// 模板引用型：DSL 只存 formKey，不内联 form schema
	def := actionPermMarshal(t, map[string]interface{}{
		"ruleChain": map[string]interface{}{
			"id": "p-ao-template", "name": "p-ao-template", "root": true,
			"additionalInfo": map[string]interface{}{"formType": "design", "formKey": "tpl-ao"},
		},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []interface{}{map[string]interface{}{
				"id": "node-a", "type": "userTask",
				"additionalInfo": map[string]interface{}{"formPermissions": map[string]interface{}{"f_reason": "r"}},
			}},
			"connections": []interface{}{},
		},
	})
	actionPermSeedProcess(t, q, procID, def)
	tplSchema := `{"fields":[` +
		`{"id":"f_reason","field":"reason","type":"input"},` +
		`{"id":"f_memo","field":"memo","type":"input"},` +
		`{"id":"f_review","field":"review","type":"input","fillableBy":"approver"},` +
		`{"id":"f_secret","field":"secret","type":"input","fillableBy":"approver","initiatorVisibility":"hidden"}]}`
	eng := &templateFormEngine{
		actionPermEngine: actionPermNewEngine(q, map[string]string{procID: def}),
		resolver:         staticFormSchemaResolver{schemas: map[string]string{"tpl-ao": tplSchema}},
	}
	svc := actionPermNewTaskSvc(q, eng)
	approver := Actor{UserID: "approver", UserName: "审批人", TenantID: "t1"}
	ctx := context.Background()
	initialVars := `{"reason":"old","memo":"m0","review":"r0","secret":"s0"}`

	instID, taskID := "inst-ao-template", "task-ao-template"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, approver.UserID, initialVars)

	err := svc.CompleteWithApproval(ctx, approver, &ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultApproved,
		Variables:      map[string]interface{}{"reason": "new", "memo": "m1", "review": "r1", "secret": "s1"},
	})
	require.NoError(t, err)
	vars := actionPermVarsOf(t, actionPermReloadTask(t, q, taskID))
	require.Equal(t, "old", vars["reason"], "模板 schema 解析后显式 r 生效")
	require.Equal(t, "m0", vars["memo"], "普通未配置字段缺省只读")
	require.Equal(t, "r1", vars["review"], "仅审批人字段缺省可写")
	require.Equal(t, "s1", vars["secret"], "仅审批人字段缺省可写")
}

func TestInstanceVariableWrite_ApproverOnlyGuard(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-ao-instvar"
	def := approverOnlyFormDSL(t, nil)
	actionPermSeedProcess(t, q, procID, def)
	instID := "inst-ao-instvar"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))

	rs := &RuntimeServiceImpl{
		instanceDAO:   dao.NewInstanceDAOWithQuery(q),
		hiInstanceDAO: dao.NewHiInstanceDAOWithQuery(q),
		processDAO:    dao.NewProcessDAOWithQuery(q),
		taskDAO:       dao.NewTaskDAOWithQuery(q),
	}
	starter := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}
	ctx := context.Background()

	err := rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"review": "hack"})
	require.True(t, errors.Is(err, ErrValidation), "外部接口写仅审批人字段应拒绝，got %v", err)
	err = rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"items": []interface{}{
		map[string]interface{}{"name": "x", "auditNote": "hack"},
	}})
	require.True(t, errors.Is(err, ErrValidation), "含仅审批人列的子表单写入应拒绝，got %v", err)
	require.NoError(t, rs.SetProcessInstanceVariables(ctx, starter, instID, map[string]interface{}{"reason": "ok"}))
	vars, gerr := rs.GetProcessInstanceVariables(ctx, starter, instID)
	require.NoError(t, gerr)
	require.Equal(t, "ok", vars["reason"])
	require.NotContains(t, vars, "review")

	// 内部调用模式（节点产物 / 自动化回写）放行
	internalCtx := WithInternalCallingMode(context.Background())
	require.NoError(t, rs.SetProcessInstanceVariables(internalCtx, SystemActor(), instID, map[string]interface{}{"review": "internal"}))
	vars, gerr = rs.GetProcessInstanceVariables(ctx, starter, instID)
	require.NoError(t, gerr)
	require.Equal(t, "internal", vars["review"])
}
