package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

// recordingFormPolicy 记录调用并可按测试需要过滤/报错。
type recordingFormPolicy struct {
	actions     []string
	nodeIDs     []string
	inputs      []FormPolicyInput
	filterFn    func(in FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error)
	allowedFn   func(in FormPolicyInput) (map[string]bool, error)
	readonlyFn  func(in FormPolicyInput) (map[string]FieldAccess, error)
	normalizeFn func(in FormPolicyInput, vars map[string]any) (map[string]any, bool)
	diffFn      func(in FormPolicyInput, prev, cur map[string]any) []FieldChange
	startFn     func(in StartPolicyInput) error
}

func (p *recordingFormPolicy) FilterVariables(_ context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
	p.actions = append(p.actions, in.Action)
	p.nodeIDs = append(p.nodeIDs, in.NodeID)
	p.inputs = append(p.inputs, in)
	if p.filterFn != nil {
		return p.filterFn(in, vars)
	}
	return vars, nil, nil
}

func (p *recordingFormPolicy) NormalizeStartVariables(_ context.Context, in FormPolicyInput, vars map[string]any) (map[string]any, bool) {
	p.actions = append(p.actions, in.Action)
	if p.normalizeFn != nil {
		return p.normalizeFn(in, vars)
	}
	return vars, false
}

func (p *recordingFormPolicy) AllowedActions(_ context.Context, in FormPolicyInput) (map[string]bool, error) {
	p.actions = append(p.actions, in.Action)
	p.nodeIDs = append(p.nodeIDs, in.NodeID)
	p.inputs = append(p.inputs, in)
	if p.allowedFn != nil {
		return p.allowedFn(in)
	}
	return map[string]bool{}, nil
}

func (p *recordingFormPolicy) ReadonlyFields(_ context.Context, in FormPolicyInput) (map[string]FieldAccess, error) {
	p.actions = append(p.actions, in.Action)
	p.nodeIDs = append(p.nodeIDs, in.NodeID)
	if p.readonlyFn != nil {
		return p.readonlyFn(in)
	}
	return map[string]FieldAccess{}, nil
}

func (p *recordingFormPolicy) CheckStartAllowed(_ context.Context, in StartPolicyInput) error {
	if p.startFn != nil {
		return p.startFn(in)
	}
	return nil
}

func (p *recordingFormPolicy) DiffVariables(_ context.Context, in FormPolicyInput, prev, cur map[string]any) []FieldChange {
	p.actions = append(p.actions, in.Action)
	if p.diffFn != nil {
		return p.diffFn(in, prev, cur)
	}
	return nil
}

type recordingAttachmentPolicy struct {
	inputs []FormPolicyInput
	refs   [][]dto.ApprovalAttachment
	fn     func(in FormPolicyInput) error
}

func (p *recordingAttachmentPolicy) ResolveFieldKey(_ context.Context, in FormPolicyInput) string {
	p.inputs = append(p.inputs, in)
	return "files"
}

func (p *recordingAttachmentPolicy) ValidateRefs(_ context.Context, in FormPolicyInput, refs []dto.ApprovalAttachment) error {
	p.inputs = append(p.inputs, in)
	p.refs = append(p.refs, refs)
	if p.fn != nil {
		return p.fn(in)
	}
	return nil
}

// spiPolicyEngine 在 actionPermEngine 上注入 FormPolicy/AttachmentPolicy 并声明 spi 模式。
type spiPolicyEngine struct {
	*actionPermEngine
	policy       FormPolicy
	attachPolicy AttachmentPolicy
	mode         string
}

func (e *spiPolicyEngine) GetFormPolicy() FormPolicy { return e.policy }
func (e *spiPolicyEngine) GetAttachmentPolicy() AttachmentPolicy {
	if e.attachPolicy != nil {
		return e.attachPolicy
	}
	return NoopAttachmentPolicy{}
}
func (e *spiPolicyEngine) GetFormPolicyMode() string {
	if e.mode == "" {
		return FormPolicyModeSPI
	}
	return e.mode
}

func newSPIPolicyTaskEngine(q *query.Query, defs map[string]string, policy FormPolicy, attach AttachmentPolicy) *spiPolicyEngine {
	return &spiPolicyEngine{
		actionPermEngine: actionPermNewEngine(q, defs),
		policy:           policy,
		attachPolicy:     attach,
	}
}

func TestComplete_SPIFilterVariablesAndAction(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-complete"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "w"}, true)
	actionPermSeedProcess(t, q, procID, def)
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, nil, nil)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, v := range vars {
				if k != "blocked" {
					out[k] = v
				}
			}
			return out, nil, nil
		},
	}
	eng.policy = policy
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-c1", "task-spi-c1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"amount":1,"blocked":"old"}`)

	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}
	err := svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: taskID, ApprovalResult: enums.ApprovalResultApproved,
		Variables: map[string]any{"amount": 2, "blocked": "hack"},
	})
	require.NoError(t, err)
	require.NotEmpty(t, policy.actions)
	require.Equal(t, "approve", policy.actions[0], "Action 应按 ApprovalResult 映射")
	require.Equal(t, "node-a", policy.nodeIDs[0])
	require.Equal(t, "inst-spi-c1", policy.inputs[0].InstanceID)
	require.Equal(t, "task-spi-c1", policy.inputs[0].TaskID)
	require.Equal(t, "t1", policy.inputs[0].TenantID)

	vars := parseTaskVariables(actionPermReloadTask(t, q, taskID).Variables)
	require.EqualValues(t, 2, vars["amount"])
	require.Equal(t, "old", vars["blocked"], "被 SPI 过滤的键不应落库，既有值保留")
}

func TestComplete_SPIRejectMapsAction(t *testing.T) {
	q := proxyAuditDB(t)
	const procID = "proc-spi-reject"
	def := actionPermFormDSL(t, map[string]interface{}{}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-r1", "task-spi-r1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"amount":1}`)

	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}
	err := svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: taskID, ApprovalResult: enums.ApprovalResultRejected, Comment: "不行",
		Variables: map[string]any{"amount": 2},
	})
	require.NoError(t, err)
	require.Equal(t, "reject", policy.actions[0])
}

func TestComplete_SPIPolicyErrorRollsBack(t *testing.T) {
	q := proxyAuditDB(t)
	const procID = "proc-spi-err"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "w"}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		filterFn: func(FormPolicyInput, map[string]any) (map[string]any, map[string]FieldAccess, error) {
			return nil, nil, ErrValidation
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-e1", "task-spi-e1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"amount":1}`)

	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}
	err := svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
		TaskID: taskID, ApprovalResult: enums.ApprovalResultApproved,
		Variables: map[string]any{"amount": 2},
	})
	require.ErrorIs(t, err, ErrValidation)
	row := actionPermReloadTask(t, q, taskID)
	require.Equal(t, string(enums.TaskStatusActive), row.Status, "策略报错必须回滚，任务保持待办")
	vars := parseTaskVariables(row.Variables)
	require.EqualValues(t, 1, vars["amount"])
}

func TestSetTaskVariables_SPIFilterProbe(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-var"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "r"}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, v := range vars {
				if k != "readonly" {
					out[k] = v
				}
			}
			return out, nil, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-v1", "task-spi-v1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"amount":1}`)
	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}

	err := svc.SetTaskVariables(context.Background(), approver, taskID, map[string]any{"readonly": "x"})
	require.ErrorIs(t, err, ErrValidation)
	require.Equal(t, "variable-write", policy.actions[len(policy.actions)-1])

	require.NoError(t, svc.SetTaskVariables(context.Background(), approver, taskID, map[string]any{"writable": "x"}))
	vars := parseTaskVariables(actionPermReloadTask(t, q, taskID).Variables)
	require.Equal(t, "x", vars["writable"])
}

func TestRejectFormPermissionWrite_SPIStarterResubmitAction(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-resubmit"
	def := actionPermFormDSL(t, map[string]interface{}{}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-rs1", "task-spi-rs1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	policySeedTask(t, q, model.WfTask{
		ID: taskID, ProcessInstanceID: &instID, ProcessID: procID, TaskDefKey: "node-a", Name: "node-a",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusActive), TenantID: "t1",
		CreatedBy: "system", CreatedAt: time.Now(), Assignee: strPtrLocal("starter"),
		Variables: strPtrLocal(`{"_starterResubmit":"补充材料"}`),
	})
	actor := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}

	require.NoError(t, svc.SetTaskVariable(context.Background(), actor, taskID, "memo", "v"))
	require.Equal(t, "resubmit", policy.actions[len(policy.actions)-1],
		"IsStarterResubmitTask 在 spi 下以 Action=resubmit 调 FilterVariables")
}

// TestRejectFormPermissionWrite_SPIReadonlyBlocksResubmitSubformKey resubmit 变量写：
// 宿主对含仅审批人列的子表只剥离列（真实提交值）而保留键，并把该键标为 readonly；
// 引擎写校验必须同时认 readonly，否则变量接口能整块改写子表越权（parity with compat）。
func TestRejectFormPermissionWrite_SPIReadonlyBlocksResubmitSubformKey(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-rs-readonly"
	def := actionPermFormDSL(t, map[string]interface{}{}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := make(map[string]any, len(vars))
			for k, v := range vars {
				out[k] = v
			}
			return out, map[string]FieldAccess{"items": FieldAccessRead}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-spi-rs-ro", "task-spi-rs-ro"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	policySeedTask(t, q, model.WfTask{
		ID: taskID, ProcessInstanceID: &instID, ProcessID: procID, TaskDefKey: "node-a", Name: "node-a",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusActive), TenantID: "t1",
		CreatedBy: "system", CreatedAt: time.Now(), Assignee: strPtrLocal("starter"),
		Variables: strPtrLocal(`{"_starterResubmit":"补充材料","items":[{"name":"a","note":"approver"}]}`),
	})
	actor := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}

	err := svc.SetTaskVariable(context.Background(), actor, taskID, "items", map[string]any{"name": "tamper"})
	require.ErrorIs(t, err, ErrValidation)
	require.Contains(t, err.Error(), "readonly by form permission")
	require.Equal(t, "resubmit", policy.actions[len(policy.actions)-1])

	require.NoError(t, svc.SetTaskVariable(context.Background(), actor, taskID, "memo", "v"))
}

func TestRejectApproverOnlyInstanceVarWrites_SPI(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-instvar"
	def := actionPermFormDSL(t, map[string]interface{}{}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		filterFn: func(_ FormPolicyInput, vars map[string]any) (map[string]any, map[string]FieldAccess, error) {
			out := map[string]any{}
			for k, v := range vars {
				if k != "secret" {
					out[k] = v
				}
			}
			return out, nil, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	rs := &RuntimeServiceImpl{
		workflowEngine: eng,
		processDAO:     dao.NewProcessDAOWithQuery(q),
	}
	inst := &model.WfInstance{ID: "inst-var-1", ProcessID: procID, TenantID: "t1"}

	err := rs.rejectApproverOnlyInstanceVarWrites(context.Background(), inst, "secret")
	require.ErrorIs(t, err, ErrValidation)
	require.Equal(t, "instance-variable", policy.actions[len(policy.actions)-1])

	require.NoError(t, rs.rejectApproverOnlyInstanceVarWrites(context.Background(), inst, "amount"))
}

func TestRequireActionEnabled_SPI(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-action"
	def := actionPermNodeDef(t, map[string]interface{}{"transfer": true})
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		allowedFn: func(in FormPolicyInput) (map[string]bool, error) {
			if in.Action == "transfer" {
				return map[string]bool{"transfer": false}, nil
			}
			return map[string]bool{in.Action: true}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)
	instID := "inst-spi-a1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	task := &model.WfTask{ID: "task-a1", TaskDefKey: "node-a", TaskType: "userTask", ProcessInstanceID: &instID, Variables: strPtrLocal(`{}`)}

	err := svc.requireActionEnabled(context.Background(), task, "transfer")
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Equal(t, "transfer", policy.actions[len(policy.actions)-1])
	require.Equal(t, "node-a", policy.nodeIDs[len(policy.nodeIDs)-1])

	require.NoError(t, svc.requireActionEnabled(context.Background(), task, "urge"))
}

// TestRequireActionEnabled_SPIMissingNodeFailClosed 动作开关 fail-closed 不得因 SPI
// 的 NodeConfig 为空退化成“无显式禁用放行”：节点在当前定义中不存在/任务 DefKey 为空
// 必须与 compat 一样拒绝。
func TestRequireActionEnabled_SPIMissingNodeFailClosed(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-spi-action-missing"
	def := actionPermNodeDef(t, map[string]interface{}{"transfer": true})
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"transfer": true}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)
	instID := "inst-spi-missing-node"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))

	missing := &model.WfTask{ID: "task-missing", TaskDefKey: "node-missing", TaskType: "userTask", ProcessInstanceID: &instID, Variables: strPtrLocal(`{}`)}
	err := svc.requireActionEnabled(context.Background(), missing, "transfer")
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "not found")

	emptyKey := &model.WfTask{ID: "task-empty-key", TaskDefKey: "", TaskType: "userTask", ProcessInstanceID: &instID, Variables: strPtrLocal(`{}`)}
	err = svc.requireActionEnabled(context.Background(), emptyKey, "transfer")
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "invalid instance/defKey")
}

// TestTaskVariables_FormPermissionFailClosed 节点缺失 / 畸形 formPermissions 时
// 变量接口必须 fail-closed，不再静默跳过字段权限过滤。
func TestTaskVariables_FormPermissionFailClosed(t *testing.T) {
	q := secFixDB(t)
	const procID = "proc-formperm-fc"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "r"}, true)
	actionPermSeedProcess(t, q, procID, def)
	policy := &recordingFormPolicy{}
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)
	actor := Actor{UserID: "starter", UserName: "发起人", TenantID: "t1"}

	instID, taskID := "inst-fp-missing-node", "task-fp-missing-node"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	policySeedTask(t, q, model.WfTask{
		ID: taskID, ProcessInstanceID: &instID, ProcessID: procID, TaskDefKey: "ghost-node", Name: "ghost",
		TaskType: constants.TaskTypeUserTask, Status: string(enums.TaskStatusActive), TenantID: "t1",
		CreatedBy: "system", CreatedAt: time.Now(), Assignee: strPtrLocal("starter"),
		Variables: strPtrLocal(`{}`),
	})
	err := svc.SetTaskVariable(context.Background(), actor, taskID, "reason", "tamper")
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "ghost-node")

	// compat 路径同类 fail-closed（畸形 formPermissions / 节点缺失）
	bad := map[string]interface{}{"id": "node-a", "type": "userTask", "additionalInfo": map[string]interface{}{"formPermissions": "bad"}}
	defBad := actionPermDef(t, nil, []interface{}{bad})
	compatProc := "proc-formperm-compat"
	actionPermSeedProcess(t, q, compatProc, defBad)
	compatEng := newSPIPolicyTaskEngine(q, map[string]string{compatProc: defBad}, panicFormPolicy{}, nil)
	compatEng.mode = FormPolicyModeCompat
	compatSvc := actionPermNewTaskSvc(q, compatEng)
	inst2, task2 := "inst-fp-compat", "task-fp-compat"
	actionPermSeedInstance(t, q, inst2, compatProc, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, task2, inst2, compatProc, "starter", `{}`)
	err = compatSvc.SetTaskVariable(context.Background(), actor, task2, "reason", "tamper")
	require.ErrorIs(t, err, ErrPermissionDenied)
}

// TestProxyAudit_SPIUsesPolicy 代审流程级动作开关在 spi 模式下走宿主 AllowedActions。
func TestProxyAudit_SPIUsesPolicy(t *testing.T) {
	q := proxyAuditDB(t)
	proxySeedInstance(t, q, "px-inst-spi")
	proxySeedTask(t, q, "t-px-spi", "px-inst-spi", "a", "yi", `{}`)
	policy := &recordingFormPolicy{
		allowedFn: func(in FormPolicyInput) (map[string]bool, error) {
			if in.Action == "proxyAudit" {
				return map[string]bool{"proxyAudit": false}, nil
			}
			return map[string]bool{}, nil
		},
	}
	eng := newSPIPolicyTaskEngine(q, map[string]string{"proc-px": proxyDefinition(true)}, policy, nil)
	svc := actionPermNewTaskSvc(q, eng)
	actor := Actor{UserID: "admin", UserName: "管理员", TenantID: "t1", WorkflowAdmin: true}
	ctx := SetUserToCtx(context.Background(), &actor)
	err := svc.ProxyAudit(ctx, actor, "t-px-spi", true, "越级确认", nil)
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Contains(t, err.Error(), "已关闭管理员代审")
	require.Contains(t, policy.actions, "proxyAudit")
}

func newSPIAttachmentEngine(q *query.Query, def string, policy FormPolicy, attach AttachmentPolicy) *spiPolicyEngine {
	eng := &actionPermEngine{
		testEngineDouble: testEngineDouble{runtime: &recallRuntimeDouble{q: q}},
		proc:             recallProcessFake{def: def},
		internal:         &recallInternalDouble{},
	}
	return &spiPolicyEngine{actionPermEngine: eng, policy: policy, attachPolicy: attach}
}

func TestUploadAttachment_SPIGateAndValidateRefs(t *testing.T) {
	q := proxyAuditDB(t)
	def := attachmentUploadDefinition(true)
	attachmentSeedProcess(t, q, def)
	attachmentSeedInstance(t, q, "att-inst-spi")
	attachmentSeedTask(t, q, "t-att-spi", "att-inst-spi", "a", string(enums.TaskStatusActive), "yi")

	// 开关显式 false：拒绝且不落意见行
	denyPolicy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"uploadAttachment": false}, nil
		},
	}
	svcDeny := actionPermNewTaskSvc(q, newSPIAttachmentEngine(q, def, denyPolicy, nil))
	err := attachmentApprove(svcDeny, "t-att-spi", "意见", []dto.ApprovalAttachment{attRef("a.pdf", "t1/approval/a.pdf", 10)})
	require.ErrorIs(t, err, ErrPermissionDenied)
	require.Empty(t, attachmentCommentsOf(t, q, "t-att-spi"))

	// 开关 true + 策略拒绝：原错误返回、不落意见行
	customErr := errors.New("tenant storage policy rejected")
	attachPolicy := &recordingAttachmentPolicy{fn: func(FormPolicyInput) error { return customErr }}
	allowPolicy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"uploadAttachment": true}, nil
		},
	}
	svcReject := actionPermNewTaskSvc(q, newSPIAttachmentEngine(q, def, allowPolicy, attachPolicy))
	err = attachmentApprove(svcReject, "t-att-spi", "意见", []dto.ApprovalAttachment{attRef("a.pdf", "t1/approval/a.pdf", 10)})
	require.ErrorIs(t, err, customErr)
	require.Empty(t, attachmentCommentsOf(t, q, "t-att-spi"))
	require.Len(t, attachPolicy.inputs, 1)
	require.Equal(t, "approve", attachPolicy.inputs[0].Action, "附件策略收到的 Action 为调用动作")
	require.Equal(t, "t1", attachPolicy.inputs[0].TenantID)
	require.Empty(t, attachPolicy.inputs[0].FormSchema, "附件校验不依赖表单 schema，不应触发 resolver 查询")

	// 策略放行：跳过旧的 path 租户校验（路径故意跨租户，默认校验必拒）
	okPolicy := &recordingAttachmentPolicy{}
	svcOK := actionPermNewTaskSvc(q, newSPIAttachmentEngine(q, def, allowPolicy, okPolicy))
	err = attachmentApprove(svcOK, "t-att-spi", "意见", []dto.ApprovalAttachment{attRef("a.pdf", "t2/not-this-tenant/a.pdf", 10)})
	require.NoError(t, err)
	require.Len(t, attachmentCommentsOf(t, q, "t-att-spi"), 1)
}

// compat 模式注入会 panic 的策略：所有写路径不得调用 FormPolicy（旧内置逻辑照常）。
func TestCompatModeNeverCallsPolicy(t *testing.T) {
	q := proxyAuditDB(t)
	const procID = "proc-compat-panic"
	def := actionPermFormDSL(t, map[string]interface{}{"f_reason": "r"}, true)
	actionPermSeedProcess(t, q, procID, def)
	eng := newSPIPolicyTaskEngine(q, map[string]string{procID: def}, panicFormPolicy{}, nil)
	eng.mode = FormPolicyModeCompat
	svc := actionPermNewTaskSvc(q, eng)

	instID, taskID := "inst-compat-p1", "task-compat-p1"
	actionPermSeedInstance(t, q, instID, procID, "starter", string(enums.InstanceStatusActive))
	actionPermSeedTask(t, q, taskID, instID, procID, "yi", `{"reason":"old","memo":"m0"}`)
	approver := Actor{UserID: "yi", UserName: "乙", TenantID: "t1"}

	require.NotPanics(t, func() {
		err := svc.CompleteWithApproval(context.Background(), approver, &ApprovalRequest{
			TaskID: taskID, ApprovalResult: enums.ApprovalResultApproved,
			Variables: map[string]any{"reason": "new", "memo": "m1"},
		})
		require.NoError(t, err)
	})
	vars := parseTaskVariables(actionPermReloadTask(t, q, taskID).Variables)
	require.Equal(t, "old", vars["reason"], "compat 原逻辑：显式 r 字段仍拦截")
	require.Equal(t, "m1", vars["memo"], "非表单键不受字段权限限制")
}

func policySeedTask(t *testing.T, q *query.Query, task model.WfTask) {
	t.Helper()
	require.NoError(t, q.WfTask.Create(&task))
}

func strPtrLocal(s string) *string { return &s }

// spiNoAttachmentEngine 声明 SPI 模式但不实现/注入 AttachmentPolicy（模拟宿主漏调
// SetAttachmentPolicy），并暴露可配置的 limits。
type spiNoAttachmentEngine struct {
	*actionPermEngine
	policy FormPolicy
	limits config.Limits
}

func (e *spiNoAttachmentEngine) GetFormPolicy() FormPolicy { return e.policy }
func (e *spiNoAttachmentEngine) GetFormPolicyMode() string { return FormPolicyModeSPI }
func (e *spiNoAttachmentEngine) GetLimits() config.Limits  { return e.limits }

// spi 模式漏注入 AttachmentPolicy 时回落默认校验，但必须使用引擎配置的 limits
// 与任务租户，不得落 NoopAttachmentPolicy 写死的 DefaultLimits。
func TestUploadAttachment_SPIMissingPolicyHonorsConfiguredLimits(t *testing.T) {
	q := proxyAuditDB(t)
	def := attachmentUploadDefinition(true)
	attachmentSeedProcess(t, q, def)
	attachmentSeedInstance(t, q, "att-inst-lim")
	attachmentSeedTask(t, q, "t-att-lim", "att-inst-lim", "a", string(enums.TaskStatusActive), "yi")

	policy := &recordingFormPolicy{
		allowedFn: func(FormPolicyInput) (map[string]bool, error) {
			return map[string]bool{"uploadAttachment": true}, nil
		},
	}
	base := &actionPermEngine{
		testEngineDouble: testEngineDouble{runtime: &recallRuntimeDouble{q: q}},
		proc:             recallProcessFake{def: def},
		internal:         &recallInternalDouble{},
	}
	eng := &spiNoAttachmentEngine{actionPermEngine: base, policy: policy, limits: config.Limits{MaxActionAttachments: 1}}
	svc := actionPermNewTaskSvc(q, eng)
	err := attachmentApprove(svc, "t-att-lim", "意见", []dto.ApprovalAttachment{
		attRef("a.pdf", "t1/approval/a.pdf", 10),
		attRef("b.pdf", "t1/approval/b.pdf", 10),
	})
	require.ErrorIs(t, err, ErrValidation)
	require.Contains(t, err.Error(), "limit 1", "应使用引擎配置的 MaxActionAttachments=1")
	require.Empty(t, attachmentCommentsOf(t, q, "t-att-lim"))
}
