package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/enums"
)

// displayNameIdentity 在 IdentityService 之上叠加可选扩展 UserDisplayNameResolver。
type displayNameIdentity struct {
	*mockIdentityService
	names map[string]string
	err   error
}

func (d *displayNameIdentity) GetUserDisplayName(_ context.Context, _ string, userID string) (string, error) {
	if d.err != nil {
		return "", d.err
	}
	return d.names[userID], nil
}

func TestDisplayUserName_Fallbacks(t *testing.T) {
	svc := &TaskServiceImpl{workflowEngine: &reassignListenerEngine{identity: &displayNameIdentity{names: map[string]string{"u1": "张三"}}}}
	require.Equal(t, "张三", svc.displayUserName(context.Background(), "t1", "u1"))
	require.Equal(t, "（未签收）", svc.displayUserName(context.Background(), "t1", ""))

	errSvc := &TaskServiceImpl{workflowEngine: &reassignListenerEngine{identity: &displayNameIdentity{err: errors.New("boom")}}}
	require.Equal(t, "u1", errSvc.displayUserName(context.Background(), "t1", "u1"), "解析失败退回用户 ID")
}

// 强制改派系统评论用姓名替代用户 ID。
func TestReassign_SystemCommentUsesDisplayNames(t *testing.T) {
	d := reassignTestDB(t)
	ctx := context.Background()
	oldAssignee := "userA"
	require.NoError(t, d.Create(ctx, &model.WfTask{
		ID:         "task-display-name",
		Status:     string(enums.TaskStatusActive),
		Assignee:   &oldAssignee,
		TenantID:   "t1",
		TaskDefKey: "approve",
		Name:       "审批",
		TaskType:   "user_task",
		CreatedAt:  time.Now(),
		CreatedBy:  "system",
	}))
	identity := &displayNameIdentity{names: map[string]string{"userA": "张三", "userB": "李四"}}
	svc := &TaskServiceImpl{
		taskDAO: d, idGenerator: NewIDGenerator(),
		workflowEngine: &reassignListenerEngine{identity: identity},
	}
	_, err := svc.Reassign(ctx, Actor{UserID: "admin1", TenantID: "t1", WorkflowAdmin: true}, "task-display-name", "userB", "负载调整")
	require.NoError(t, err)

	var comment struct{ Content string }
	require.NoError(t, d.Query.WfTaskComment.WithContext(ctx).
		Where(d.Query.WfTaskComment.TaskID.Eq("task-display-name")).
		Scan(&comment))
	require.Contains(t, comment.Content, "强制改派：原办理人 张三 → 新办理人 李四")
	require.Contains(t, comment.Content, "负载调整")
	require.NotContains(t, comment.Content, "userA")
	require.NotContains(t, comment.Content, "userB")
}

// 代审系统评论用姓名替代用户 ID。
func TestProxyAudit_SystemCommentUsesDisplayNames(t *testing.T) {
	q := proxyAuditDB(t)
	proxySeedInstance(t, q, "px-inst-names")
	proxySeedTask(t, q, "t-px-names", "px-inst-names", "a", "yi", `{"amount":100}`)

	svc, eng := newRecallSvc(q, proxyDefinition(true), func(context.Context, TaskEvent) {})
	eng.identity = &displayNameIdentity{names: map[string]string{"admin": "管理员王", "yi": "易一"}}

	ctx := SetUserToCtx(context.Background(), &Actor{UserID: "admin", TenantID: "t1", UserName: "admin", WorkflowAdmin: true})
	require.NoError(t, svc.ProxyAudit(ctx, Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}, "t-px-names", true, "越级确认", nil))

	comments := proxyCommentsOf(t, q, "t-px-names")
	require.Len(t, comments, 2, "意见 + 系统评论两条")
	sys := ""
	for _, c := range comments {
		if c.Content != "越级确认" {
			sys = c.Content
		}
	}
	require.Equal(t, "代审：管理员 管理员王 代 易一 通过该审批", sys)
}
