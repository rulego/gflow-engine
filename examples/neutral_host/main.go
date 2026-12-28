// Package main 演示"中性宿主"最小接入：不依赖任何特定产品字段（无 form/formKey/
// formPermissions/actionPermissions/starterScope/attachments），仅注入 IdentityService
// 与可选 SQLite 方言即可跑通：部署流程 → 发起实例 → 查询待办 → 审批通过 → 查询详情/历史。
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/examples/internal/demo"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/service/identitytest"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
)

const tenantID = "default"

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatalf("中性宿主示例失败: %v", err)
	}
}

func run(ctx context.Context) error {
	cfg := &config.Config{Database: demo.NewDatabaseConfig()}
	engine, err := service.NewWorkflowEngineBuilder().
		SetName("NeutralHostEngine").
		SetConfig(cfg).
		// 中性宿主只需显式注入 IdentityService；此处使用公开测试辅助包
		SetIdentityService(identitytest.New(identitytest.WithSeedData())).
		// SQLite 方言仅演示零依赖运行；生产可用内置 postgres/mysql
		SetDialectProvider(demo.DialectProvider{}).
		SetIDGenerator(service.NewIDGenerator()).
		Build()
	if err != nil {
		return fmt.Errorf("构建引擎: %w", err)
	}
	if err := engine.Start(ctx); err != nil {
		return fmt.Errorf("启动引擎: %w", err)
	}
	defer engine.Stop(ctx)
	if err := demo.CreateTables(engine.GetDB()); err != nil {
		return fmt.Errorf("建表: %w", err)
	}
	if err := components.RegisterFromEngine(engine); err != nil {
		return fmt.Errorf("注册节点: %w", err)
	}

	processService := engine.GetProcessService()
	runtimeService := engine.GetRuntimeService()
	taskService := engine.GetTaskService()
	historyService := engine.GetHistoryService()

	dsl, err := loadDSL()
	if err != nil {
		return err
	}
	admin := service.Actor{UserID: "admin", TenantID: tenantID, WorkflowAdmin: true}
	if _, err := processService.Deploy(ctx, admin, &model.WfProcess{
		ProcessKey:     "neutral_host_approval",
		Name:           "Neutral Host Approval",
		DefinitionJSON: dsl,
		CreatedBy:      admin.UserID,
		TenantID:       tenantID,
	}, true); err != nil {
		return fmt.Errorf("部署流程: %w", err)
	}

	starter := service.Actor{UserID: "user002", TenantID: tenantID, UserName: "User 2"}
	instanceID, err := runtimeService.StartProcessInstanceByKey(ctx, starter,
		"neutral_host_approval", fmt.Sprintf("neutral-%d", time.Now().UnixNano()),
		map[string]interface{}{"amount": 100})
	if err != nil {
		return fmt.Errorf("发起流程: %w", err)
	}
	fmt.Printf("已发起实例: %s\n", instanceID)

	approver := service.Actor{UserID: "user001", TenantID: tenantID, UserName: "User 1"}
	taskID, err := waitPendingTask(ctx, taskService, approver)
	if err != nil {
		return err
	}
	if err := taskService.CompleteWithApproval(ctx, approver, &service.ApprovalRequest{
		TaskID:         taskID,
		ApprovalResult: enums.ApprovalResultApproved,
		Comment:        "approved by neutral host",
	}); err != nil {
		return fmt.Errorf("审批通过: %w", err)
	}
	fmt.Printf("已审批任务: %s\n", taskID)

	if err := waitCompleted(ctx, runtimeService, starter, instanceID); err != nil {
		return err
	}
	detail, err := runtimeService.GetProcessInstanceDetail(ctx, starter, instanceID)
	if err != nil {
		return fmt.Errorf("查询实例详情: %w", err)
	}
	hist, err := historyService.GetHistoricProcessInstance(ctx, starter, instanceID)
	if err != nil {
		return fmt.Errorf("查询历史实例: %w", err)
	}
	fmt.Printf("详情状态=%s，时间线 %d 条；历史实例=%s\n", detail.InstanceStatus, len(detail.Executions), hist.ID)
	return nil
}

func waitPendingTask(ctx context.Context, taskService service.TaskService, actor service.Actor) (string, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		tasks, _, err := taskService.GetTaskList(ctx, actor, &dto.TaskQuery{
			Assignee: actor.UserID,
			PageRequest: dto.PageRequest{
				Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
				PageSize: 10,
			},
		})
		if err == nil && len(tasks) > 0 {
			return tasks[0].ID, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("等待 %s 待办超时", actor.UserID)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func waitCompleted(ctx context.Context, runtimeService service.RuntimeService, actor service.Actor, instanceID string) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		inst, err := runtimeService.GetProcessInstance(ctx, actor, instanceID)
		if err == nil {
			switch inst.Status {
			case string(enums.InstanceStatusCompleted):
				return nil
			case string(enums.InstanceStatusTerminated), string(enums.InstanceStatusFailed), string(enums.InstanceStatusCancelled):
				return fmt.Errorf("实例非正常终态: %s", inst.Status)
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("等待实例完结超时: %s", instanceID)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func loadDSL() (string, error) {
	for _, p := range []string{"dsl.json", "examples/neutral_host/dsl.json"} {
		if b, err := os.ReadFile(p); err == nil {
			return string(b), nil
		}
	}
	return "", fmt.Errorf("找不到 dsl.json，请在 examples/neutral_host 目录或仓库根目录运行")
}
