// Package main 演示 GFlow Engine 的两个扩展点：任务动作拦截器与自定义超时动作。
// 流程：员工提交 → 主管审批（审批节点配置 timeout.action=escalate）。
//
// 演示内容：
//  1. 动作拦截器：审批意见为空时否决本次审批（错误带 ErrValidation 哨兵，宿主映射 400）；
//     非空时往审批入参补 reviewedByInterceptor 变量，随审批落进流程变量
//  2. 自定义超时动作：节点 timeout.action 配 escalate 时，到期由 RunOverdueActions
//     巡检交给注册的处理器执行
//
// 默认使用内存 SQLite，零依赖直接 go run 即可（进程退出数据即清空）；
// 连接外部数据库见 examples/leave_approval/README.md（GFLOW_DSN / GFLOW_DRIVER）。
// 扩展点的完整说明见 docs/extending.md 第 3、4 节。
//
// 运行：
//
//	go run .
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/examples/internal/demo"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
	"github.com/rulego/gflow-engine/service/identitytest"
	"github.com/rulego/gflow-engine/types/dto"
	"github.com/rulego/gflow-engine/types/enums"
	"gorm.io/gorm"
)

func main() {
	ctx := context.Background()

	cfg := &config.Config{Database: databaseConfig()}

	// NewIDGenerator 为流程/实例/任务生成 UUID 主键；
	// AddActionInterceptor 在动作进入状态机事务前执行，可否决或改写入参
	builder := service.NewWorkflowEngineBuilder().
		SetName("CustomExtensionEngine").
		SetConfig(cfg).
		SetIdentityService(identitytest.New(identitytest.WithSeedData())).
		SetIDGenerator(service.NewIDGenerator()).
		// 拦截器：审批意见必填，通过后补一个变量
		AddActionInterceptor(service.ActionInterceptorFunc(func(_ context.Context, in *service.ActionInput) error {
			if in.Action != service.TaskActionApprove {
				return nil
			}
			if strings.TrimSpace(in.Comment) == "" {
				// 否决：错误带 ErrValidation 哨兵，保留校验错误类别（宿主映射 400）
				return fmt.Errorf("审批意见不能为空: %w", service.ErrValidation)
			}
			// 改写：Variables 为 nil 时先赋一个新 map；
			// 改写后的变量仍要过引擎的保留键过滤
			if in.Variables == nil {
				in.Variables = map[string]interface{}{}
			}
			in.Variables["reviewedByInterceptor"] = true
			return nil
		}))
	if cfg.Database.Driver == demo.Driver {
		// 引擎默认不带 SQLite 方言，演示模式注入 examples/internal/demo 的 provider
		builder = builder.SetDialectProvider(demo.DialectProvider{})
	}
	engine, err := builder.Build()
	if err != nil {
		log.Fatalf("构建工作流引擎失败: %v", err)
	}
	if err := engine.Start(ctx); err != nil {
		log.Fatalf("启动工作流引擎失败: %v", err)
	}
	defer engine.Stop(ctx)

	if cfg.Database.Driver == demo.Driver {
		// SQLite 演示模式自建全部工作流表；PG/MySQL 用 scripts/ 初始化脚本建表
		if err := demo.CreateTables(engine.GetDB()); err != nil {
			log.Fatalf("SQLite 建表失败: %v", err)
		}
		// demo 包的建表 DDL 缺生产 schema 的两列，在此补齐（见 ensureDemoColumns）
		if err := ensureDemoColumns(engine.GetDB()); err != nil {
			log.Fatalf("校验演示库表结构失败: %v", err)
		}
	}

	// 注册全部 BPM 节点：拦截器与超时动作不依赖组件注册，先于部署完成即可
	if err := components.RegisterFromEngine(engine); err != nil {
		log.Fatalf("注册工作流组件失败: %v", err)
	}

	// 自定义超时动作：节点 timeout.action 配 escalate 时到期走这里。
	// 必须先注册再部署，部署期校验只放行内置动作名与已注册的动作名
	if err := service.RegisterTimeoutActionHandler("escalate", service.TimeoutActionHandlerFunc(
		func(_ context.Context, task *model.WfTask) error {
			// 处理器要幂等：失败的任务下一轮巡检会重试
			fmt.Printf("  [升级] 任务 %s 超时，已通知主管\n", task.ID)
			return nil
		})); err != nil {
		log.Fatalf("注册超时动作失败: %v", err)
	}

	if err := deployProcess(ctx, engine); err != nil {
		log.Fatalf("部署流程失败: %v", err)
	}
	fmt.Println("二次开发示例流程部署成功（processKey=custom_extension）")

	runDemo(ctx, engine)
}

// deployProcess 从 dsl.json 加载流程 DSL 并部署为新版本。
func deployProcess(ctx context.Context, engine service.WorkflowEngine) error {
	dsl, err := loadDSL()
	if err != nil {
		return err
	}

	// 部署是管理操作，操作人须是工作流管理员
	admin := service.Actor{
		UserID:        "admin",
		UserName:      "系统管理员",
		TenantID:      "default",
		WorkflowAdmin: true,
	}

	description := "二次开发示例：动作拦截器 + 自定义超时动作"
	_, err = engine.GetProcessService().Deploy(ctx, admin, &model.WfProcess{
		ProcessKey:     "custom_extension",
		Name:           "二次开发示例流程",
		Description:    &description,
		DefinitionJSON: dsl,
		CreatedBy:      "admin",
		TenantID:       "default",
	}, true) // duplicate=true：已存在时创建新版本
	return err
}

// runDemo 依次演示：空意见审批被拦截器否决；带意见审批通过，
// 拦截器补的变量落进流程变量。
func runDemo(ctx context.Context, engine service.WorkflowEngine) {
	taskService := engine.GetTaskService()
	runtimeService := engine.GetRuntimeService()

	// 员工发起流程
	instanceID, err := runtimeService.StartProcessInstanceByKey(ctx, service.Actor{
		UserID:   "emp001",
		UserName: "张三",
		TenantID: "default",
	}, "custom_extension",
		fmt.Sprintf("custom_ext_%d", time.Now().Unix()),
		map[string]interface{}{
			"employeeId":   "emp001",
			"employeeName": "张三",
			"reason":       "首次接入扩展点演示",
		})
	if err != nil {
		log.Fatalf("发起流程失败: %v", err)
	}
	fmt.Printf("  员工 emp001 提交申请，流程实例: %s\n", instanceID)

	// 等待主管待办出现（首节点任务是异步创建的）
	taskID := waitTask(ctx, taskService, "mgr001")

	// 演示一：空审批意见 → 拦截器否决，错误透出给调用方
	err = taskService.CompleteWithApproval(ctx, service.Actor{UserID: "mgr001", TenantID: "default"},
		&service.ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Comment:        "",
		})
	if err != nil {
		fmt.Printf("  [拦截器否决] 空审批意见被拒绝: %v\n", err)
	} else {
		log.Fatal("预期空审批意见被拦截器否决，实际通过了")
	}

	// 演示二：带审批意见 → 拦截器放行并补 reviewedByInterceptor 变量
	if err := taskService.CompleteWithApproval(ctx, service.Actor{UserID: "mgr001", TenantID: "default"},
		&service.ApprovalRequest{
			TaskID:         taskID,
			ApprovalResult: enums.ApprovalResultApproved,
			Comment:        "同意，已确认扩展点接线",
			Variables: map[string]interface{}{
				"approved":   true,
				"comment":    "同意，已确认扩展点接线",
				"approvedBy": "mgr001",
				"status":     "approved",
			},
		}); err != nil {
		log.Fatalf("审批失败(task=%s): %v", taskID, err)
	}
	fmt.Printf("  [审批通过] mgr001 完成任务 %s，意见：同意，已确认扩展点接线\n", taskID)

	printInstanceVariables(ctx, runtimeService, instanceID)
}

// waitTask 轮询等待 userID 的待办任务出现并返回任务 ID（10 秒超时）。
// 任务创建是异步的（节点在独立 goroutine 中执行）；
// 生产系统可改用事件监听器推送，避免轮询。
func waitTask(ctx context.Context, taskService service.TaskService, userID string) string {
	deadline := time.Now().Add(10 * time.Second)
	for {
		tasks, _, err := taskService.GetTaskList(ctx, service.ActorFromCtx(ctx), &dto.TaskQuery{
			Assignee: userID,
			PageRequest: dto.PageRequest{
				Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
				PageSize: 100,
			},
		})
		if err != nil {
			log.Fatalf("查询 %s 的待办失败: %v", userID, err)
		}
		if len(tasks) > 0 {
			return tasks[0].ID
		}
		if time.Now().After(deadline) {
			log.Fatalf("%s 在 10 秒内未出现待办任务", userID)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// printInstanceVariables 等实例到达终态（完结是异步归档的，归档后查询回落历史表）
// 并打印流程变量，确认拦截器补的 reviewedByInterceptor 已落库。
func printInstanceVariables(ctx context.Context, runtimeService service.RuntimeService, instanceID string) {
	deadline := time.Now().Add(10 * time.Second)
	var instance *model.WfInstance
	for {
		inst, err := runtimeService.GetProcessInstance(ctx, service.Actor{UserID: "emp001", TenantID: "default"}, instanceID)
		if err != nil {
			log.Fatalf("查询流程状态失败: %v", err)
		}
		instance = inst
		if instanceFinished(inst.Status) || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	variables := map[string]interface{}{}
	if instance.Variables != nil && *instance.Variables != "" {
		if err := json.Unmarshal([]byte(*instance.Variables), &variables); err != nil {
			log.Fatalf("解析流程变量失败: %v", err)
		}
	}
	fmt.Printf("  流程实例 %s 最终状态: %s\n", instanceID, instance.Status)
	fmt.Printf("  流程变量: reviewedByInterceptor=%v comment=%v status=%v\n",
		variables["reviewedByInterceptor"], variables["comment"], variables["status"])
}

// instanceFinished 判断实例是否已到终态（completed/terminated/failed）。
func instanceFinished(status string) bool {
	switch status {
	case "completed", "terminated", "failed":
		return true
	}
	return false
}

// ensureDemoColumns 确保 SQLite 演示库带上生产 schema 中的两列：
// wf_task_comment.attachments（审批意见的伴生附件引用）与
// wf_hi_task.prev_assignee（流转轨迹的前一任办理人）。
func ensureDemoColumns(db *gorm.DB) error {
	for _, c := range []struct{ table, column string }{
		{"wf_task_comment", "attachments"},
		{"wf_hi_task", "prev_assignee"},
	} {
		var count int64
		if err := db.Raw(`SELECT count(*) FROM pragma_table_info(?) WHERE name = ?`, c.table, c.column).
			Scan(&count).Error; err != nil {
			return err
		}
		if count > 0 {
			continue
		}
		if err := db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s TEXT", c.table, c.column)).Error; err != nil {
			return err
		}
	}
	return nil
}

// loadDSL 读取 dsl.json，兼容从示例目录或仓库根目录运行。
func loadDSL() (string, error) {
	for _, p := range []string{"dsl.json", "examples/custom_extension/dsl.json"} {
		if b, err := os.ReadFile(p); err == nil {
			return string(b), nil
		}
	}
	return "", fmt.Errorf("找不到 dsl.json，请在 examples/custom_extension 目录或仓库根目录运行")
}

// databaseConfig 默认使用内存 SQLite；设置 GFLOW_DSN 时切换到外部数据库
// （driver 用 GFLOW_DRIVER 指定，默认 postgres），需先按
// scripts/00.init_bpm_pg.sql / 00.init_bpm_mysql.sql 初始化 gflow 库。
func databaseConfig() *config.DatabaseConfig {
	if dsn := os.Getenv("GFLOW_DSN"); dsn != "" {
		driver := os.Getenv("GFLOW_DRIVER")
		if driver == "" {
			driver = "postgres"
		}
		return &config.DatabaseConfig{
			Driver:       driver,
			Dsn:          dsn,
			MaxOpenConns: 10,
			MaxIdleConns: 5,
		}
	}
	return demo.NewDatabaseConfig()
}
