package service

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/sirupsen/logrus"
	"gorm.io/gorm"
)

// SchemaVerifier 只读校验当前库是否满足本引擎版本的 schema 要求（D6/D31）。
// 不建账本表、不执行 DDL；宿主可在启动前自行调用。
type SchemaVerifier interface {
	Verify(ctx context.Context) error
}

// SchemaMigrator 可选接口，由宿主注入自己的账本/执行器实现（D31：账本归宿主，
// 引擎不默认创建账本表、不自动执行 DDL）。
type SchemaMigrator interface {
	Pending(ctx context.Context) ([]string, error)
	Apply(ctx context.Context) error
}

// schemaRequiredColumns 引擎 7 张核心表的关键列清单（存在性探测用）。
// 与 model/*.gen.go 生成的规范 DDL 对应；只做只读探测，缺失按 advisory 告警不阻断
// （与 SchemaPrecisionGuard 口径一致：存量库先由宿主迁移，引擎不擅自改库）。
var schemaRequiredColumns = map[string][]string{
	"wf_process": {
		"id", "process_key", "name", "version", "definition_json", "status", "tenant_id", "process_type",
	},
	"wf_instance": {
		"id", "process_id", "business_key", "name", "start_user_id", "status", "variables",
		"current_activity", "parent_id", "tenant_id", "created_by", "created_at", "ended_at",
	},
	"wf_task": {
		"id", "process_instance_id", "process_id", "parent_id", "task_def_key", "name", "task_type",
		"status", "assignee", "owner", "form_key", "variables", "claimed_at", "sequence_order",
		"approval_type", "ended_at", "end_reason", "tenant_id", "created_by", "created_at",
	},
	"wf_task_assignee": {
		"id", "task_id", "entity_type", "entity_id", "tenant_id", "created_at",
	},
	"wf_task_comment": {
		"id", "task_id", "process_instance_id", "tenant_id", "user_id", "user_name", "content", "attachments", "created_at",
	},
	"wf_hi_instance": {
		"id", "process_id", "business_key", "name", "start_user_id", "status", "variables",
		"current_activity", "parent_id", "tenant_id", "created_by", "created_at", "ended_at",
	},
	"wf_hi_task": {
		"id", "process_instance_id", "process_id", "task_def_key", "task_type", "name", "parent_id",
		"status", "assignee", "owner", "form_key", "variables", "claimed_at", "sequence_order",
		"approval_type", "ended_at", "comment", "end_reason", "tenant_id", "created_by",
		"prev_assignee", "created_at",
	},
}

// schemaColumnProbe information_schema 列探针结果。
type schemaColumnProbe struct {
	Schema string `gorm:"column:table_schema"`
	Table  string `gorm:"column:table_name"`
	Column string `gorm:"column:column_name"`
}

// PreviewSchemaIssues 只读探测并返回 advisory 问题列表（表/列缺失，供宿主诊断/测试），
// 不修改数据库。sqlite 等无 information_schema 语义的方言返回空。
func PreviewSchemaIssues(ctx context.Context, db *gorm.DB) []string {
	if db == nil {
		return nil
	}
	switch db.Dialector.Name() {
	case "mysql", "postgres":
	default:
		// sqlite 及国产库专有方言：无 information_schema 语义，跳过
		return nil
	}
	probes, err := probeSchemaColumnsByDialect(ctx, db)
	if err != nil {
		logrus.WithError(err).Warn("schema column probe failed, skipping (advisory check)")
		return nil
	}
	missing := evaluateRequiredSchemaColumns(schemaRequiredColumns, probes)
	for _, m := range missing {
		logrus.WithField("column", m).Warn("SCHEMA_REQUIRED_COLUMN_MISSING: 引擎关键列缺失（库未 init 或 schema 漂移），SchemaVerifier 仅告警不阻断")
	}
	return missing
}

type schemaVerifierImpl struct {
	db *gorm.DB
}

// NewSchemaVerifier 创建只读 schema 校验器：包装 SchemaPrecisionGuard 精度检查 +
// 7 张核心表关键列存在性探测（缺失只告警）。不建账本、不执行 DDL。
func NewSchemaVerifier(db *gorm.DB) SchemaVerifier {
	return &schemaVerifierImpl{db: db}
}

// Verify 执行只读校验：时间列精度不足返回错误（与启动守卫一致），
// 表/列缺失与探测失败按 advisory 告警（不阻断）。
func (v *schemaVerifierImpl) Verify(ctx context.Context) error {
	if v == nil || v.db == nil {
		return nil
	}
	db := v.db
	if ctx != nil {
		db = db.WithContext(ctx)
	}
	// 1) 时间列毫秒精度守卫（与 Start 期守卫同一实现/错误口径）
	if err := NewSchemaPrecisionGuard(db).Validate(); err != nil {
		return err
	}
	// 2) 7 表关键列存在性探测（缺失仅告警）
	PreviewSchemaIssues(ctx, db)
	return nil
}

func probeSchemaColumnsByDialect(ctx context.Context, db *gorm.DB) ([]schemaColumnProbe, error) {
	tableList := "'wf_process','wf_instance','wf_task','wf_task_assignee','wf_task_comment','wf_hi_instance','wf_hi_task'"
	switch db.Dialector.Name() {
	case "mysql":
		var probes []schemaColumnProbe
		err := db.Raw(`
SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE()
  AND TABLE_NAME IN (` + tableList + `)`).Scan(&probes).Error
		if err != nil {
			return nil, fmt.Errorf("query information_schema columns: %w", err)
		}
		return probes, nil
	case "postgres":
		var probes []schemaColumnProbe
		err := db.Raw(`
SELECT table_schema, table_name, column_name
FROM information_schema.columns
WHERE table_name IN (` + tableList + `)`).Scan(&probes).Error
		if err != nil {
			return nil, fmt.Errorf("query information_schema columns: %w", err)
		}
		return filterProbesByCurrentSchema(db, probes), nil
	default:
		// sqlite 及国产库专有方言：无对应 information_schema 语义，跳过
		return nil, nil
	}
}

// filterProbesByCurrentSchema PostgreSQL 多 schema 场景只保留当前 search_path 可见
// 的 schema，避免别的 schema 同名表掩盖缺列或干扰精度探测；探测 current_schema()
// 失败（如测试替身/权限受限）时退回未过滤结果（与原有 advisory 语义一致）。
func filterProbesByCurrentSchema(db *gorm.DB, probes []schemaColumnProbe) []schemaColumnProbe {
	var current string
	if err := db.Raw("SELECT current_schema()").Scan(&current).Error; err != nil || current == "" {
		return probes
	}
	out := make([]schemaColumnProbe, 0, len(probes))
	for _, p := range probes {
		if strings.EqualFold(p.Schema, current) {
			out = append(out, p)
		}
	}
	return out
}

// evaluateRequiredSchemaColumns 纯逻辑归类：返回缺失的 table.column（排序稳定）。
func evaluateRequiredSchemaColumns(expected map[string][]string, probes []schemaColumnProbe) []string {
	seen := make(map[string]struct{}, len(probes))
	for _, p := range probes {
		seen[strings.ToLower(p.Table)+"."+strings.ToLower(p.Column)] = struct{}{}
	}
	var missing []string
	for table, cols := range expected {
		for _, col := range cols {
			key := strings.ToLower(table) + "." + strings.ToLower(col)
			if _, ok := seen[key]; !ok {
				missing = append(missing, table+"."+col)
			}
		}
	}
	sort.Strings(missing)
	return missing
}
