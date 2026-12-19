package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/rulego/gflow-engine/dao"
	"github.com/rulego/gflow-engine/internal/testdb"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 已发布流程的保存语义：线上定义（definition_json）与状态不动，改动存为草稿挂在
// ext.draft，草稿跟着流程挪到新版本行上，只有显式放弃才作废。

var draftAdmin = Actor{UserID: "admin", TenantID: "t1", WorkflowAdmin: true}

func draftDSL(name string) string {
	b, _ := json.Marshal(map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": "draft_test_chain", "name": name, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes":          []map[string]interface{}{{"id": "end", "type": "end", "name": "End"}},
			"connections":    []map[string]interface{}{},
		},
	})
	return string(b)
}

func newDraftTestService(t *testing.T) (*ProcessServiceImpl, *gorm.DB) {
	t.Helper()
	db := testdb.Open(t, "file:process_draft_test?mode=memory&cache=shared&_busy_timeout=30000",
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	t.Cleanup(func() {
		if c, e := db.DB(); e == nil {
			_ = c.Close()
		}
	})
	testdb.CreateTables(t, db,
		`CREATE TABLE IF NOT EXISTS wf_process (
			id TEXT PRIMARY KEY, process_key TEXT NOT NULL, name TEXT NOT NULL,
			version INTEGER NOT NULL DEFAULT 1, category TEXT, description TEXT,
			definition_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
			publish_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, tenant_id TEXT NOT NULL,
			created_by TEXT NOT NULL, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_by TEXT, updated_at DATETIME, ext TEXT, process_type TEXT NOT NULL DEFAULT 'main', icon TEXT NOT NULL DEFAULT '')`,
		`CREATE TABLE IF NOT EXISTS wf_instance (
			id TEXT PRIMARY KEY, process_id TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL, tenant_id TEXT NOT NULL DEFAULT '', variables TEXT)`)
	q := query.Use(db)
	return &ProcessServiceImpl{
		processDAO:  dao.NewProcessDAOWithQuery(q),
		instanceDAO: dao.NewInstanceDAOWithQuery(q),
		idGenerator: NewIDGenerator(),
	}, db
}

func deployForDraft(t *testing.T, s *ProcessServiceImpl, key, name, dsl string) *model.WfProcess {
	t.Helper()
	p, err := s.Deploy(context.Background(), draftAdmin, &model.WfProcess{
		ProcessKey: key, Name: name, DefinitionJSON: dsl, TenantID: "t1", CreatedBy: "admin",
	}, true)
	require.NoError(t, err, "deploy")
	return p
}

func loadProcess(t *testing.T, s *ProcessServiceImpl, id string) *model.WfProcess {
	t.Helper()
	row, err := s.processDAO.Get(context.Background(), id)
	require.NoError(t, err)
	require.NotNil(t, row)
	return row
}

func TestProcessUpdate_Active_StagesDraft_KeepsLiveDefinition(t *testing.T) {
	s, db := newDraftTestService(t)
	live := draftDSL("线上名")
	liveRow := deployForDraft(t, s, "draft_keep", "线上名", live)
	// 已有扩展键不得被草稿覆盖
	require.NoError(t, db.Exec(`UPDATE wf_process SET ext = ? WHERE id = ?`,
		`{"onCompleted":{"chainId":"c1"}}`, liveRow.ID).Error)
	// 带在途实例：存草稿不受在途实例影响
	require.NoError(t, db.Exec(`INSERT INTO wf_instance (id, process_id, name, status, tenant_id)
		VALUES ('inst-1', ?, 'n', ?, 't1')`, liveRow.ID, string(enums.InstanceStatusActive)).Error)

	staged := draftDSL("草稿名")
	err := s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: liveRow.ID, ProcessKey: "draft_keep", Name: "草稿名", DefinitionJSON: staged,
	})
	require.NoError(t, err, "已发布流程的保存只存草稿，不受在途实例影响")

	row := loadProcess(t, s, liveRow.ID)
	require.Equal(t, string(enums.ProcessStatusActive), row.Status, "线上状态不变，流程仍可发起")
	require.Equal(t, live, row.DefinitionJSON, "线上定义不被草稿覆盖")
	require.Equal(t, liveRow.Version, row.Version, "存草稿不升版本")
	require.Equal(t, "线上名", row.Name, "线上名称不被草稿覆盖")

	draft := processDraftOf(row)
	require.NotNil(t, draft, "草稿应挂在 ext.draft")
	require.Equal(t, staged, draft.DefinitionJSON)
	require.Equal(t, "草稿名", draft.Name)

	var ext map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(*row.Ext), &ext))
	require.JSONEq(t, `{"chainId":"c1"}`, string(ext["onCompleted"]), "草稿写入保留既有扩展键")
}

func TestProcessUpdate_Active_MetadataOnly_StagesLiveDefinition(t *testing.T) {
	s, _ := newDraftTestService(t)
	live := draftDSL("线上名")
	row := deployForDraft(t, s, "draft_meta", "线上名", live)

	// 只改名不带 DSL（部分更新）：草稿沿用线上定义，发布时仍是完整定义
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: row.ID, Name: "改个名字",
	}))
	draft := processDraftOf(loadProcess(t, s, row.ID))
	require.NotNil(t, draft)
	require.Equal(t, live, draft.DefinitionJSON)
	require.Equal(t, "改个名字", draft.Name)
	require.Equal(t, string(enums.ProcessStatusActive), loadProcess(t, s, row.ID).Status)
}

func TestProcessUpdate_Active_KeepsValidationAndAdminGate(t *testing.T) {
	s, _ := newDraftTestService(t)
	row := deployForDraft(t, s, "draft_gate", "线上名", draftDSL("线上名"))

	err := s.Update(context.Background(), draftAdmin, &model.WfProcess{ID: row.ID, ProcessKey: "other"})
	require.Error(t, err, "禁止改 processKey")

	err = s.Update(context.Background(), draftAdmin, &model.WfProcess{ID: row.ID, DefinitionJSON: "not json"})
	require.Error(t, err, "草稿 DSL 同样要过解析校验")

	err = s.Update(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, &model.WfProcess{
		ID: row.ID, Name: "非管理员", DefinitionJSON: draftDSL("x"),
	})
	require.Error(t, err, "非管理员不得保存")

	after := loadProcess(t, s, row.ID)
	require.Nil(t, processDraftOf(after), "被拒的保存不得留下草稿")
	require.Equal(t, string(enums.ProcessStatusActive), after.Status)
}

func TestProcessUpdate_Draft_UpdatesInPlace_NoDraftStaged(t *testing.T) {
	s, _ := newDraftTestService(t)
	created, err := s.Create(context.Background(), draftAdmin, &model.WfProcess{
		ProcessKey: "draft_inplace", Name: "草稿", DefinitionJSON: draftDSL("草稿"), TenantID: "t1", CreatedBy: "admin",
	}, true)
	require.NoError(t, err)

	next := draftDSL("草稿二")
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: created.ID, Name: "草稿二", DefinitionJSON: next,
	}))
	row := loadProcess(t, s, created.ID)
	require.Equal(t, string(enums.ProcessStatusDraft), row.Status, "未发布流程保持草稿")
	require.Equal(t, next, row.DefinitionJSON, "未发布流程原地保存")
	require.Nil(t, processDraftOf(row), "未发布流程不产生待发布草稿")
}

func TestProcessUpdate_InPlace_ClearsStaleDraft(t *testing.T) {
	s, _ := newDraftTestService(t)
	row := deployForDraft(t, s, "draft_stale", "线上名", draftDSL("线上名"))
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: row.ID, Name: "草稿名", DefinitionJSON: draftDSL("草稿名"),
	}))
	require.NotNil(t, processDraftOf(loadProcess(t, s, row.ID)))
	require.NoError(t, s.Retire(context.Background(), draftAdmin, row.ID))

	// 停用后原地保存：写入的即最新稿，行上残留的草稿一并清掉，否则设计器会把旧草稿
	// 盖在最新内容上
	next := draftDSL("停用后继续改")
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: row.ID, Name: "停用后继续改", DefinitionJSON: next,
	}))
	after := loadProcess(t, s, row.ID)
	require.Equal(t, string(enums.ProcessStatusRetired), after.Status)
	require.Equal(t, next, after.DefinitionJSON)
	require.Nil(t, processDraftOf(after))
}

func TestProcessDeploy_CarriesDraftToNewVersion(t *testing.T) {
	s, _ := newDraftTestService(t)
	v1 := deployForDraft(t, s, "draft_publish", "线上名", draftDSL("线上名"))
	staged := draftDSL("草稿名")
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: v1.ID, Name: "草稿名", DefinitionJSON: staged,
	}))

	v2 := deployForDraft(t, s, "draft_publish", "草稿名", staged)
	require.Equal(t, v1.Version+1, v2.Version)
	require.Equal(t, string(enums.ProcessStatusActive), v2.Status)

	old := loadProcess(t, s, v1.ID)
	require.Equal(t, string(enums.ProcessStatusRetired), old.Status, "旧版本进历史")
	require.Equal(t, draftDSL("线上名"), old.DefinitionJSON, "旧版本线上定义原样保留")
	require.Nil(t, processDraftOf(old), "草稿不留在被替代的行上")

	moved := processDraftOf(loadProcess(t, s, v2.ID))
	require.NotNil(t, moved, "草稿跟着流程挪到新版本行")
	require.Equal(t, staged, moved.DefinitionJSON)

	// 草稿只在这里显式作废
	require.NoError(t, s.DiscardDraft(context.Background(), draftAdmin, v2.ID))
	require.Nil(t, processDraftOf(loadProcess(t, s, v2.ID)))
}

func TestProcessActivate_KeepsDraft(t *testing.T) {
	s, _ := newDraftTestService(t)
	v1 := deployForDraft(t, s, "draft_activate", "线上名", draftDSL("线上名"))
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: v1.ID, Name: "草稿名", DefinitionJSON: draftDSL("草稿名"),
	}))

	// 停用再启用：没发布的修改不能跟着丢
	require.NoError(t, s.Retire(context.Background(), draftAdmin, v1.ID))
	_, err := s.Activate(context.Background(), draftAdmin, v1.ID)
	require.NoError(t, err)

	latest, err := s.processDAO.GetLatestByKey(context.Background(), "t1", "draft_activate")
	require.NoError(t, err)
	require.NotNil(t, latest)
	require.NotEqual(t, v1.ID, latest.ID, "启用会生成新版本行")
	require.Equal(t, string(enums.ProcessStatusActive), latest.Status)
	require.NotNil(t, processDraftOf(latest), "启用后草稿仍在")
	require.Nil(t, processDraftOf(loadProcess(t, s, v1.ID)))
}

func TestProcessDeploy_MultipleDrafts_KeepsNewest(t *testing.T) {
	s, db := newDraftTestService(t)
	v1 := deployForDraft(t, s, "draft_multi", "第一版", draftDSL("第一版"))
	v2 := deployForDraft(t, s, "draft_multi", "第二版", draftDSL("第二版"))
	// 两行各挂一份草稿时，新版本只带最近保存的那份
	require.NoError(t, db.Exec(`UPDATE wf_process SET ext = ? WHERE id = ?`,
		`{"draft":{"definitionJson":"old","name":"旧草稿","updatedAt":"2026-01-01T00:00:00Z"}}`, v1.ID).Error)
	require.NoError(t, db.Exec(`UPDATE wf_process SET ext = ? WHERE id = ?`,
		`{"draft":{"definitionJson":"new","name":"新草稿","updatedAt":"2026-06-01T00:00:00Z"}}`, v2.ID).Error)

	v3 := deployForDraft(t, s, "draft_multi", "第三版", draftDSL("第三版"))
	moved := processDraftOf(loadProcess(t, s, v3.ID))
	require.NotNil(t, moved)
	require.Equal(t, "新草稿", moved.Name)
	require.Nil(t, processDraftOf(loadProcess(t, s, v1.ID)))
	require.Nil(t, processDraftOf(loadProcess(t, s, v2.ID)))
}

func TestProcessService_DiscardDraft(t *testing.T) {
	s, db := newDraftTestService(t)
	row := deployForDraft(t, s, "draft_discard", "线上名", draftDSL("线上名"))
	require.NoError(t, db.Exec(`UPDATE wf_process SET ext = ? WHERE id = ?`,
		`{"onCompleted":{"chainId":"c1"}}`, row.ID).Error)
	require.NoError(t, s.Update(context.Background(), draftAdmin, &model.WfProcess{
		ID: row.ID, Name: "草稿名", DefinitionJSON: draftDSL("草稿名"),
	}))

	err := s.DiscardDraft(context.Background(), Actor{UserID: "u1", TenantID: "t1"}, row.ID)
	require.Error(t, err, "非管理员不得放弃草稿")
	require.NotNil(t, processDraftOf(loadProcess(t, s, row.ID)))

	require.NoError(t, s.DiscardDraft(context.Background(), draftAdmin, row.ID))
	after := loadProcess(t, s, row.ID)
	require.Nil(t, processDraftOf(after), "草稿已放弃")
	require.Equal(t, string(enums.ProcessStatusActive), after.Status)
	require.Equal(t, draftDSL("线上名"), after.DefinitionJSON, "线上定义不受影响")
	require.Equal(t, "线上名", after.Name)
	var ext map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(*after.Ext), &ext))
	require.JSONEq(t, `{"chainId":"c1"}`, string(ext["onCompleted"]), "放弃草稿保留既有扩展键")

	// 重复放弃幂等
	require.NoError(t, s.DiscardDraft(context.Background(), draftAdmin, row.ID))
	require.Error(t, s.DiscardDraft(context.Background(), draftAdmin, "no-such-process"))
}

func TestProcessExtDraft_RoundTrip(t *testing.T) {
	var nilExt *string
	empty := ""
	blank := "{}"
	broken := "not json"
	cases := map[string]*string{"nil": nilExt, "empty": &empty, "blank": &blank, "broken": &broken}
	for name, raw := range cases {
		out, err := setProcessDraftJSON(raw, &ProcessDraft{DefinitionJSON: "{}", Name: "n"})
		require.NoError(t, err, name)
		back := processDraftOf(&model.WfProcess{Ext: &out})
		require.NotNil(t, back, name)
		require.Equal(t, "n", back.Name, name)

		cleared, err := setProcessDraftJSON(&out, nil)
		require.NoError(t, err, name)
		require.Nil(t, processDraftOf(&model.WfProcess{Ext: &cleared}), name)
	}
	require.Nil(t, processDraftOf(&model.WfProcess{Ext: nil}))
}

// 复制副本/新建行不得继承 ext.draft：副本立刻带假「未发布修改」标记，发布时
// 陈旧草稿还会被 carry 当真草稿挪进新 active 行。payload 的 draft 剥除，其余
// 扩展键保留。
func TestProcessCreate_StripsStagedDraftFromPayload(t *testing.T) {
	s, db := newDraftTestService(t)
	src := deployForDraft(t, s, "draft_copy_src", "源流程", draftDSL("源流程"))
	// 源行带草稿 + 既有扩展键（DB 改后回读，模拟列表页拿到的带草稿行）
	require.NoError(t, db.Exec(`UPDATE wf_process SET ext = ? WHERE id = ?`,
		`{"onCompleted":{"chainId":"c1"},"draft":{"definitionJson":"{}","name":"草稿名","updatedAt":"2026-12-17T00:00:00Z"}}`, src.ID).Error)
	src = loadProcess(t, s, src.ID)
	require.NotNil(t, processDraftOf(src), "前置：源行确有草稿")

	copied, err := s.Create(context.Background(), draftAdmin, &model.WfProcess{
		ProcessKey: "draft_copy_src", Name: "源流程", DefinitionJSON: draftDSL("源流程"),
		TenantID: "t1", CreatedBy: "admin",
		Ext: src.Ext,
	}, true)
	require.NoError(t, err, "复制副本")
	require.NotNil(t, copied.Ext, "其余扩展键保留")
	var ext map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(*copied.Ext), &ext))
	require.Nil(t, ext["draft"], "副本行不得继承源行草稿")
	require.JSONEq(t, `{"chainId":"c1"}`, string(ext["onCompleted"]), "既有扩展键不受剥除影响")
	require.Nil(t, processDraftOf(copied), "副本无待发布草稿")
}
