package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/query"
	"github.com/rulego/gflow-engine/types/enums"
)

// ProcessDraft 已发布流程的未发布修改，挂在 wf_process.ext 的 draft 键上。
//
// 生效中的定义不能原地改写：线上发起、在途实例、子流程寻址都按 definition_json
// 解析，改了就是偷换运行时拓扑；也不能把定义置为停用，那等于停止受理。所以已发布
// 流程的保存只记草稿，线上照常运行；设计器重新打开时接管草稿继续编辑，发布时以
// 草稿内容生成新版本。
type ProcessDraft struct {
	DefinitionJSON string    `json:"definitionJson"`
	Name           string    `json:"name"`
	Category       *string   `json:"category,omitempty"`
	Description    *string   `json:"description,omitempty"`
	Icon           string    `json:"icon,omitempty"`
	ProcessType    string    `json:"processType,omitempty"`
	UpdatedAt      time.Time `json:"updatedAt"`
	UpdatedBy      string    `json:"updatedBy,omitempty"`
}

// processDraftExtKey 草稿在流程 ext（结构化扩展字段）里的键；ext 的其余键不受影响
const processDraftExtKey = "draft"

// processDraftOf 取流程行上的待发布草稿，没有返回 nil
func processDraftOf(p *model.WfProcess) *ProcessDraft {
	if p == nil || p.Ext == nil || *p.Ext == "" {
		return nil
	}
	var ext map[string]json.RawMessage
	if err := json.Unmarshal([]byte(*p.Ext), &ext); err != nil {
		return nil
	}
	raw, ok := ext[processDraftExtKey]
	if !ok {
		return nil
	}
	var draft ProcessDraft
	if err := json.Unmarshal(raw, &draft); err != nil {
		return nil
	}
	return &draft
}

// setProcessDraftJSON 在 ext 上写入草稿键（draft 为 nil 时移除），其余键原样保留。
// ext 为空或不是合法 JSON 时按空对象处理。
func setProcessDraftJSON(raw *string, draft *ProcessDraft) (string, error) {
	ext := map[string]json.RawMessage{}
	if raw != nil && *raw != "" {
		_ = json.Unmarshal([]byte(*raw), &ext)
		if ext == nil {
			ext = map[string]json.RawMessage{}
		}
	}
	if draft == nil {
		delete(ext, processDraftExtKey)
	} else {
		b, err := json.Marshal(draft)
		if err != nil {
			return "", fmt.Errorf("marshal process draft: %w", err)
		}
		ext[processDraftExtKey] = b
	}
	out, err := json.Marshal(ext)
	if err != nil {
		return "", fmt.Errorf("marshal process ext: %w", err)
	}
	return string(out), nil
}

// stageProcessDraft 把草稿写到生效行上。只更新 ext 与更新人/时间，并带状态条件：
// 读取之后该行若已被发布或停用顶替，按冲突处理。不能整行写回——那会把并发变更后的
// 状态覆盖回旧值，出现同 key 两个生效版本。
func (s *ProcessServiceImpl) stageProcessDraft(ctx context.Context, existing *model.WfProcess, draft *ProcessDraft) error {
	ext, err := setProcessDraftJSON(existing.Ext, draft)
	if err != nil {
		return err
	}
	columns := map[string]interface{}{"ext": ext, "updated_at": draft.UpdatedAt}
	if draft.UpdatedBy != "" {
		columns["updated_by"] = draft.UpdatedBy
	}
	q := s.processDAO.Underlying().WfProcess
	result, err := q.WithContext(ctx).
		Where(q.ID.Eq(existing.ID), q.Status.Eq(string(enums.ProcessStatusActive))).
		Updates(columns)
	if err != nil {
		return fmt.Errorf("failed to save process draft: %w", err)
	}
	if result.RowsAffected == 0 {
		return fmt.Errorf("process definition is no longer active, refresh and retry: %w", ErrConflict)
	}
	return nil
}

// carryProcessDrafts 把同 key 其它版本行上的草稿挪到新版本行上。
// 草稿归属流程而非版本：启用、激活历史版本都会生成新的版本行，草稿留在旧行上，
// 列表和设计器就看不到。多行都有草稿时保留最近保存的一份。
func carryProcessDrafts(ctx context.Context, tx *query.Query, target *model.WfProcess) error {
	q := tx.WfProcess
	rows := make([]*model.WfProcess, 0)
	if err := q.WithContext(ctx).Select(q.ID, q.Ext).
		Where(q.TenantID.Eq(target.TenantID), q.ProcessKey.Eq(target.ProcessKey), q.ID.Neq(target.ID), q.Ext.IsNotNull()).
		Scan(&rows); err != nil {
		return fmt.Errorf("failed to load process drafts: %w", err)
	}
	var newest *ProcessDraft
	for _, row := range rows {
		draft := processDraftOf(row)
		if draft == nil {
			continue
		}
		if newest == nil || draft.UpdatedAt.After(newest.UpdatedAt) {
			newest = draft
		}
		ext, err := setProcessDraftJSON(row.Ext, nil)
		if err != nil {
			return err
		}
		if _, err := q.WithContext(ctx).Where(q.ID.Eq(row.ID)).UpdateColumn(q.Ext, ext); err != nil {
			return fmt.Errorf("failed to clear process draft: %w", err)
		}
	}
	if newest == nil {
		return nil
	}
	ext, err := setProcessDraftJSON(target.Ext, newest)
	if err != nil {
		return err
	}
	if _, err := q.WithContext(ctx).Where(q.ID.Eq(target.ID)).UpdateColumn(q.Ext, ext); err != nil {
		return fmt.Errorf("failed to move process draft: %w", err)
	}
	target.Ext = &ext
	return nil
}

// DiscardDraft 放弃已发布流程的未发布修改：清掉 ext.draft，线上定义与状态不变。
// 没有草稿时直接返回（幂等）。
func (s *ProcessServiceImpl) DiscardDraft(ctx context.Context, actor Actor, processID string) error {
	ctx = bindActor(ctx, actor)
	if processID == "" {
		return fmt.Errorf("process ID cannot be empty")
	}
	// 管理员门槛：与保存流程定义同口径
	if err := requireAdminIdentity(&actor); err != nil {
		return err
	}
	process, err := s.Get(ctx, processID)
	if err != nil {
		return err
	}
	if process == nil {
		return fmt.Errorf("process definition not found")
	}
	if err := ensureTenantAccess(ctx, "process definition", process.TenantID); err != nil {
		return err
	}
	if processDraftOf(process) == nil {
		return nil
	}
	ext, err := setProcessDraftJSON(process.Ext, nil)
	if err != nil {
		return err
	}
	columns := map[string]interface{}{"ext": ext}
	if u := GetUserFromCtx(ctx); u != nil {
		columns["updated_by"] = u.UserID
	}
	columns["updated_at"] = time.Now()
	q := s.processDAO.Underlying().WfProcess
	if _, err := q.WithContext(ctx).Where(q.ID.Eq(process.ID)).Updates(columns); err != nil {
		return fmt.Errorf("failed to discard process draft: %w", err)
	}
	return nil
}
