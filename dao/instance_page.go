package dao

import (
	"context"
	"sort"
	"time"

	"github.com/rulego/gflow-engine/model"
	"gorm.io/gorm"
)

// instancePageKey 分页窄列投影（id + 排序键）。
type instancePageKey struct {
	ID        string    `gorm:"column:id"`
	CreatedAt time.Time `gorm:"column:created_at"`
}

// mergeInstancePageKeys 归并各分支页，按 (created_at, id) 排序、按 id 去重并切页。
func mergeInstancePageKeys(branches [][]instancePageKey, desc bool, limit, offset int) []string {
	if limit <= 0 {
		return []string{}
	}
	total := 0
	for _, b := range branches {
		total += len(b)
	}
	all := make([]instancePageKey, 0, total)
	for _, b := range branches {
		all = append(all, b...)
	}
	sort.SliceStable(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			if desc {
				return all[i].CreatedAt.After(all[j].CreatedAt)
			}
			return all[i].CreatedAt.Before(all[j].CreatedAt)
		}
		if desc {
			return all[i].ID > all[j].ID
		}
		return all[i].ID < all[j].ID
	})
	seen := make(map[string]struct{}, len(all))
	uniq := make([]string, 0, len(all))
	for _, k := range all {
		if _, ok := seen[k.ID]; ok {
			continue
		}
		seen[k.ID] = struct{}{}
		uniq = append(uniq, k.ID)
	}
	if offset < 0 {
		offset = 0
	}
	if offset >= len(uniq) {
		return []string{}
	}
	end := offset + limit
	if end > len(uniq) {
		end = len(uniq)
	}
	return uniq[offset:end]
}

// fetchInstancesByIDs 按 ids 顺序回表取整行，运行表优先、历史表补缺。
func fetchInstancesByIDs(ctx context.Context, db *gorm.DB, ids []string) ([]*model.WfInstance, error) {
	if len(ids) == 0 {
		return []*model.WfInstance{}, nil
	}
	byID := make(map[string]*model.WfInstance, len(ids))
	missing := append([]string(nil), ids...)
	for _, table := range []string{"wf_instance", "wf_hi_instance"} {
		if len(missing) == 0 {
			break
		}
		var rows []*model.WfInstance
		if err := db.WithContext(ctx).Raw("SELECT * FROM "+table+" WHERE id IN (?)", missing).Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row != nil {
				byID[row.ID] = row
			}
		}
		still := make([]string, 0, len(missing))
		for _, id := range missing {
			if _, ok := byID[id]; !ok {
				still = append(still, id)
			}
		}
		missing = still
	}
	list := make([]*model.WfInstance, 0, len(ids))
	for _, id := range ids {
		if row, ok := byID[id]; ok {
			list = append(list, row)
		}
	}
	return list, nil
}

// flattenBranchArgs 按分支顺序拼接参数。
func flattenBranchArgs(branchArgs [][]interface{}) []interface{} {
	total := 0
	for _, a := range branchArgs {
		total += len(a)
	}
	out := make([]interface{}, 0, total)
	for _, a := range branchArgs {
		out = append(out, a...)
	}
	return out
}
