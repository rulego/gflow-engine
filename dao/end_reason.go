package dao

import (
	"strings"

	"github.com/rulego/gflow-engine/types/constants"
)

// endReasonCodeCondition 生成目标列匹配机器码的 SQL 条件（OR 组，统一 OR 括号）。
// 规则：col = code OR col LIKE 'code:%' OR col LIKE 'code：%' OR 旧中文前缀 LIKE 'prefix%'。
// LIKE 值统一 escapeLike 并带 ESCAPE '!'：returned_void 这类含 _ 的码不得被当通配符。
func endReasonCodeCondition(col, code string) (string, []interface{}) {
	code = strings.TrimSpace(code)
	if code == "" {
		return "1=0", nil
	}
	parts := []string{
		col + " = ?",
		col + " LIKE ? ESCAPE '" + likeEscapeChar + "'",
		col + " LIKE ? ESCAPE '" + likeEscapeChar + "'",
	}
	escaped := escapeLike(code)
	args := []interface{}{code, escaped + ":%", escaped + "：%"}
	for _, prefix := range constants.EndReasonLegacyPrefixes(code) {
		if prefix == "" {
			continue
		}
		parts = append(parts, col+" LIKE ? ESCAPE '"+likeEscapeChar+"'")
		args = append(args, escapeLike(prefix)+"%")
	}
	return "(" + strings.Join(parts, " OR ") + ")", args
}

// endReasonCodeAndClause 把包含码与排除码拼成 AND 片段：
// 包含码之间 OR 成一组；排除码逐个 NULL 安全 NOT（NULL 行保留，与旧 NOT LIKE 口径一致）。
func endReasonCodeAndClause(col string, codes, excludeCodes []string) (string, []interface{}) {
	var cond strings.Builder
	var args []interface{}

	matched := make([]string, 0, len(codes))
	for _, c := range codes {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		part, partArgs := endReasonCodeCondition(col, c)
		matched = append(matched, part)
		args = append(args, partArgs...)
	}
	if len(matched) > 0 {
		cond.WriteString(" AND (" + strings.Join(matched, " OR ") + ")")
	}
	for _, c := range excludeCodes {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		part, partArgs := endReasonCodeCondition(col, c)
		cond.WriteString(" AND (" + col + " IS NULL OR NOT " + part + ")")
		args = append(args, partArgs...)
	}
	return cond.String(), args
}
