package dao

import (
	"strings"

	"gorm.io/gen/field"
)

// likeEscapeChar LIKE 转义符选 !：MySQL/PG/SQLite/达梦对字符串字面量里反斜杠的
// 解释不一（MySQL 要写成 '\\'，PG/SQLite 是 '\'），! 无歧义。达梦(Oracle 风格)
// 不把反斜杠当 LIKE 默认转义符，所有关键字 LIKE 必须显式带 ESCAPE 子句，
// 否则含 _ % \ 的关键字在达梦上全部失配。
const likeEscapeChar = "!"

// likeEscaper 转义 LIKE 模式串中的特殊字符。
var likeEscaper = strings.NewReplacer(`!`, `!!`, `%`, `!%`, `_`, `!_`)

// escapeLike 转义用户输入中的 LIKE 通配符（! % _），
// 防止关键字里的 % / _ 被当作通配符造成越界匹配。
func escapeLike(s string) string {
	return likeEscaper.Replace(s)
}

// likeContains 构造"包含关键字"的 LIKE 模式串（已转义通配符），
// 供 name/business_key 等字段的模糊匹配统一使用。
func likeContains(kw string) string {
	return "%" + escapeLike(kw) + "%"
}

// likeCondition 多列「包含关键字」OR 条件（显式 ESCAPE 子句）。
// columns 为代码内固定列名（可带表别名），不得来自用户输入。
func likeCondition(kw string, columns ...string) field.Expr {
	pattern := likeContains(kw)
	parts := make([]string, len(columns))
	vars := make([]interface{}, 0, len(columns))
	for i, c := range columns {
		parts[i] = c + " LIKE ? ESCAPE '" + likeEscapeChar + "'"
		vars = append(vars, pattern)
	}
	return field.NewUnsafeFieldRaw("("+strings.Join(parts, " OR ")+")", vars...)
}
