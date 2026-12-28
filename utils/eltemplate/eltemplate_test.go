package eltemplate

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeMode(t *testing.T) {
	for _, in := range []string{"", "compat", "safe", " SAFE "} {
		m, err := NormalizeMode(in)
		require.NoError(t, err, in)
		if in == " SAFE " {
			require.Equal(t, ModeSafe, m)
		}
	}
	_, err := NormalizeMode("strict")
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid security.el_mode")
}

func TestCompatAllowsLegacyBehavior(t *testing.T) {
	SetCurrentPolicy(Policy{Mode: ModeCompat})
	defer SetCurrentPolicy(Policy{Mode: ModeCompat})

	tmpl, err := NewTemplate("${msg.amount}")
	require.NoError(t, err)
	require.True(t, tmpl.HasVar())

	// compat 下旧行为：include 等可编译（不因关键字被拒）
	_, err = NewExprTemplate(`include("/etc/hostname") == ""`)
	require.NoError(t, err)
	_, err = NewMixedTemplate(`prefix-${fileExists("/tmp")}`)
	require.NoError(t, err)
}

func TestSafeRejectsDangerousCapabilities(t *testing.T) {
	SetCurrentPolicy(Policy{Mode: ModeSafe})
	defer SetCurrentPolicy(Policy{Mode: ModeCompat})

	// 模板形态（${...}）与裸表达式形态都拒绝高危能力
	templateCases := []string{
		`${include("/etc/passwd")}`,
		`${fileExists("/etc/passwd")}`,
		`${env.SECRET}`,
		`${env["SECRET"]}`,
		`prefix ${ include( "/tmp/x") } suffix`,
	}
	for _, tmpl := range templateCases {
		_, err := NewTemplate(tmpl)
		require.Error(t, err, tmpl)
		require.Contains(t, err.Error(), "disabled in safe mode")
		_, err = NewExprTemplate(tmpl)
		require.Error(t, err, tmpl)
		_, err = NewMixedTemplate(tmpl)
		require.Error(t, err, tmpl)
	}
	rawCases := []string{
		`include("/tmp/x")`,
		`fileExists("/etc/passwd")`,
		`env.SECRET == "x"`,
	}
	for _, expr := range rawCases {
		_, err := NewExprTemplate(expr)
		require.Error(t, err, expr)
		require.Contains(t, err.Error(), "disabled in safe mode")
	}
	// 外层误包 ${} 只在片段外拼接表达式：rulego 编译 ExprTemplate 时会剥掉
	// ${} 标记整串编译，检查必须覆盖剥标记后的完整表达式，不能只看片段。
	bypassCases := []string{
		`${ "x" } == "x" && include("/etc/passwd") != ""`,
		`${ 1 } > 0 && env.SECRET == "x"`,
		`${ "a" } == "a" || fileExists("/etc/passwd")`,
	}
	for _, expr := range bypassCases {
		_, err := NewExprTemplate(expr)
		require.Error(t, err, expr)
		require.Contains(t, err.Error(), "disabled in safe mode")
	}

	// 普通表达式仍可编译并执行
	SetCurrentPolicy(Policy{Mode: ModeSafe})
	tmpl, err := NewExprTemplate(`msg.amount > 100`)
	require.NoError(t, err)
	require.True(t, tmpl.HasVar())
	out, err := tmpl.Execute(map[string]any{"msg": map[string]any{"amount": 200}})
	require.NoError(t, err)
	require.Equal(t, true, out)

	// 纯文本/字符串字面量里的同名文本不误拒（AST 级判定）
	nt, err := NewTemplate("plain text, visit https://api.example.com/env.status and include( text")
	require.NoError(t, err)
	require.Equal(t, "plain text, visit https://api.example.com/env.status and include( text", nt.ExecuteAsString(nil))
	lit, err := NewExprTemplate(`msg.host == "env.prod" && msg.path != "include(/tmp/x)"`)
	require.NoError(t, err)
	require.True(t, lit.HasVar())
	litTmpl, err := NewExprTemplate(`msg.text == "${env.X}"`)
	require.NoError(t, err, "字符串字面量中的 ${env.X} 不是模板插值，不得误拒")
	require.True(t, litTmpl.HasVar())
	mt, err := NewMixedTemplate("amount=${msg.amount}")
	require.NoError(t, err)
	require.Equal(t, "amount=7", mt.ExecuteAsString(map[string]any{"msg": map[string]any{"amount": 7}}))
}
