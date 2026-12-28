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

	cases := []string{
		`${include("/etc/passwd")}`,
		`include("/tmp/x")`,
		`${fileExists("/etc/passwd")}`,
		`${env.SECRET}`,
		`${env["SECRET"]}`,
		`prefix ${ include( "/tmp/x") } suffix`,
	}
	for _, tmpl := range cases {
		_, err := NewTemplate(tmpl)
		require.Error(t, err, tmpl)
		require.Contains(t, err.Error(), "disabled in safe mode")
		_, err = NewExprTemplate(tmpl)
		require.Error(t, err, tmpl)
		_, err = NewMixedTemplate(tmpl)
		require.Error(t, err, tmpl)
	}

	// 普通表达式仍可编译并执行
	SetCurrentPolicy(Policy{Mode: ModeSafe})
	tmpl, err := NewExprTemplate(`msg.amount > 100`)
	require.NoError(t, err)
	require.True(t, tmpl.HasVar())
	out, err := tmpl.Execute(map[string]any{"msg": map[string]any{"amount": 200}})
	require.NoError(t, err)
	require.Equal(t, true, out)

	// 字面量模板与多段混合模板
	nt, err := NewTemplate("plain text")
	require.NoError(t, err)
	require.Equal(t, "plain text", nt.ExecuteAsString(nil))
	mt, err := NewMixedTemplate("amount=${msg.amount}")
	require.NoError(t, err)
	require.Equal(t, "amount=7", mt.ExecuteAsString(map[string]any{"msg": map[string]any{"amount": 7}}))
}
