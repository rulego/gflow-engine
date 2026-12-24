package service

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/rulego/gflow-engine/types/constants"
)

// TestSuspendRegistry_BuiltinTypes 内置四类挂起节点：delay 不可重入，
// 重入会重新计时；其余三类可重入。
func TestSuspendRegistry_BuiltinTypes(t *testing.T) {
	assert.True(t, isSuspendNodeType(constants.NodeTypeUserTask))
	assert.True(t, isSuspendNodeType(constants.NodeTypeAIAgent))
	assert.True(t, isSuspendNodeType(constants.NodeTypeDelay))
	assert.True(t, isSuspendNodeType(constants.NodeTypeSubProcess))

	assert.True(t, isRedrivableSuspendType(constants.NodeTypeUserTask))
	assert.True(t, isRedrivableSuspendType(constants.NodeTypeAIAgent))
	assert.True(t, isRedrivableSuspendType(constants.NodeTypeSubProcess))
	assert.False(t, isRedrivableSuspendType(constants.NodeTypeDelay))
}

// TestSuspendRegistry_UnknownType 未登记的类型不是挂起节点，也不可重入。
func TestSuspendRegistry_UnknownType(t *testing.T) {
	assert.False(t, isSuspendNodeType("noSuchNodeType"))
	assert.False(t, isRedrivableSuspendType("noSuchNodeType"))
}

// TestSuspendRegistry_RegisterCustom 自定义类型登记后按挂起节点参与恢复判定；
// 缺省不可重入，重复登记按新选项覆盖。
func TestSuspendRegistry_RegisterCustom(t *testing.T) {
	const custom = "testSuspendNode"

	RegisterSuspendNodeType(custom, SuspendNodeOptions{})
	assert.True(t, isSuspendNodeType(custom))
	assert.False(t, isRedrivableSuspendType(custom), "缺省登记不可重入")

	RegisterSuspendNodeType(custom, SuspendNodeOptions{Redrivable: true})
	assert.True(t, isSuspendNodeType(custom))
	assert.True(t, isRedrivableSuspendType(custom), "重复登记按新选项覆盖")
}

// TestSuspendRegistry_RegisterEmpty 空类型名登记不生效，不产生 "":true 的脏条目。
func TestSuspendRegistry_RegisterEmpty(t *testing.T) {
	RegisterSuspendNodeType("", SuspendNodeOptions{Redrivable: true})
	assert.False(t, isSuspendNodeType(""))
}
