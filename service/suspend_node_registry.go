// 挂起节点类型的进程级注册表：哪些节点类型会让流程暂停、等待外部触发，引擎各处
// （分支恢复、重启恢复、卡死巡检等）以它为准。内置四类在包初始化时注册，宿主的
// 自定义暂停型节点经 RegisterSuspendNodeType 登记。

package service

import (
	"sync"

	"github.com/rulego/gflow-engine/types/constants"
)

// SuspendNodeOptions 挂起节点类型的登记选项。
type SuspendNodeOptions struct {
	// Redrivable 表示节点重入不产生副作用：节点名下的任务已全部完成时，重入只做
	// TellSuccess 续流。分支合流恢复据此选择重入节点本体还是越过节点续流；
	// 不可重入的节点（如 delay，重入会重新计时）只能越过。
	Redrivable bool
}

// suspendRegistry 保存挂起节点类型到登记选项的映射。写入集中在包初始化与宿主
// 装配期；读写加锁，运行期登记也不会产生数据竞争。
var (
	suspendRegistryMu sync.RWMutex
	suspendRegistry   = make(map[string]SuspendNodeOptions)
)

// RegisterSuspendNodeType 登记一个挂起节点类型。重复登记按新选项覆盖（幂等），
// 宿主可在装配期修正选项。登记后该类型的节点参与 multi-node 恢复与重启恢复：
// 流程停在节点上时按挂起语义等待外部触发，不视为卡死。
//
// Deprecated: 进程级注册表，仅在「一进程一引擎」约束（D26 A）下可用；
// 同进程多引擎不隔离，后续版本计划迁移为 Builder 实例级注册。
func RegisterSuspendNodeType(nodeType string, opts SuspendNodeOptions) {
	if nodeType == "" {
		return
	}
	suspendRegistryMu.Lock()
	defer suspendRegistryMu.Unlock()
	suspendRegistry[nodeType] = opts
}

// isSuspendNodeType 判断节点类型是否登记为挂起型。
func isSuspendNodeType(nodeType string) bool {
	suspendRegistryMu.RLock()
	defer suspendRegistryMu.RUnlock()
	_, ok := suspendRegistry[nodeType]
	return ok
}

// isRedrivableSuspendType 判断节点类型是否为可重入的挂起型：重入不产生副作用，
// 任务已全部完成时只 TellSuccess。未登记的类型返回 false。
func isRedrivableSuspendType(nodeType string) bool {
	suspendRegistryMu.RLock()
	defer suspendRegistryMu.RUnlock()
	return suspendRegistry[nodeType].Redrivable
}

// 内置四类挂起节点在包初始化时登记：userTask 重入见任务已完成只续流；aiAgent
// 同步模式重入命中输出缓存；subProcess 重入见到子实例已结束续流；delay 重入
// 会重新计时，只能越过。
func init() {
	RegisterSuspendNodeType(constants.NodeTypeUserTask, SuspendNodeOptions{Redrivable: true})
	RegisterSuspendNodeType(constants.NodeTypeAIAgent, SuspendNodeOptions{Redrivable: true})
	RegisterSuspendNodeType(constants.NodeTypeDelay, SuspendNodeOptions{Redrivable: false})
	RegisterSuspendNodeType(constants.NodeTypeSubProcess, SuspendNodeOptions{Redrivable: true})
}
