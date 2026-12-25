package service

import (
	"context"

	"github.com/rulego/rulego/api/types"
)

// RuntimeServiceInternal 引擎内部机制使用的运行时服务接口，宿主不应调用。
// 在 RuntimeService 的基础上暴露规则链池（enginePool）与流程续跑（ExecuteNext）等
// 引擎内部机制——它们由 subProcess/userTask 等工作流组件与引擎自身在推进过程中回调，
// 调用时机强绑定内部状态机（行锁事务、AfterCommit 顺序等），宿主直接调用会导致
// 实例状态错乱或并发推进。公共 RuntimeService 不 import rulego；rulego 类型只经
// 本接口与 impl 暴露。RuntimeServiceImpl 同时满足 RuntimeService 与本接口。
type RuntimeServiceInternal interface {
	RuntimeService

	// GetExecution 根据ID获取执行实例
	GetExecution(ctx context.Context, processID string) (types.RuleEngine, error)

	// PreloadChain 预加载流程定义对应的规则链到【租户专属】enginePool（不启动实例）。
	// 用途：subProcess 节点通过 targetId（ruleChain.id 别名）TellFlow 调用子链时，
	// 子链必须已注册进池。Deploy 时预加载子流程链，使其对父流程的 subProcess 可见。
	// 幂等：与 initExecution/start 时的注册一致，重复预加载返回已存在的引擎。
	PreloadChain(tenantID, processID, processDef string) error

	// EvictStaleChain 驱逐过期版本链（best-effort，无返回）：若 processID 对应版本
	// 【非最新版】且【无 active 实例】，从租户池移除其链+别名。
	// 维持「同 ProcessKey 一版本 active」不变量。
	// 触发时机：Deploy 新版后（驱逐上一版）；实例完成/终止后（驱逐该版本若无其它活实例）。
	// 安全：GetExecution 自愈会按需重注册，故驱逐即使时序竞争也不影响正确性。
	EvictStaleChain(ctx context.Context, tenantID, processID string)

	// ResolveSubProcessTarget 把 subProcess 的 targetId（子链 ruleChain.id）解析为子流程定义ID。
	// 内存映射在 PreloadChain 时按 (tenant, ruleChain.id) 建立；多实例部署下发起
	// 副本可能没有该映射，未命中回落 DB 按 processKey 查 active 定义并回填自愈，
	// 仍解析不到返回 ok=false。
	ResolveSubProcessTarget(ctx context.Context, tenantID, ruleChainID string) (processDefID string, ok bool)

	// StartSubProcessInstance 启动一个子流程实例（call activity 语义）：
	// child.ParentID=parentInstanceID；记 parentNodeID 用于完成回调恢复父流程。
	// 返回子实例ID。父流程在 subProcess 节点挂起，等子完成后续跑。
	StartSubProcessInstance(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string, variables map[string]interface{}) (string, error)

	// SubProcessChildState 查询父实例下、归属指定 subProcess 节点的子流程状态：是否有
	// active 子实例、是否有已归档子实例。归属按子实例变量 _subProcessParentNode 判定，
	// 没有该键的存量子实例回退按子流程定义 childProcessDefID 匹配。
	// 已随父流程重走作废的子实例不计入。
	// subProcess 节点 OnMsg 状态机据此决定 续跑/挂起/启动；查询失败返回 err（节点走 Failure 边）。
	SubProcessChildState(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string) (active, completed bool, err error)

	// SubProcessChildTerminated 指定 subProcess 节点名下是否有被终止(reject terminate)的归档子实例,
	// 供父 subProcess 节点区分"子正常完成走 Success" vs "子被终止走 Failure"。
	// 已随父流程重走作废的子实例不计入。
	SubProcessChildTerminated(ctx context.Context, parentInstanceID, parentNodeID, childProcessDefID string) (bool, error)

	// VoidSubProcessChildren 作废 subProcess 节点名下的子实例，父流程退回/驳回后重走前调用：
	// 运行中的子实例终止并归档，已归档的加作废标记。此后父流程重入该节点时重新启动
	// 子流程，不把旧子实例当作已完成而跳过，也不当作被终止而走失败边。
	// 内部另开实例事务，已持有实例行锁的调用方不得调用。
	VoidSubProcessChildren(ctx context.Context, parentInstanceID, parentNodeID, reason string) error

	// ExecuteNext 从 startNodeId 继续推进流程实例（任务完成/跳转/恢复的统一续跑入口）。
	//       processInstanceID - 流程实例ID, startNodeId - 续跑起点节点ID,
	//       variables - 本次下传变量（空时回退到实例存储的启动变量）
	ExecuteNext(ctx context.Context, processInstanceID, startNodeId string, variables map[string]interface{}) error

	// IsInstanceExecutable 判断实例是否处于可执行状态：运行表在且状态为
	// active/suspended/draft。挂起可恢复仍算可执行（节点重试哨兵据此区分「已终态
	// 不必再重试」与「挂起等恢复」）；查无运行行=已终态归档，返回 false,nil。
	IsInstanceExecutable(ctx context.Context, instanceID string) (bool, error)

	// SignalWaitTaskTimeout 等待节点超时放行：行锁事务内把 nodeID 名下 signal 匹配的
	// 等待行收尾为完成（end_reason=timeout_auto_approved），提交后从该节点续跑。
	// 只动 nodeID 自己的行，别的节点上同名信号的等待行不受影响。仅 RunOverdueActions
	// 的 autoApprove 路径调用。
	SignalWaitTaskTimeout(ctx context.Context, instanceID, nodeID, signal string) error
}
