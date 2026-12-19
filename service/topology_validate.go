package service

import (
	"fmt"
	"sort"

	"github.com/rulego/rulego/api/types"
)

// ValidateNestedGateways 嵌套分支网关拦截：fork/inclusive 的分支体内（join 之前）
// 再出现 fork/inclusive 时，分支恢复算法不支持，实例会卡死在审批之后（审批接口
// 成功、驱动报错、任务全部作废前无人推进）。设计器已禁止创建，外部导入/手写的
// DSL 在部署期拦下并定位到具体节点。
//
// 返回问题列表，没有问题返回 nil。
func ValidateNestedGateways(chain *types.RuleChain) []string {
	g := newForkGraph(chain)
	gatewayIDs := make([]string, 0, len(g.nodeType))
	for id := range g.nodeType {
		gatewayIDs = append(gatewayIDs, id)
	}
	sort.Strings(gatewayIDs)

	var issues []string
	for _, id := range gatewayIDs {
		if !isBranchingNode(g.nodeType[id]) {
			continue
		}
		if inner := g.nestedBranchingNode(id); inner != "" {
			issues = append(issues, fmt.Sprintf(
				"node %s(%s, type=%s): parallel/inclusive branches cannot contain another parallel/inclusive gateway (node %s); use a subProcess instead",
				id, g.nodeName(chain, id), g.nodeType[id], inner))
		}
	}
	return issues
}

// nodeName 节点的显示名，取不到时回落为节点 ID
func (g *forkGraph) nodeName(chain *types.RuleChain, nodeID string) string {
	for _, n := range chain.Metadata.Nodes {
		if n.Id == nodeID && n.Name != "" {
			return n.Name
		}
	}
	return nodeID
}
