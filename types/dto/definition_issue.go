package dto

// DefinitionIssue 流程定义归一化产生的结构化问题（D23）。
// Code 为稳定英文机器码，Params 为结构化参数；Message 为中性英文描述，
// 供宿主/日志消费（现有中文 WARN 日志在部署路径保留兼容）。
type DefinitionIssue struct {
	Code    string         `json:"code"`
	Params  map[string]any `json:"params,omitempty"`
	Message string         `json:"message,omitempty"`
}

// 定义归一化 issue code 常量（英文机器码，冻结为对外契约）。
const (
	// DefinitionIssueAutoAddedEndNode 自动补 end 节点并连接悬垂尾节点
	// params: nodeId(string), nodes([]string), count(int)
	DefinitionIssueAutoAddedEndNode = "definition.auto_added_end_node"
	// DefinitionIssueAutoAddedSwitchDefault 为条件分支节点自动补 Default 兜底边
	// params: nodeId, nodeName, nodeType
	DefinitionIssueAutoAddedSwitchDefault = "definition.auto_added_switch_default"
)
