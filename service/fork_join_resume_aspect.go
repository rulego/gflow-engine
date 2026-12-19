package service

import (
	"github.com/rulego/rulego/api/types"
	"github.com/sirupsen/logrus"

	"github.com/rulego/gflow-engine/types/constants"
)

var (
	// Compile-time check ForkJoinResume implements types.AfterAspect.
	_ types.AfterAspect = (*ForkJoinResume)(nil)
)

// ForkJoinResume 分支合流恢复切面：分支体内的节点执行完成后补一次合流判定。
//
// 审批完成自有 ExecuteNext 触发恢复；延时到点、同步 AI 返回、抄送/服务节点跑完这类
// 事件没有审批动作来触发，而它们所在的驱动到 join 为止就结束了——单节点驱动的 join
// 没有分支父上下文放不了行，"审批 + 延时"的并行实例会卡在 active。
//
// 独立于 TaskCreator：抄送等自建任务的节点不走 TaskCreator 的 After，但它们跑完
// 同样可能是分支的最后一个事件。
type ForkJoinResume struct {
	workflowEngine WorkflowEngine
}

// Order 排在 TaskCreator（900）之后：它的 After 先把任务行置为完成，这里才看得到
// 节点已了结。
func (aspect *ForkJoinResume) Order() int {
	return 910
}

// New 每条规则链使用独立的切面实例。
func (aspect *ForkJoinResume) New() types.Aspect {
	return &ForkJoinResume{workflowEngine: aspect.workflowEngine}
}

// Type 切面类型标识。
func (aspect *ForkJoinResume) Type() string {
	return "fork_join_resume"
}

// PointCut 只在 BPM 上下文（metadata 带 instance_id）生效。
func (aspect *ForkJoinResume) PointCut(ctx types.RuleContext, msg types.RuleMsg, relationType string) bool {
	return msg.GetMetadata().GetValue(constants.KeyInstanceID) != ""
}

// Before 不介入。
func (aspect *ForkJoinResume) Before(ctx types.RuleContext, msg types.RuleMsg, relationType string) types.RuleMsg {
	return msg
}

// After 节点完成后补合流判定。判定是附加动作，出错只记日志，不影响节点本身的完成。
func (aspect *ForkJoinResume) After(ctx types.RuleContext, msg types.RuleMsg, err error, relationType string) types.RuleMsg {
	defer func() {
		if e := recover(); e != nil {
			logrus.Errorf("fork join resume after node completion panicked: instanceId=%s nodeId=%s: %v",
				msg.GetMetadata().GetValue(constants.KeyInstanceID), ctx.GetSelfId(), e)
		}
	}()
	// 失败分支不走 Success 续流；恢复驱动里的节点不重复触发（恢复本身就是合流
	// 判定的一次执行）；发起/结束节点不在分支体内
	if err != nil || relationType == types.Failure ||
		msg.GetMetadata().GetValue(constants.KeyForkResume) != "" {
		return msg
	}
	rs, ok := aspect.runtime()
	if !ok {
		return msg
	}
	nodeType := ctx.Self().Type()
	if nodeType == types.NodeTypeEnd || nodeType == constants.TaskTypeStartTask ||
		nodeType == constants.NodeTypeFork || nodeType == constants.NodeTypeJoin {
		return msg
	}
	if rerr := rs.resumeForkJoin(ctx.GetContext(),
		msg.GetMetadata().GetValue(constants.KeyInstanceID),
		msg.GetMetadata().GetValue(constants.KeyProcessID), ctx.GetSelfId()); rerr != nil {
		logrus.WithError(rerr).WithFields(logrus.Fields{
			"instanceId": msg.GetMetadata().GetValue(constants.KeyInstanceID),
			"node":       ctx.GetSelfId(),
		}).Warn("fork join resume after node completion failed")
	}
	return msg
}

func (aspect *ForkJoinResume) runtime() (forkJoinResumer, bool) {
	if aspect.workflowEngine == nil {
		return nil, false
	}
	rs, ok := aspect.workflowEngine.GetRuntimeServiceInternal().(forkJoinResumer)
	return rs, ok
}
