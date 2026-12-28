package service

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 直接调用 DispatchTaskEvent 的位置清单。事务内产生的事件必须经 emitTaskEvent 发出，
// 否则事务内监听器收不到，事件还可能派发在提交之前。新增派发点：事务内的走
// emitTaskEvent；确属事务外的，在这里登记。
func TestDirectTaskEventDispatchSites(t *testing.T) {
	allowed := map[string]int{
		"task_event_dispatch.go":   1, // 函数定义
		"transactional_event.go":   2, // emitTaskEvent 登记的提交后派发
		"overdue_actions.go":       2, // remindOverdueTask / RunDueReminders：巡检在事务外
		"runtime_service_impl.go":  1, // started：发起并驱动之后
		"task_service_recall.go":   1, // 终态收回：实例复活并重入之后
		"task_service_reassign.go": 1, // 改派：事务返回之后
	}
	got := map[string]int{}
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		require.NoError(t, err)
		n := 0
		for _, line := range strings.Split(string(src), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "//") {
				continue
			}
			n += strings.Count(line, "DispatchTaskEvent(")
		}
		if n > 0 {
			got[f] = n
		}
	}
	assert.Equal(t, allowed, got)
}
