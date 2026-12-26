package e2e

import (
	"flag"
	"os"
	"testing"
)

// TestMain 在 -short 下跳过整个 e2e 包：260+ 用例共享一个引擎串行执行约 2 分钟，
// 是本地全量 go test 的主要耗时。开发快速回归用 go test -short ./...，CI 仍跑全量。
func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(0)
	}
	os.Exit(m.Run())
}
