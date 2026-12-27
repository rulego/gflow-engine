package service

// 并发 Signal 真库回归：等待行在真实 PostgreSQL/MySQL 行锁下并发唤醒、超时放行、
// 终止竞态时恰好一次续流，不产生重复或孤儿下游任务。夹具与 instance_lock_test
// 同口径：未设置 TEST_PG_DSN / TEST_MYSQL_DSN 时整体跳过。
//
// 本包测试不能 import components，流程里的等待占位节点用无副作用的测试节点，等待行
// 由测试播种（信号匹配只认行上的 task_type）；续流下游由探针节点插一行观测，门闩
// 把续流拦在探针处直到并发败者重读完，避免归档与败者的重读竞争。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rulego/rulego"
	"github.com/rulego/rulego/api/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/types/constants"
	"github.com/rulego/gflow-engine/types/enums"
)

const (
	signalConcDBName = "gflow_signaltest"
	signalConcTenant = "tenant-sigconc"
	signalConcOwner  = "sig-starter"
)

// signalConcWaitNode 等待占位节点：等待行由测试播种，续流重入本节点时只放行。
type signalConcWaitNode struct{}

func (n *signalConcWaitNode) Type() string                                 { return "signalConcWait" }
func (n *signalConcWaitNode) New() types.Node                              { return &signalConcWaitNode{} }
func (n *signalConcWaitNode) Init(types.Config, types.Configuration) error { return nil }
func (n *signalConcWaitNode) Destroy()                                     {}
func (n *signalConcWaitNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	ctx.TellSuccess(msg)
}

// signalConcProbeNode 下游探针节点：每执行一次向 wf_task 插一行（主键确定性，重复
// 驱动插不进第二行，靠 live+hi 两表计数断言续流次数）。节点类型全局注册一次，
// db 句柄经包级变量按用例切换（-count=2 重跑时每个用例环境各连各的库）。
type signalConcProbeNode struct{}

// 测试侧门闩：非 nil 时探针阻塞，直到测试放行。三个用例串行复用，用例开始时置入、
// 结束时清空。
var (
	signalConcGateMu sync.Mutex
	signalConcGate   chan struct{}

	signalConcProbeDBMu sync.Mutex
	signalConcProbeDB   *gorm.DB
)

func setSignalConcGate(ch chan struct{}) {
	signalConcGateMu.Lock()
	defer signalConcGateMu.Unlock()
	signalConcGate = ch
}

func currentSignalConcGate() chan struct{} {
	signalConcGateMu.Lock()
	defer signalConcGateMu.Unlock()
	return signalConcGate
}

func setSignalConcProbeDB(db *gorm.DB) {
	signalConcProbeDBMu.Lock()
	defer signalConcProbeDBMu.Unlock()
	signalConcProbeDB = db
}

func currentSignalConcProbeDB() *gorm.DB {
	signalConcProbeDBMu.Lock()
	defer signalConcProbeDBMu.Unlock()
	return signalConcProbeDB
}

func (n *signalConcProbeNode) Type() string                                 { return "signalConcProbe" }
func (n *signalConcProbeNode) New() types.Node                              { return &signalConcProbeNode{} }
func (n *signalConcProbeNode) Init(types.Config, types.Configuration) error { return nil }
func (n *signalConcProbeNode) Destroy()                                     {}

func (n *signalConcProbeNode) OnMsg(ctx types.RuleContext, msg types.RuleMsg) {
	if ch := currentSignalConcGate(); ch != nil {
		<-ch
	}
	instanceID, tenantID, processID := "", "", ""
	if msg.Metadata != nil {
		instanceID = msg.Metadata.GetValue(constants.KeyInstanceID)
		tenantID = msg.Metadata.GetValue(constants.KeyTenantID)
		processID = msg.Metadata.GetValue(constants.KeyProcessID)
	}
	db := currentSignalConcProbeDB()
	if instanceID == "" || db == nil {
		ctx.TellFailure(msg, fmt.Errorf("probe node missing instance id or db handle"))
		return
	}
	// 实例已被终止/归档时不建行：与 TaskCreator 的"实例不能收任务"守卫同口径，
	// 终止竞态下不得留下孤儿在途行。
	var status string
	_ = db.Raw("SELECT status FROM wf_instance WHERE id = ?", instanceID).Scan(&status).Error
	if status == "" || enums.IsTerminalInstanceStatus(enums.InstanceStatus(status)) {
		ctx.TellSuccess(msg)
		return
	}
	row := &model.WfTask{
		ID:                "probe-" + instanceID,
		ProcessInstanceID: &instanceID,
		ProcessID:         processID,
		TaskType:          constants.TaskTypeUserTask,
		TaskDefKey:        "downstream_probe",
		Name:              "下游探针",
		Status:            string(enums.TaskStatusActive),
		TenantID:          tenantID,
		CreatedBy:         signalConcOwner,
	}
	if err := db.Create(row).Error; err != nil && !signalConcDuplicateKey(err) {
		ctx.TellFailure(msg, fmt.Errorf("probe row insert failed: %w", err))
		return
	}
	ctx.TellSuccess(msg)
}

// signalConcDuplicateKey 探针行的确定性主键撞上既有行（重复驱动）按幂等放行。
func signalConcDuplicateKey(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate") || strings.Contains(msg, "unique")
}

// signalConcEnv 真库上的完整引擎。三个用例共享一个临时库与引擎，用例之间以不同的
// process/instance ID 隔离；临时库用生产 init 脚本建表，表结构随脚本演进，不在测试里复制 DDL。
type signalConcEnv struct {
	t      *testing.T
	db     *gorm.DB
	engine WorkflowEngine
	rs     RuntimeServiceInternal
}

func newSignalConcEnv(t *testing.T, driver, adminDSN string) *signalConcEnv {
	t.Helper()
	admin, err := openDialector(driver, adminDSN)
	require.NoError(t, err, "connect admin %s", driver)
	adminSQL, err := admin.DB()
	require.NoError(t, err)
	_, err = adminSQL.Exec("DROP DATABASE IF EXISTS " + signalConcDBName)
	require.NoError(t, err, "drop stale %s", signalConcDBName)
	_, err = adminSQL.Exec("CREATE DATABASE " + signalConcDBName)
	require.NoError(t, err, "create %s", signalConcDBName)

	dsn := withDBName(adminDSN, driver, signalConcDBName)
	db, err := openDialector(driver, dsn)
	require.NoError(t, err, "connect %s", signalConcDBName)
	// 多连接池：并发请求落在不同连接上，串行化只能来自行锁（SQLite 单连接本就串行）。
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(8)
	sqlDB.SetMaxIdleConns(8)

	// 清理（注册的逆序：探针句柄 → 引擎 → 删库）：删库前先关两条连接池，
	// PostgreSQL 会因连接占用拒绝 DROP DATABASE（-count=2 第二轮建库时暴露）。
	var eng WorkflowEngine
	t.Cleanup(func() {
		_ = sqlDB.Close()
		if eng != nil {
			if engDB, err := eng.GetDB().DB(); err == nil {
				_ = engDB.Close()
			}
		}
		_, _ = adminSQL.Exec("DROP DATABASE IF EXISTS " + signalConcDBName)
		_ = adminSQL.Close()
	})

	for _, stmt := range signalConcSplitSQL(signalConcReadScript(t, driver)) {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("exec init script: %v\nstmt: %.200s", err, stmt)
		}
	}

	eng, err = NewWorkflowEngineBuilder().SetName("signal-conc-engine").
		SetConfig(&config.Config{Database: &config.DatabaseConfig{
			Driver:       driver,
			Dsn:          dsn,
			MaxOpenConns: 8,
			MaxIdleConns: 8,
		}}).
		Build()
	require.NoError(t, err, "build engine")
	require.NoError(t, eng.Start(context.Background()), "start engine")
	t.Cleanup(func() { _ = eng.Stop(context.Background()) })

	setSignalConcProbeDB(db)
	t.Cleanup(func() { setSignalConcProbeDB(nil) })

	// 全局注册表：-count=2 重跑时类型已存在，按已注册跳过。
	require.NoError(t, signalConcRegisterNode(&signalConcWaitNode{}))
	require.NoError(t, signalConcRegisterNode(&signalConcProbeNode{}))

	return &signalConcEnv{t: t, db: db, engine: eng, rs: eng.GetRuntimeServiceInternal()}
}

// signalConcRegisterNode 幂等注册测试节点：rulego.Registry 是进程级单例，
// 重复运行（-count=2）时同一类型再次注册会报 already exists。
func signalConcRegisterNode(n types.Node) error {
	if err := rulego.Registry.Register(n); err != nil && !strings.Contains(err.Error(), "already exists") {
		return err
	}
	return nil
}

func signalConcReadScript(t *testing.T, driver string) string {
	t.Helper()
	name := "00.init_bpm_mysql.sql"
	if driver == "postgres" {
		name = "00.init_bpm_pg.sql"
	}
	raw, err := os.ReadFile(filepath.Join("..", "scripts", name))
	require.NoError(t, err, "read %s", name)
	return string(raw)
}

// signalConcSplitSQL 按语句切分 init 脚本：跳过 '--' 行注释、'/* */' 块注释与
// '...' 字符串里的分号。生产脚本只有 DDL 与 'SET NAMES'，不含存储过程，够用。
func signalConcSplitSQL(script string) []string {
	var stmts []string
	var cur strings.Builder
	inString := false
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			stmts = append(stmts, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		switch {
		case c == '\'':
			inString = !inString
			cur.WriteByte(c)
		case inString:
			cur.WriteByte(c)
		case c == ';':
			flush()
		case c == '-' && i+1 < len(script) && script[i+1] == '-':
			for i < len(script) && script[i] != '\n' {
				i++
			}
			cur.WriteByte('\n')
		case c == '/' && i+1 < len(script) && script[i+1] == '*':
			end := strings.Index(script[i+2:], "*/")
			if end < 0 {
				i = len(script)
			} else {
				i = i + 2 + end + 1
			}
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return stmts
}

// deployWaitFlow 播种流程定义、active 实例与一条等待中的 waitTask 行，返回实例 ID。
func (e *signalConcEnv) deployWaitFlow(processID, signal string) string {
	e.t.Helper()
	def := map[string]interface{}{
		"ruleChain": map[string]interface{}{"id": processID, "name": processID, "root": true},
		"metadata": map[string]interface{}{
			"firstNodeIndex": 0,
			"nodes": []map[string]interface{}{
				{"id": "wait_node", "type": "signalConcWait", "name": "Wait"},
				{"id": "probe_node", "type": "signalConcProbe", "name": "Probe"},
				{"id": "end", "type": "end", "name": "End"},
			},
			"connections": []map[string]interface{}{
				{"fromId": "wait_node", "toId": "probe_node", "type": "Success"},
				{"fromId": "probe_node", "toId": "end", "type": "Success"},
			},
		},
	}
	raw, err := json.Marshal(def)
	require.NoError(e.t, err, "marshal definition")
	now := time.Now()
	require.NoError(e.t, e.db.Create(&model.WfProcess{
		ID:             processID,
		ProcessKey:     processID,
		Name:           processID,
		Version:        1,
		DefinitionJSON: string(raw),
		Status:         string(enums.ProcessStatusActive),
		PublishTime:    now,
		TenantID:       signalConcTenant,
		CreatedBy:      signalConcOwner,
		CreatedAt:      now,
	}).Error, "seed process %s", processID)

	instID := processID + "-inst"
	bizKey := instID
	require.NoError(e.t, e.db.Create(&model.WfInstance{
		ID:          instID,
		ProcessID:   processID,
		Name:        processID,
		Status:      string(enums.InstanceStatusActive),
		StartUserID: signalConcOwner,
		BusinessKey: &bizKey,
		TenantID:    signalConcTenant,
		CreatedBy:   signalConcOwner,
		CreatedAt:   now,
	}).Error, "seed instance %s", instID)

	vars := `{"` + constants.VarsWaitTaskSignal + `":"` + signal + `"}`
	require.NoError(e.t, e.db.Create(&model.WfTask{
		ID:                instID + "-wait",
		ProcessInstanceID: &instID,
		ProcessID:         processID,
		TaskType:          constants.TaskTypeWaitTask,
		TaskDefKey:        "wait_node",
		Name:              "等待信号",
		Status:            string(enums.TaskStatusActive),
		Variables:         &vars,
		TenantID:          signalConcTenant,
		CreatedBy:         signalConcOwner,
		CreatedAt:         now,
	}).Error, "seed wait row for %s", instID)
	return instID
}

// probeRows 续流探针行的总数（live+hi）：实例完成后探针行被归档出 wf_task。
func (e *signalConcEnv) probeRows(instID string) int64 {
	e.t.Helper()
	var n int64
	require.NoError(e.t, e.db.Raw(
		"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND task_def_key = 'downstream_probe'", instID,
	).Scan(&n).Error)
	require.NoError(e.t, e.db.Raw(
		"SELECT COUNT(*) FROM wf_hi_task WHERE process_instance_id = ? AND task_def_key = 'downstream_probe'", instID,
	).Scan(&n).Error, "count archived probe rows")
	return n
}

// awaitProbeRow 等门闩放行后的异步续流落定：探针行建好、实例归档完成。
func (e *signalConcEnv) awaitProbeRow(instID string) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		return e.probeRows(instID) == 1
	}, 10*time.Second, 20*time.Millisecond, "门闩放行后续流应恰好建 1 张下游任务")
	require.Eventually(e.t, func() bool {
		return e.instanceStatus(instID) == string(enums.InstanceStatusCompleted)
	}, 10*time.Second, 20*time.Millisecond, "续流后实例应完结归档")
}

func (e *signalConcEnv) instanceStatus(instID string) string {
	e.t.Helper()
	var status string
	_ = e.db.Raw("SELECT status FROM wf_instance WHERE id = ?", instID).Scan(&status).Error
	if status != "" {
		return status
	}
	require.NoError(e.t, e.db.Raw("SELECT status FROM wf_hi_instance WHERE id = ?", instID).Scan(&status).Error)
	return status
}

// activeRowsFor 实例名下仍在途的任务行数：终止/完成后应为 0，非 0 即孤儿续流。
func (e *signalConcEnv) activeRowsFor(instID string) int64 {
	e.t.Helper()
	var n int64
	require.NoError(e.t, e.db.Raw(
		"SELECT COUNT(*) FROM wf_task WHERE process_instance_id = ? AND status IN ('active','pending')", instID,
	).Scan(&n).Error)
	return n
}

// signalConcCtx 系统内部调用上下文：SignalWaitTaskTimeout 的属主豁免走这条口径。
func signalConcCtx() context.Context {
	return WithInternalCallingMode(bindActor(context.Background(), SystemActor()))
}

func TestSignalConcurrency_RealDB(t *testing.T) {
	driver, dsn, ok := pickRealDBDSN()
	if !ok {
		t.Skip("set TEST_PG_DSN or TEST_MYSQL_DSN to run the real-DB signal concurrency tests")
	}
	env := newSignalConcEnv(t, driver, dsn)
	owner := Actor{UserID: signalConcOwner, TenantID: signalConcTenant, UserName: signalConcOwner}

	t.Run("ConcurrentSignalExactlyOnce", func(t *testing.T) {
		instID := env.deployWaitFlow("sigconc-many", "s_many")

		// 门闩把续流拦在探针处（探针在 end 之前），归档要等门闩打开：全部 Signal
		// 返回之前，等待行保持"已完成但未归档"，败者重读必然看到 ErrConflict。
		// 链驱动是异步的（rulego 走协程池），Signal 返回 ≠ 续流完成，后续断言用
		// Eventually 等门闩放行后的续流落定。
		gate := make(chan struct{})
		setSignalConcGate(gate)
		t.Cleanup(func() { setSignalConcGate(nil) })

		const n = 16
		var wg sync.WaitGroup
		start := make(chan struct{})
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- env.rs.Signal(context.Background(), owner, instID, "s_many", nil)
			}()
		}
		close(start)
		wg.Wait()
		close(errs)

		successes := 0
		for err := range errs {
			if err == nil {
				successes++
				continue
			}
			assert.True(t, errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound),
				"败者应按业务冲突/未找到返回: %v", err)
		}
		assert.Equal(t, 1, successes, "恰好一次唤醒成功")

		close(gate)
		env.awaitProbeRow(instID)
	})

	t.Run("ConcurrentSignalVsTimeoutApprove", func(t *testing.T) {
		instID := env.deployWaitFlow("sigconc-timeout", "s_timeout")

		gate := make(chan struct{})
		setSignalConcGate(gate)
		t.Cleanup(func() { setSignalConcGate(nil) })

		var wg sync.WaitGroup
		results := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			results <- env.rs.Signal(context.Background(), owner, instID, "s_timeout", nil)
		}()
		go func() {
			defer wg.Done()
			results <- env.rs.SignalWaitTaskTimeout(signalConcCtx(), instID, "wait_node", "s_timeout")
		}()
		wg.Wait()
		close(results)

		successes := 0
		for err := range results {
			if err == nil {
				successes++
				continue
			}
			assert.True(t, errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound),
				"后到一方按业务冲突/未找到返回: %v", err)
		}
		assert.Equal(t, 1, successes, "唤醒与超时放行恰好一方成功")

		close(gate)
		env.awaitProbeRow(instID)
	})

	t.Run("ConcurrentSignalVsTerminate", func(t *testing.T) {
		instID := env.deployWaitFlow("sigconc-terminate", "s_term")

		// 门闩保证终止级联先于续流落定：Signal 赢了也停在探针处，终止归档完成后
		// 才放行，被拒的驱动不会给已终止实例建下游任务。
		gate := make(chan struct{})
		setSignalConcGate(gate)
		t.Cleanup(func() { setSignalConcGate(nil) })

		var wg sync.WaitGroup
		results := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			results <- env.rs.Signal(context.Background(), owner, instID, "s_term", nil)
		}()
		go func() {
			defer wg.Done()
			results <- env.rs.TerminateProcessInstance(context.Background(), owner, instID, "并发终止")
		}()
		wg.Wait()
		close(results)

		for err := range results {
			assert.True(t, err == nil || errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) ||
				errors.Is(err, ErrInstanceNotFound) || errors.Is(err, ErrInstanceTerminal),
				"并发竞争的失败应按业务错误返回: %v", err)
		}

		close(gate)
		// 续流落定（放行或被终态守卫拒绝）后再做孤儿与终态断言。
		require.Eventually(t, func() bool {
			return enums.IsTerminalInstanceStatus(enums.InstanceStatus(env.instanceStatus(instID)))
		}, 5*time.Second, 20*time.Millisecond, "实例应以终态收场")
		assert.True(t, env.probeRows(instID) <= 1, "下游任务数不超过 1")
		assert.Zero(t, env.activeRowsFor(instID), "无孤儿续流：实例名下不应残留在途任务行")
	})
}
