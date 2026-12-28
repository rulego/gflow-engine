# GFlow Engine

[![GoDoc](https://pkg.go.dev/badge/github.com/rulego/gflow-engine)](https://pkg.go.dev/github.com/rulego/gflow-engine)
[![Go Report](https://goreportcard.com/badge/github.com/rulego/gflow-engine)](https://goreportcard.com/report/github.com/rulego/gflow-engine)

English | [简体中文](README.md)

> **GFlow** — AI pre-screens · Humans approve · Automation follows

`GFlow Engine` is a lightweight, embeddable approval workflow engine built on [RuleGo](https://github.com/rulego/rulego). Process definitions reuse the `RuleGo` rule-chain DSL (JSON), while tasks, process instances and history are persisted to a relational database by the engine itself — no separate process middleware to deploy. Approval nodes and automation nodes (rule chains, HTTP calls, AI agents, sub-processes) live in the same process DSL — downstream actions run automatically once approved; Chinese-style approval semantics (any-sign, all-sign, threshold vote, sequential approval, dynamic add/remove signers, return) work out of the box.

> Note: the DSL is a BPMN-style approval flow in JSON form; it does not parse BPMN 2.0 XML.

## Features

* **Chinese-style approval semantics out of the box:** any-sign, all-sign (unanimous with one-vote veto), threshold vote (majority/percent/count), sequential approval, dynamic add/remove signers, transfer, delegation, claim, return, withdraw, overdue handling — no extra development. Definitions are versioned: running instances stay on the version they started with.
* **Approvals and automation in one flow:** the process DSL is a `RuleGo` rule chain — approval nodes mix freely with gateways, parallel branches, rule chains, HTTP calls, AI agents and sub-processes. Once approved, downstream actions run automatically (booking, notifications, writing back to your systems).
* **Embeds in your host, identity stays yours:** integrate as a pure Go library with no user-store coupling; approvers resolve by user/role/department/department head/direct manager and multi-level chains via `IdentityService`; every operation is permission-checked against the actor, with multi-tenancy end to end.
* **Lightweight and dependable:** no mandatory middleware; PostgreSQL / MySQL out of the box (pluggable dialects for Dameng, Kingbase, ...); runtime/history table split keeps audits off the hot path; 18 task event hooks drive notifications and other side effects ([docs/events.md](docs/events.md)).

GFlow Engine itself is a generic approval workflow engine library and does not depend on GFlow Platform. GFlow Platform is the official host and enterprise edition built on the engine; see [examples/neutral_host](examples/neutral_host) for the minimal host integration.

## GFlow Platform (Enterprise Edition)

**GFlow Platform (极风工作流)** is a ready-to-run approval workflow platform built on GFlow Engine (the enterprise edition of GFlow), with both frontend and backend included:

- **Approval center**: initiate requests; to-do / done / CC'd to me; approval statistics
- **Process designer + form designer**: business staff build flows and forms by drag & drop, zero code
- **AI approval**: AI agents join the approval flow and pre-screen requests
- **IM integration**: approval to-dos pushed in real time as work-notify cards to DingTalk / WeCom / Feishu; tap the card to land on the approval detail with passwordless sign-in; directory sync and account binding out of the box
- **Admin console**: process definitions, instances, tasks, automation, organization & permissions

- Site: <https://gflow.rulego.cc/en/>
- Live demo: <http://8.134.32.225:8081> (`admin` / `admin123`)

## Screenshots

Real screenshots of GFlow Platform (极风工作流).

<p align="center">
  <img src="docs/images/screens/designer.jpg" alt="GFlow Platform process designer: tree-style canvas with approvers, approval mode and fallback rules configured in one drawer" width="820" />
  <br/><sub><b>Process Designer</b> — tree-style canvas + approval configuration drawer, zero code for business admins</sub>
</p>

<p align="center">
  <img src="docs/images/screens/screens-pair-1.jpg" alt="GFlow Platform workbench and new request" width="820" />
  <br/><sub><b>Workbench · New Request</b> — to-dos at a glance; pick a template, fill the form, done in a minute</sub>
</p>

<p align="center">
  <img src="docs/images/screens/screens-pair-2.jpg" alt="GFlow Platform approval inbox and approval detail with condition hits and upcoming nodes" width="820" />
  <br/><sub><b>Approval Inbox · Approval Detail</b> — inbox-style to-dos; the timeline shows condition hits and every upcoming approver</sub>
</p>

<p align="center">
  <img src="docs/images/screens/mobile-trio.jpg" alt="GFlow Platform mobile H5: my approvals, approval detail and new request" width="720" />
  <br/><sub><b>Mobile H5</b> — start, approve and track requests right from your phone</sub>
</p>

<p align="center">
  <img src="docs/images/screens/im-notify.jpg" alt="GFlow Platform IM work notifications: approval to-do cards in DingTalk, WeCom and Feishu; tap Go handle to land on the approval detail without signing in" width="820" />
  <br/><sub><b>IM Work Notifications</b> — approval to-dos pushed to DingTalk / WeCom / Feishu; tap the card to handle it with passwordless sign-in</sub>
</p>

## Installation

```bash
go get github.com/rulego/gflow-engine
```

Requires Go 1.24+ and RuleGo v0.37+. Initialize the workflow tables with `scripts/00.init_bpm_pg.sql` (PostgreSQL) or `scripts/00.init_bpm_mysql.sql` (MySQL); initialization and upgrade guidance lives in [docs/migration.md](docs/migration.md).

## Database setup

The engine manages only its own workflow tables; users, roles and departments belong to the host application.

**PostgreSQL:**

```bash
createdb gflow   # create the database first (or: psql -c "CREATE DATABASE gflow")
psql -d gflow -f scripts/00.init_bpm_pg.sql
```

**MySQL:**

```bash
mysql -u root -p -e "CREATE DATABASE gflow DEFAULT CHARACTER SET utf8mb4"
mysql --default-character-set=utf8mb4 -u root -p gflow < scripts/00.init_bpm_mysql.sql
```

The engine owns 7 `wf_`-prefixed tables: process definitions, instances and tasks (runtime + history each), the candidate pool, and approval comments — see [docs/migration.md](docs/migration.md) for column details.

## Quick start

Run the complete example before integrating it yourself (deploy → start → approve → inspect instance status in one go, zero-dependency on in-memory SQLite):

```bash
go run ./examples/leave_approval
```

Minimal integration code:

```go
package main

import (
	"context"
	"log"

	"github.com/rulego/gflow-engine/components"
	"github.com/rulego/gflow-engine/config"
	"github.com/rulego/gflow-engine/model"
	"github.com/rulego/gflow-engine/service"
)

func main() {
	ctx := context.Background()

	// 1. Configure the database and start the engine
	cfg := &config.Config{
		Database: &config.DatabaseConfig{
			Driver: "postgres",
			Dsn:    "host=127.0.0.1 user=postgres password=postgres dbname=gflow port=5432 sslmode=disable",
		},
	}
	engine, err := service.NewWorkflowEngineBuilder().
		SetName("demo").
		SetConfig(cfg).
		SetIDGenerator(service.NewIDGenerator()).
		Build()
	if err != nil {
		log.Fatalf("build engine: %v", err)
	}
	if err := engine.Start(ctx); err != nil {
		log.Fatalf("start engine: %v", err)
	}
	defer engine.Stop(ctx)

	// 2. Register workflow node components (userTask/serviceTask/automation/...)
	//    Dependencies are pulled from the engine itself; register your host service
	//    functions via WithServiceFuncs — see docs/components.md.
	//    Note: engine.Start must have succeeded first, otherwise registration
	//    fails fast with an error.
	if err := components.RegisterFromEngine(engine); err != nil {
		log.Fatalf("register components: %v", err)
	}

	// 3. Deploy a process definition (the DSL is a rulego rule chain JSON,
	//    see examples/leave_approval). All mutating operations take an explicit
	//    actor — the operator identity used for auditing and permission checks.
	admin := service.Actor{UserID: "admin", UserName: "admin", TenantID: "default"}
	_, err = engine.GetProcessService().Deploy(ctx, admin, &model.WfProcess{
		ProcessKey:     "leave_approval",
		Name:           "Leave Approval",
		DefinitionJSON: leaveApprovalDSL, // process DSL JSON; see examples/leave_approval/dsl.json for reference
		TenantID:       "default",
		CreatedBy:      "admin",
	}, true)
	if err != nil {
		log.Fatalf("deploy process: %v", err)
	}

	// 4. Start a process instance (pass service.WithDraft() as a variadic
	//    option to start in draft mode; omit it for a normal start)
	instanceID, err := engine.GetRuntimeService().StartProcessInstanceByKey(
		ctx,
		service.Actor{UserID: "emp001", UserName: "Zhang San", TenantID: "default"},
		"leave_approval",
		"leave_emp001_1", // business key
		map[string]interface{}{"days": 5, "managerId": "mgr001", "reason": "family affairs"},
	)
	if err != nil {
		log.Fatalf("start instance: %v", err)
	}
		log.Printf("instance started: %s", instanceID)
}
```

Handling a pending task (also import `github.com/rulego/gflow-engine/types/dto` and `.../types/enums`):

```go
tasks, _, err := engine.GetTaskService().GetTaskList(ctx, service.Actor{
	UserID:   "mgr001",
	TenantID: "default",
}, &dto.TaskQuery{
	Assignee: "mgr001",
	PageRequest: dto.PageRequest{
		Status:   []string{string(enums.TaskStatusPending), string(enums.TaskStatusActive)},
		PageSize: 10,
	},
})
if err != nil || len(tasks) == 0 {
	return
}

err = engine.GetTaskService().CompleteWithApproval(ctx, service.Actor{
	UserID:   "mgr001",
	TenantID: "default",
}, &service.ApprovalRequest{
	TaskID:         tasks[0].ID,
	ApprovalResult: enums.ApprovalResultApproved,
	Comment:        "approved",
})
```

A complete runnable example (single sign-off, all-sign, sequential approval) lives in [examples/leave_approval](examples/leave_approval) — it runs zero-dependency on an in-memory SQLite database by default (`GFLOW_DSN` switches to PostgreSQL/MySQL). An `httpCall` + `switch` combination example (query an external API, map the response into process variables, route by the result) lives in [examples/http_call](examples/http_call). A minimal neutral-host example with no gform fields lives in [examples/neutral_host](examples/neutral_host). Examples inject the `service/identitytest` test identity explicitly (see the next section); inject your own `IdentityService` for production.

## Identity integration (organizational data)

The engine does not bind to any user system. Tasks offered to roles, departments, department heads or direct managers resolve their assignees through the `service.IdentityService` interface — in production you must inject an implementation backed by your own user/role/department tables.

For tests and examples, inject the `github.com/rulego/gflow-engine/service/identitytest` helper explicitly (`identitytest.New()` for empty data, `identitytest.New(identitytest.WithSeedData())` for the seed fixture). The old `service.NewIdentityService*` / `IdentityServiceImpl` are deprecated compatibility wrappers:

```go
engine, err := service.NewWorkflowEngineBuilder().
	SetName("demo").
	SetConfig(cfg).
	SetIdentityService(identitytest.New(identitytest.WithSeedData())).
	Build()
```

Production implementation example:

```go
// Implement all 9 methods of service.IdentityService against your org tables
type OrgIdentityService struct {
	db *gorm.DB // host application data source
}

// Users by role (role candidate tasks); the other methods follow the same pattern
func (s *OrgIdentityService) GetUserIDsByRoleID(ctx context.Context, tenantID, roleID string) ([]string, error) {
	var userIDs []string
	err := s.db.WithContext(ctx).
		Table("user_roles").
		Where("tenant_id = ? AND role_id = ?", tenantID, roleID).
		Pluck("user_id", &userIDs).Error
	return userIDs, err
}

// Remaining methods and their purpose:
//   GetUserIDsByDepartmentID        users by department (dept candidate tasks)
//   GetDepartmentManagerUserID      department head (dept candidate tasks / manager scope=specified)
//   GetUserManagerID                next department head up the chain (manager scope=primary, multiLevelManager)
//   GetUserManagerHierarchy         multi-level department head hierarchy (kept for existing hosts)
//   GetUserDepartmentID             department of a user
//   GetRoleIDsByUserID              roles of a user (todo visibility for role candidates)
//   GetDepartmentIDsByUserID        departments of a user (todo visibility for dept candidates)
//   GetUserIDsByGroupID             users by custom group (reserved extension)
//
// Optional extensions (probed by type assertion):
//   GetUserDirectManagerID          person's direct manager (directManager / multiLevelDirectManager; falls back to GetUserManagerID)
//   GetFirstLevelDepartmentManagerUserID  head of the top-level department containing the primary department (manager scope=firstLevel)
```

Inject it through the builder:

```go
engine, err := service.NewWorkflowEngineBuilder().
	SetName("demo").
	SetConfig(cfg).
	SetIdentityService(&OrgIdentityService{db: gormDB}).
	Build()
```

Mapping from approver configuration (`approver.type`) to interface methods:

| approver.type | Resolving methods |
|---|---|
| `user` | none (user IDs given directly via `userIds`) |
| `role` | `GetUserIDsByRoleID`; todo visibility via `GetRoleIDsByUserID` |
| `dept` | `GetUserIDsByDepartmentID` / `GetDepartmentManagerUserID`; todo visibility via `GetDepartmentIDsByUserID` |
| `manager` | `scope` default/`primary` walks via `GetUserManagerID`; `specified` calls `GetDepartmentManagerUserID`; `firstLevel` uses the optional `FirstLevelDepartmentManagerProvider.GetFirstLevelDepartmentManagerUserID` |
| `directManager` / `multiLevelDirectManager` | optional `UserDirectManagerProvider.GetUserDirectManagerID` (person's direct-manager chain; falls back to `GetUserManagerID`) |
| `multiLevelManager` | `GetUserManagerID` (walks levels 1..N or to the top) |
| `initiatorSelect` / `initiatorSelf` | none (chosen by initiator / the initiator) |

> Optional hardening: if the implementation also implements `TenantMembershipChecker` (`IsUserInTenant`), the engine verifies that transfer/delegation/reassign targets belong to the task's tenant and blocks cross-tenant reassignment; without it the check is skipped (with a warning logged).

## Process DSL

A process definition is a `RuleGo` rule chain: `nodes` describe the steps, `connections` describe the flow, and approval configuration lives in each node's `configuration`. The BPM extension nodes:

| Node type | Description |
|---|---|
| `startTask` | Start node: marks the process entry point; no auth checks (handled by the initiator layer) |
| `userTask` | Human approval task: single/countersign, candidates (user/role/department), form (`formKey` passed through to `wf_task.form_key`), priority, due date; `configuration.taskName`/`taskDescription` override the node name/description |
| `ccTask` | CC task: creates a CC record and notifies the host app via `CCTaskCreatedListener` |
| `serviceTask` | Service task: invokes a Go function (registered via `action.Functions`) |
| `automation` | Automation node: invokes a `RuleGo` rule chain |
| `subProcess` | Sub-process: starts an independent child instance, then returns to the parent flow |
| `aiAgent` | AI agent node: invokes an agent rule chain and routes the output |
| `httpCall` | HTTP call: synchronous external request, response merged into process variables |
| `startProcess` | Rule-chain-only: starts a BPM process instance from within a rule chain (e.g. scheduled auto-start of approvals) |

Native `RuleGo` nodes (`switch` gateways, `fork`/`inclusive`/`join` parallel joins, ...) can be used directly — see the [RuleGo standard components](https://rulego.cc/pages/standard-components/).

For the full node reference (configuration fields, approval modes, reject strategies, `httpCall` SSRF protection) see [docs/components.md](docs/components.md). The complete documentation set for embedders — task lifecycle, events, persistence model — is indexed in [docs/README.md](docs/README.md).

## Extension points

See [docs/extending.md](docs/extending.md) for the full guide and examples for each extension point.

* **Approver types:** implement `components.ApproverResolver` and register it via `RegisterApproverResolver` to add position-based, external-directory or other approver selection modes.
* **Service functions:** register Go functions via `components.Services.Register` for `serviceTask` nodes to call by name; metadata feeds the designer catalog.
* **Action interceptors:** `Builder.AddActionInterceptor` steps in before approve, reject, transfer and other actions enter the transaction — veto an action or rewrite its input.
* **Timeout actions:** `TaskService.RunOverdueActions` executes a node's `timeout` configuration; non-built-in actions are registered via `RegisterTimeoutActionHandler`.
* **Identity:** implement `service.IdentityService` to resolve approvers by role, department, group, department head, direct manager, or multi-level chains.
* **Storage:** inject custom stores via `Builder.SetStores`; entries not provided fall back to the built-in DAOs.
* **SQL dialect:** implement `service.DialectProvider` to support additional databases — see [examples/custom_dialect](examples/custom_dialect) (Dameng, Kingbase).
* **Distributed locking:** the engine ships a built-in local in-memory lock (`lock.NewLocalLock`). For multi-instance deployments, implement the `lock.Locker` interface (e.g. Redis `SET NX` with a Lua-script release) and inject it via `WorkflowEngineBuilder.SetLocker`.
* **Transactional events:** `Builder.AddTransactionalTaskEventListener` receives events inside the same transaction as the state change — write them to an outbox table so nothing is lost; see [docs/events.md](docs/events.md) for coverage.
* **Task events:** `TaskEventListener` / `CCTaskCreatedListener` receive task lifecycle events to drive notifications and other side effects — see [docs/events.md](docs/events.md) for the full event catalog, payload fields and integration guide.
* **Runtime metrics:** `Builder.SetMetricsListener` receives samples for instance row-lock transactions, drive gate waits, engine pool loads/reloads and chain drive failures; wiring them into a monitoring system is up to the host — see [docs/extending.md](docs/extending.md).

## Contact & commercial licensing

GFlow Engine is free and open source (Apache-2.0). If you need the Enterprise Edition —
**GFlow Platform**（极风工作流）with source-code delivery (flow/form designers, approval UI,
AI review) — or commercial support, see <https://gflow.rulego.cc/> or reach us through
any of these channels (please mention your purpose when adding):

- QQ: [2215016127](tencent://message/?uin=2215016127&Site=&Menu=yes)
- WeChat: `rulegoteam`
- Email: [rulego@outlook.com](mailto:rulego@outlook.com)

## License

`GFlow Engine` is licensed under Apache 2.0. See the [LICENSE](LICENSE) file for details.
