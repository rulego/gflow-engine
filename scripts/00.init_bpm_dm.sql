-- ============================================================
-- GFlow 工作流表建表脚本（达梦 DM8）
--
-- 建表清单：wf_process / wf_instance / wf_hi_instance /
--           wf_task / wf_task_assignee / wf_hi_task / wf_task_comment
-- 仅包含工作流引擎自身的表；用户/角色/部门等系统表由宿主应用负责。
-- 与 PostgreSQL / MySQL 版本保持同构：表名、列名、列序、默认值、
-- 索引名称及索引列一一对应，仅按达梦方言调整写法。
--
-- 前置条件（dminit 建库参数，建库时决定、事后不可修改）：
--   - CHARSET=1           UTF-8 字符集
--   - CASE_SENSITIVE      敏感或不敏感都可以：本脚本标识符不加引号，入库后
--                         敏感实例上是大写、不敏感实例上是小写，应用侧两种
--                         都对得上。数据比较是否区分大小写随实例：敏感同
--                         PostgreSQL，不敏感同 MySQL 默认排序规则
--   字符列一律写成 VARCHAR(n CHAR)，不依赖 LENGTH_IN_CHAR 取值。
--
-- 用法：
--   disql 用户名/密码@主机:端口
--   SQL> start scripts/00.init_bpm_dm.sql
--
-- 说明：
--   - 脚本幂等（CREATE TABLE/INDEX IF NOT EXISTS，DM8 V8 2025-01 构建实测
--     原生支持）：重复执行只建缺失的表，不会改动已有表和数据，也不会更新
--     已有表结构。需要重置时请重建模式；已有实例的结构升级按 gflow 仓库
--     scripts/patch/ 的补丁手工执行。
--   - 字段约定：主键 VARCHAR(36)；引用列（*_id/*_by，含 tenant_id）统一
--     VARCHAR(64)；时间列 TIMESTAMP(3) WITH TIME ZONE（PG 版为 TIMESTAMPTZ，
--     MySQL 版为 DATETIME(3)）；VARCHAR 统一写为 VARCHAR(n CHAR) 按字符计长。
--   - definition_json / variables 等 JSON 内容以 TEXT 存储，校验由应用层
--     负责（MySQL 版对应列为 JSON 类型）。
--   - wf_instance 的 (tenant_id, business_key) 唯一性改写为函数唯一索引：
--     达梦复合唯一键只要不全为 NULL 就参与唯一性判定（与 PG/MySQL 的
--     “全 NULL 才跳过”相反），business_key 为 NULL 的多行会被误拦；故用 CASE
--     表达式把 business_key 为 NULL 的行归一为整体 NULL（NULL 键不入索引、
--     不参与判定），另建普通索引 idx_wf_instance_tenant_bizkey 支撑按业务键
--     查询。
--   - 修改表结构时：同步更新三个方言脚本，存量库差异补丁落 gflow 仓库
--     scripts/patch/，并重新同步 gflow 仓库的 scripts/engine/ 快照。
-- ============================================================

-- 1. 流程定义表（同一租户内 process_key 按 version 递增，保留多个发布版本）
CREATE TABLE IF NOT EXISTS wf_process
(
    id                VARCHAR(36 CHAR)  PRIMARY KEY,
    process_key       VARCHAR(100 CHAR) NOT NULL,
    name              VARCHAR(200 CHAR) NOT NULL,
    version           INTEGER           NOT NULL,
    category          VARCHAR(100 CHAR),
    description       VARCHAR(500 CHAR),
    definition_json   TEXT              NOT NULL,
    status            VARCHAR(20 CHAR)  NOT NULL DEFAULT 'active', -- active / retired
    publish_time      TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP, -- 版本发布时间
    icon              VARCHAR(200 CHAR) NOT NULL DEFAULT '',
    process_type      VARCHAR(20 CHAR)  NOT NULL DEFAULT 'main',
    /* 审计 */
    tenant_id         VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_by        VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_at        TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by        VARCHAR(64 CHAR),
    updated_at        TIMESTAMP(3) WITH TIME ZONE,
    ext               TEXT              DEFAULT '{}'
);

/* 核心唯一约束：租户 + key + 版本（多租户下各租户可使用相同 process_key） */
CREATE UNIQUE INDEX IF NOT EXISTS uq_process_key_version ON wf_process (tenant_id, process_key, version);

/* 常规检索 */
CREATE INDEX IF NOT EXISTS idx_process_category   ON wf_process (category);
CREATE INDEX IF NOT EXISTS idx_process_status     ON wf_process (status);
CREATE INDEX IF NOT EXISTS idx_process_publish    ON wf_process (publish_time DESC);

/* 注释 */
COMMENT ON TABLE  wf_process IS '流程定义主表';
COMMENT ON COLUMN wf_process.id               IS 'UUID 主键';
COMMENT ON COLUMN wf_process.process_key      IS '流程键（业务唯一标识，租户内唯一）';
COMMENT ON COLUMN wf_process.name             IS '流程名称';
COMMENT ON COLUMN wf_process.version          IS '版本号（从 1 开始递增）';
COMMENT ON COLUMN wf_process.category         IS '分类（可用于权限/报表筛选）';
COMMENT ON COLUMN wf_process.description      IS '流程描述';
COMMENT ON COLUMN wf_process.definition_json  IS '流程定义DSL';
COMMENT ON COLUMN wf_process.status           IS '状态：active=生效，retired=已停用';
COMMENT ON COLUMN wf_process.publish_time     IS '版本发布时间';
COMMENT ON COLUMN wf_process.ext              IS '结构化扩展字段';
COMMENT ON COLUMN wf_process.tenant_id        IS '租户 ID';
COMMENT ON COLUMN wf_process.created_by       IS '创建人';
COMMENT ON COLUMN wf_process.created_at       IS '创建时间';
COMMENT ON COLUMN wf_process.updated_by       IS '更新人';
COMMENT ON COLUMN wf_process.updated_at       IS '更新时间';
COMMENT ON COLUMN wf_process.process_type IS '流程定义类型：main 主流程、sub 子流程';
COMMENT ON COLUMN wf_process.icon IS '流程图标';

-- 2. 运行时流程实例表
CREATE TABLE IF NOT EXISTS wf_instance
(
    id                VARCHAR(36 CHAR) PRIMARY KEY,
    process_id        VARCHAR(64 CHAR)  NOT NULL,
    business_key      VARCHAR(200 CHAR),
    name              VARCHAR(200 CHAR) NOT NULL,
    start_user_id     VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    status            VARCHAR(20 CHAR)  NOT NULL DEFAULT 'active',
    variables         TEXT              DEFAULT '{}',
    current_activity  VARCHAR(100 CHAR),
    priority          INTEGER           NOT NULL DEFAULT 50,
    parent_id         VARCHAR(64 CHAR),

    tenant_id         VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_by        VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_at        TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by        VARCHAR(64 CHAR),
    updated_at        TIMESTAMP(3) WITH TIME ZONE,

    end_reason        VARCHAR(2000 CHAR),           -- 完成/终止原因（包含错误信息）
    duration          BIGINT,                       -- 运行时长（毫秒）
    ended_at          TIMESTAMP(3) WITH TIME ZONE   -- 结束时间
);

-- businessKey 唯一兜底：同租户下 (tenant_id, business_key) 唯一，拦截并发
-- 双发起（先查+插入的竞态窗口）。business_key 为 NULL 的行不参与唯一。
-- 达梦不能建普通复合唯一键：只要不全为 NULL 就参与唯一性判定，business_key
-- 为 NULL 的多行会被误拦。故改写为函数唯一索引，用 CASE 把这类行归一为 NULL：
-- 整键为 NULL 的行不入索引、不参与唯一判定，语义与 PG 版约束等价。
CREATE UNIQUE INDEX IF NOT EXISTS uq_wf_instance_tenant_bizkey ON wf_instance (CASE WHEN business_key IS NULL THEN NULL ELSE tenant_id || '|' || business_key END);

-- 按业务键查询的普通索引：上面的函数唯一索引键是拼接表达式，无法直接命中
-- (tenant_id, business_key) 等值查询，补一条与 PG 版列序一致的复合索引
CREATE INDEX IF NOT EXISTS idx_wf_instance_tenant_bizkey ON wf_instance (tenant_id, business_key);

COMMENT ON TABLE  wf_instance IS '运行时流程实例表';
COMMENT ON COLUMN wf_instance.id                IS '主键UUID';
COMMENT ON COLUMN wf_instance.process_id        IS '流程定义ID';
COMMENT ON COLUMN wf_instance.business_key      IS '业务键,业务系统唯一编号';
COMMENT ON COLUMN wf_instance.name              IS '实例名称';
COMMENT ON COLUMN wf_instance.status            IS '生命周期状态：draft / active / completed / suspended / terminated / cancelled / failed';
COMMENT ON COLUMN wf_instance.variables         IS '流程变量';
COMMENT ON COLUMN wf_instance.current_activity  IS '当前运行到的节点定义ID';
COMMENT ON COLUMN wf_instance.priority          IS '优先级（数值越大越优先）';
COMMENT ON COLUMN wf_instance.parent_id         IS '父流程实例ID（用于子流程）';
COMMENT ON COLUMN wf_instance.tenant_id         IS '租户ID（SaaS 多租户）';
COMMENT ON COLUMN wf_instance.created_by        IS '发起人用户ID';
COMMENT ON COLUMN wf_instance.created_at        IS '实例创建时间';
COMMENT ON COLUMN wf_instance.updated_by        IS '最后更新人';
COMMENT ON COLUMN wf_instance.updated_at        IS '最后更新时间';
COMMENT ON COLUMN wf_instance.end_reason IS '完成/终止原因（包含错误信息）';
COMMENT ON COLUMN wf_instance.start_user_id IS '流程发起人用户ID；系统触发时为空字符串';

/* 运行时表索引：高频查询维度 */
CREATE INDEX IF NOT EXISTS idx_instance_status        ON wf_instance (status);
CREATE INDEX IF NOT EXISTS idx_instance_tenant        ON wf_instance (tenant_id);
CREATE INDEX IF NOT EXISTS idx_instance_biz_key       ON wf_instance (business_key);
CREATE INDEX IF NOT EXISTS idx_instance_parent        ON wf_instance (parent_id);
CREATE INDEX IF NOT EXISTS idx_instance_created_at    ON wf_instance (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_instance_priority      ON wf_instance (priority DESC, created_at ASC); -- 待办/抢单排序
CREATE INDEX IF NOT EXISTS idx_instance_tenant_status ON wf_instance (tenant_id, status, created_at DESC); -- 管理端列表
CREATE INDEX IF NOT EXISTS idx_instance_tenant_starter ON wf_instance (tenant_id, start_user_id); -- 我发起的
CREATE INDEX IF NOT EXISTS idx_instance_process        ON wf_instance (process_id, created_at DESC); -- 流程定义维度的实例列表/统计
CREATE INDEX IF NOT EXISTS idx_instance_tenant_created ON wf_instance (tenant_id, created_at, id, status); -- 列表有序分页/覆盖计数
CREATE INDEX IF NOT EXISTS idx_instance_tenant_starter_created ON wf_instance (tenant_id, start_user_id, created_at, id, status); -- 我的申请有序分页

-- 3. 历史流程实例表
CREATE TABLE IF NOT EXISTS wf_hi_instance
(
    id                VARCHAR(36 CHAR) PRIMARY KEY,
    process_id        VARCHAR(64 CHAR)  NOT NULL,
    business_key      VARCHAR(200 CHAR),
    name              VARCHAR(200 CHAR) NOT NULL,
    start_user_id     VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    status            VARCHAR(20 CHAR)  NOT NULL,
    variables         TEXT              DEFAULT '{}',
    current_activity  VARCHAR(100 CHAR),
    priority          INTEGER           NOT NULL DEFAULT 50,
    parent_id         VARCHAR(64 CHAR),
    tenant_id         VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_by        VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_at        TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by        VARCHAR(64 CHAR),
    updated_at        TIMESTAMP(3) WITH TIME ZONE,

    end_reason        VARCHAR(2000 CHAR),           -- 完成/终止原因（包含错误信息）
    duration          BIGINT,                       -- 运行时长（毫秒）
    ended_at          TIMESTAMP(3) WITH TIME ZONE   -- 结束时间
);

COMMENT ON TABLE  wf_hi_instance IS '历史流程实例表';
COMMENT ON COLUMN wf_hi_instance.id                IS '主键UUID';
COMMENT ON COLUMN wf_hi_instance.process_id        IS '流程定义ID';
COMMENT ON COLUMN wf_hi_instance.business_key      IS '业务键';
COMMENT ON COLUMN wf_hi_instance.name              IS '实例名称';
COMMENT ON COLUMN wf_hi_instance.status            IS '生命周期状态：draft / active / completed / suspended / terminated/cancelled/failed';
COMMENT ON COLUMN wf_hi_instance.variables         IS '流程变量';
COMMENT ON COLUMN wf_hi_instance.current_activity  IS '最后停留节点';
COMMENT ON COLUMN wf_hi_instance.priority          IS '优先级';
COMMENT ON COLUMN wf_hi_instance.parent_id         IS '父流程实例ID';
COMMENT ON COLUMN wf_hi_instance.tenant_id         IS '租户ID';
COMMENT ON COLUMN wf_hi_instance.created_by        IS '发起人';
COMMENT ON COLUMN wf_hi_instance.created_at        IS '实例创建时间';
COMMENT ON COLUMN wf_hi_instance.updated_by        IS '最后更新人';
COMMENT ON COLUMN wf_hi_instance.updated_at        IS '最后更新时间';
COMMENT ON COLUMN wf_hi_instance.end_reason IS '完成/终止原因（包含错误信息）';
COMMENT ON COLUMN wf_hi_instance.duration          IS '运行时长（毫秒）';
COMMENT ON COLUMN wf_hi_instance.ended_at          IS '流程结束时间';
COMMENT ON COLUMN wf_hi_instance.start_user_id IS '流程发起人用户ID；系统触发时为空字符串';

/* 历史表索引：报表/审计/清理 维度 */
CREATE INDEX IF NOT EXISTS idx_hist_instance_tenant    ON wf_hi_instance (tenant_id);
CREATE INDEX IF NOT EXISTS idx_hist_instance_status    ON wf_hi_instance (status);
CREATE INDEX IF NOT EXISTS idx_hist_instance_biz_key   ON wf_hi_instance (business_key);
CREATE INDEX IF NOT EXISTS idx_hist_instance_parent    ON wf_hi_instance (parent_id);
CREATE INDEX IF NOT EXISTS idx_hist_instance_created   ON wf_hi_instance (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_hist_instance_ended     ON wf_hi_instance (ended_at DESC);
CREATE INDEX IF NOT EXISTS idx_hist_instance_duration  ON wf_hi_instance (duration);
CREATE INDEX IF NOT EXISTS idx_hist_inst_tenant_status ON wf_hi_instance (tenant_id, status, created_at DESC); -- 管理端历史列表
CREATE INDEX IF NOT EXISTS idx_hist_inst_tenant_starter ON wf_hi_instance (tenant_id, start_user_id); -- 我发起的(历史)
CREATE INDEX IF NOT EXISTS idx_hist_instance_process    ON wf_hi_instance (process_id, created_at DESC); -- 流程定义维度的历史实例列表
CREATE INDEX IF NOT EXISTS idx_hist_inst_tenant_created ON wf_hi_instance (tenant_id, created_at, id, status); -- 历史列表有序分页/覆盖计数
CREATE INDEX IF NOT EXISTS idx_hist_inst_tenant_starter_created ON wf_hi_instance (tenant_id, start_user_id, created_at, id, status); -- 我的申请历史有序分页

-- 4. 运行时任务表  wf_task  —— 只保留“进行中”需要更新的字段
CREATE TABLE IF NOT EXISTS wf_task
(
    id                  VARCHAR(36 CHAR) PRIMARY KEY,
    process_instance_id VARCHAR(64 CHAR),                -- 独立任务可以为空
    process_id          VARCHAR(64 CHAR)  NOT NULL,
    task_type           VARCHAR(50 CHAR)  NOT NULL DEFAULT 'user_task',
    task_def_key        VARCHAR(100 CHAR) NOT NULL,       -- 节点定义ID
    name                VARCHAR(200 CHAR) NOT NULL,
    description         VARCHAR(1024 CHAR),
    parent_id           VARCHAR(64 CHAR),                 -- 加签父任务
    status              VARCHAR(20 CHAR)  NOT NULL DEFAULT 'created', -- created | assigned | pending | active | delegated | suspended | completed | returned | withdrawn | terminated
    assignee            VARCHAR(64 CHAR),                 -- 当前办理人
    owner               VARCHAR(64 CHAR),                 -- 拥有人（委托前）
    due_date            TIMESTAMP(3) WITH TIME ZONE,      -- 截止时间
    priority            INTEGER NOT NULL DEFAULT 50,
    form_key            VARCHAR(200 CHAR),
    variables           TEXT DEFAULT '{}',                -- 任务级变量（运行时可改）
    claimed_at          TIMESTAMP(3) WITH TIME ZONE,      -- 签收时间（空=未签收）
    sequence_order      INTEGER NOT NULL DEFAULT 0,
    /* 审批相关 */
    approval_type       VARCHAR(20 CHAR)  NOT NULL DEFAULT 'single',
    approval_rule       TEXT DEFAULT '{}',                -- 会签规则 JSON
    /* 委托相关 */
    delegate_from       VARCHAR(64 CHAR),
    delegate_reason     VARCHAR(500 CHAR),
    delegate_time       TIMESTAMP(3) WITH TIME ZONE,

    /* 结束相关字段 */
    ended_at            TIMESTAMP(3) WITH TIME ZONE,      -- 完成时间
    "COMMENT"           VARCHAR(1024 CHAR),               -- 处理意见；保留字须加引号，写大写与其它列在敏感实例上的形态一致
    end_reason          VARCHAR(1000 CHAR),               -- 完成/终止原因
    duration            BIGINT,                           -- 耗时（毫秒）

    /* 审计 */
    tenant_id           VARCHAR(64 CHAR) NOT NULL DEFAULT '',
    created_by          VARCHAR(64 CHAR) NOT NULL DEFAULT '',
    created_at          TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by          VARCHAR(64 CHAR),
    updated_at          TIMESTAMP(3) WITH TIME ZONE
);

/* ------------ 运行时表索引 ------------ */
CREATE INDEX IF NOT EXISTS idx_task_proc_id    ON wf_task (process_instance_id);
CREATE INDEX IF NOT EXISTS idx_task_assignee   ON wf_task (assignee);
CREATE INDEX IF NOT EXISTS idx_task_status     ON wf_task (status);
CREATE INDEX IF NOT EXISTS idx_task_asg_status ON wf_task (tenant_id, assignee, status); -- 待办/已办按办理人
CREATE INDEX IF NOT EXISTS idx_task_due        ON wf_task (due_date);
CREATE INDEX IF NOT EXISTS idx_task_tenant     ON wf_task (tenant_id);
CREATE INDEX IF NOT EXISTS idx_task_priority   ON wf_task (priority DESC, created_at ASC);
-- PG 版此处为部分索引（WHERE parent_id IS NOT NULL）；达梦不支持部分索引，
-- 改为普通复合索引，仅多索引少量 parent_id 为 NULL 的行，检索场景不变
CREATE INDEX IF NOT EXISTS idx_task_parent_sequence ON wf_task (parent_id, sequence_order);
CREATE INDEX IF NOT EXISTS idx_task_proc_def_sequence ON wf_task (process_instance_id, task_def_key, sequence_order);
CREATE INDEX IF NOT EXISTS idx_task_proc_status ON wf_task (process_instance_id, status); -- 卡死实例巡检
CREATE INDEX IF NOT EXISTS idx_task_type_status_due ON wf_task (task_type, status, due_date); -- 超期 delay 任务巡检

/* ------------ 注释 ------------ */
COMMENT ON TABLE wf_task IS '运行时任务表（仅进行中任务）';
COMMENT ON COLUMN wf_task.id                  IS '任务主键UUID';
COMMENT ON COLUMN wf_task.process_instance_id IS '流程实例ID';
COMMENT ON COLUMN wf_task.task_def_key        IS '任务节点ID';
COMMENT ON COLUMN wf_task.task_type           IS '任务类型';
COMMENT ON COLUMN wf_task.parent_id           IS '父任务ID（会签场景）';
COMMENT ON COLUMN wf_task.status              IS '状态：created | assigned | pending | active | delegated | suspended | completed | returned | withdrawn | terminated';
COMMENT ON COLUMN wf_task.assignee            IS '当前办理人';
COMMENT ON COLUMN wf_task.owner               IS '任务拥有人（委托前）';
COMMENT ON COLUMN wf_task.due_date            IS '到期时间';
COMMENT ON COLUMN wf_task.variables           IS '任务变量';
COMMENT ON COLUMN wf_task.claimed_at          IS '签收时间';
COMMENT ON COLUMN wf_task.sequence_order IS '会签序号（用于顺序会签排序，0表示主任务或非会签任务）';
COMMENT ON COLUMN wf_task.ended_at            IS '完成时间';
COMMENT ON COLUMN wf_task.approval_type       IS '审批类型：single、any、all、sequential、vote';
COMMENT ON COLUMN wf_task.approval_rule       IS '会签规则JSON';
COMMENT ON COLUMN wf_task.delegate_from       IS '委托人ID';
COMMENT ON COLUMN wf_task.delegate_time       IS '委托时间';
COMMENT ON COLUMN wf_task.tenant_id           IS '租户ID';
COMMENT ON COLUMN wf_task.created_at          IS '创建时间';
COMMENT ON COLUMN wf_task.updated_at          IS '最后更新时间';

-- 4.1 任务候选人池  wf_task_assignee  —— 存原始角色/部门引用，查询时展开
CREATE TABLE IF NOT EXISTS wf_task_assignee
(
    id          VARCHAR(36 CHAR) PRIMARY KEY,
    task_id     VARCHAR(64 CHAR)  NOT NULL,                 -- 关联 wf_task.id
    entity_type VARCHAR(20 CHAR)  NOT NULL DEFAULT 'role',  -- role | department | person
    entity_id   VARCHAR(64 CHAR)  NOT NULL,                 -- roleId / deptId / userId
    tenant_id   VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    created_at  TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_assignee_task   ON wf_task_assignee (task_id);
CREATE INDEX IF NOT EXISTS idx_assignee_entity ON wf_task_assignee (entity_type, entity_id);
CREATE INDEX IF NOT EXISTS idx_assignee_tenant ON wf_task_assignee (tenant_id);

COMMENT ON TABLE  wf_task_assignee IS '任务候选人池（存原始角色/部门引用，查询时展开）';
COMMENT ON COLUMN wf_task_assignee.id          IS '主键UUID';
COMMENT ON COLUMN wf_task_assignee.task_id     IS '任务实例ID';
COMMENT ON COLUMN wf_task_assignee.entity_type IS '实体类型：role/department/person';
COMMENT ON COLUMN wf_task_assignee.entity_id   IS '实体ID（roleId/deptId/userId）';
COMMENT ON COLUMN wf_task_assignee.tenant_id   IS '租户ID';
COMMENT ON COLUMN wf_task_assignee.created_at  IS '创建时间';

-- 5. 历史任务表  wf_hi_task
CREATE TABLE IF NOT EXISTS wf_hi_task
(
    id                  VARCHAR(36 CHAR) PRIMARY KEY,
    process_instance_id VARCHAR(64 CHAR),
    process_id          VARCHAR(64 CHAR)  NOT NULL,
    task_def_key        VARCHAR(100 CHAR),
    task_type           VARCHAR(50 CHAR)  NOT NULL DEFAULT 'user_task',
    name                VARCHAR(200 CHAR) NOT NULL,
    description         VARCHAR(1024 CHAR),
    parent_id           VARCHAR(64 CHAR),
    status              VARCHAR(20 CHAR)  NOT NULL,
    assignee            VARCHAR(64 CHAR),                  -- 最终办理人
    owner               VARCHAR(64 CHAR),
    due_date            TIMESTAMP(3) WITH TIME ZONE,
    priority            INTEGER NOT NULL DEFAULT 50,
    form_key            VARCHAR(200 CHAR),
    variables           TEXT DEFAULT '{}',                 -- 结束瞬间快照
    claimed_at          TIMESTAMP(3) WITH TIME ZONE,
    sequence_order      INTEGER NOT NULL DEFAULT 0,
    /* 审批/委托快照 */
    approval_type       VARCHAR(20 CHAR)  NOT NULL DEFAULT 'single',
    approval_rule       TEXT DEFAULT '{}',
    delegate_from       VARCHAR(64 CHAR),
    delegate_reason     VARCHAR(500 CHAR),
    delegate_time       TIMESTAMP(3) WITH TIME ZONE,
    /* 结束相关字段 */
    ended_at            TIMESTAMP(3) WITH TIME ZONE,       -- 完成时间
    "COMMENT"           VARCHAR(1024 CHAR),                -- 处理意见；保留字须加引号，写大写与其它列在敏感实例上的形态一致
    end_reason          VARCHAR(1000 CHAR),                -- 完成/终止原因
    duration            BIGINT,                            -- 耗时（毫秒）
    /* 审计 */
    tenant_id           VARCHAR(64 CHAR) NOT NULL DEFAULT '',
    created_by          VARCHAR(64 CHAR) NOT NULL DEFAULT '',
    -- 前一任办理人：流转轨迹行（转办/委派/归还/改派）动作生效前刚持有该任务的人。
    -- 仅轨迹行写入，任务本体归档行保持 NULL；运行表 wf_task 无此列
    prev_assignee       VARCHAR(64 CHAR),
    created_at          TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_by          VARCHAR(64 CHAR),
    updated_at          TIMESTAMP(3) WITH TIME ZONE
);

/* ------------ 历史表索引 ------------ */
CREATE INDEX IF NOT EXISTS idx_hi_task_proc_id    ON wf_hi_task (process_instance_id);
CREATE INDEX IF NOT EXISTS idx_hi_task_assignee   ON wf_hi_task (assignee);
CREATE INDEX IF NOT EXISTS idx_hi_task_status     ON wf_hi_task (status);
CREATE INDEX IF NOT EXISTS idx_hi_task_asg_status ON wf_hi_task (tenant_id, assignee, status); -- 已办按办理人
CREATE INDEX IF NOT EXISTS idx_hi_task_completed  ON wf_hi_task (ended_at DESC);
CREATE INDEX IF NOT EXISTS idx_hi_task_tenant     ON wf_hi_task (tenant_id);
CREATE INDEX IF NOT EXISTS idx_hi_task_duration   ON wf_hi_task (duration);
CREATE INDEX IF NOT EXISTS idx_hi_task_tenant_created ON wf_hi_task (tenant_id, created_at, id, status); -- 流程统计按创建窗口分片扫描
-- 个人已办/抄送列表与个人审批统计：按办理人+状态+完成时间过滤，尾部列覆盖
-- 游标 tie-break、按实例去重与抄送过滤
CREATE INDEX IF NOT EXISTS idx_hi_task_asg_ended ON wf_hi_task (tenant_id, assignee, status, ended_at, id, process_instance_id, approval_type);
-- 流转动作轨迹行（转办/委派/归还/改派）按类型+操作人检索：已办列表的转办人
-- 分支与详情可见性判定经此索引命中，轨迹行占比极小、选择性高
CREATE INDEX IF NOT EXISTS idx_hi_task_trace      ON wf_hi_task (task_type, created_by);
-- 流转轨迹行按类型+前一任办理人检索：已办列表第三分支与改派后原受理人的详情
-- 可见性经此索引命中（未签收改派行为 NULL，不参与该检索）
CREATE INDEX IF NOT EXISTS idx_hi_task_trace_prev ON wf_hi_task (task_type, prev_assignee);

/* ------------ 注释 ------------ */
COMMENT ON TABLE wf_hi_task IS '历史任务实例表（已结束）';
COMMENT ON COLUMN wf_hi_task.id                  IS '任务主键UUID';
COMMENT ON COLUMN wf_hi_task.process_instance_id IS '流程实例ID';
COMMENT ON COLUMN wf_hi_task.process_id IS '流程定义ID';
COMMENT ON COLUMN wf_hi_task.name IS '任务名称';
COMMENT ON COLUMN wf_hi_task.task_def_key        IS '任务节点ID';
COMMENT ON COLUMN wf_hi_task.task_type           IS '任务类型';
COMMENT ON COLUMN wf_hi_task.parent_id           IS '父任务ID（会签场景）';
COMMENT ON COLUMN wf_hi_task.status              IS '状态：created | assigned | pending | active | delegated | suspended | completed | returned | withdrawn | terminated';
COMMENT ON COLUMN wf_hi_task.assignee            IS '办理人';
COMMENT ON COLUMN wf_hi_task.owner               IS '任务拥有人（委托前）';
COMMENT ON COLUMN wf_hi_task.due_date            IS '到期时间';
COMMENT ON COLUMN wf_hi_task.form_key            IS '表单Key';
COMMENT ON COLUMN wf_hi_task.variables           IS '任务变量（结束瞬间快照）';
COMMENT ON COLUMN wf_hi_task.claimed_at          IS '签收时间';
COMMENT ON COLUMN wf_hi_task.sequence_order IS '会签序号（用于顺序会签排序，0表示主任务或非会签任务）';
COMMENT ON COLUMN wf_hi_task.approval_type       IS '审批类型：single、any、all、sequential、vote';
COMMENT ON COLUMN wf_hi_task.approval_rule       IS '会签规则JSON';
COMMENT ON COLUMN wf_hi_task.delegate_from       IS '委托人ID';
COMMENT ON COLUMN wf_hi_task.delegate_time       IS '委托时间';
COMMENT ON COLUMN wf_hi_task.ended_at            IS '完成时间';
COMMENT ON COLUMN wf_hi_task."COMMENT"          IS '处理意见';
COMMENT ON COLUMN wf_hi_task.end_reason          IS '完成/终止原因';
COMMENT ON COLUMN wf_hi_task.duration            IS '任务耗时（毫秒）';
COMMENT ON COLUMN wf_hi_task.tenant_id           IS '租户ID';
COMMENT ON COLUMN wf_hi_task.created_at          IS '创建时间';
COMMENT ON COLUMN wf_hi_task.updated_at          IS '最后更新时间';

-- 6. 任务审批意见表  wf_task_comment
CREATE TABLE IF NOT EXISTS wf_task_comment
(
    id                  VARCHAR(36 CHAR) PRIMARY KEY,
    task_id             VARCHAR(64 CHAR)  NOT NULL,               -- 关联 wf_task.id（任务归档后仍可评论/查询）
    process_instance_id VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    tenant_id           VARCHAR(64 CHAR)  NOT NULL DEFAULT '',
    user_id             VARCHAR(64 CHAR)  NOT NULL,               -- 评论人ID
    user_name           VARCHAR(100 CHAR) NOT NULL DEFAULT '',    -- 评论人姓名（冗余，避免联表）
    content             TEXT NOT NULL,
    attachments         TEXT,                                     -- 伴生附件引用 JSON 数组 [{filename,path,size}]，NULL=无附件
    created_at          TIMESTAMP(3) WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_comment_task   ON wf_task_comment (task_id);
CREATE INDEX IF NOT EXISTS idx_comment_tenant ON wf_task_comment (tenant_id);

COMMENT ON TABLE  wf_task_comment IS '任务审批意见（任务归档后仍可读写）';
COMMENT ON COLUMN wf_task_comment.task_id IS '任务实例ID';
COMMENT ON COLUMN wf_task_comment.process_instance_id IS '流程实例ID';
COMMENT ON COLUMN wf_task_comment.tenant_id IS '租户ID';
COMMENT ON COLUMN wf_task_comment.user_id IS '评论人ID';
COMMENT ON COLUMN wf_task_comment.user_name IS '评论人姓名';
COMMENT ON COLUMN wf_task_comment.content IS '评论内容';
COMMENT ON COLUMN wf_task_comment.attachments IS '伴生附件引用 JSON 数组 [{filename,path,size}]，NULL=无附件';
COMMENT ON COLUMN wf_task_comment.created_at IS '创建时间';
