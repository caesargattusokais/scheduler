# scheduler

分布式任务调度器 v1 — 核心调度 + Sharding + Workflow(DAG)+ Web 控制台。

多模块 Maven 工程 + React/TypeScript/Vite 前端。

## 模块

| 模块 | 职责 |
|------|------|
| `scheduler-core` | 领域模型、状态机、幂等键、leader 选举接口 |
| `scheduler-persistence` | JDBC 仓储 + Flyway 迁移（PostgreSQL） |
| `scheduler-server` | Spring Boot 控制面：REST API、DAG Engine、调度触发、对账、Prometheus 指标；不执行业务 handler（仅按存活worker注册表校验 handlerRef） |
| `scheduler-worker` | 独立执行 worker：共享 DB 心跳注册 + 原子认领散片运行 handler |
| `web` | 控制台前端（React + TS + Vite，vite 代理到后端） |

技术栈：Java 17、Spring Boot 3.2.5、PostgreSQL 16、Micrometer/Prometheus、React 19、Vite 6。

## 运行

### 后端（端口 `8080`）

```bash
mvn spring-boot:run -pl scheduler-server
```

配置（可经环境变量覆盖）：

| 环境变量 | 默认 | 说明 |
|----------|------|------|
| `DB_URL` | `jdbc:postgresql://localhost:5432/scheduler` | JDBC 连接串 |
| `DB_USER` / `DB_PASSWORD` | `scheduler` / `scheduler` | 数据库账号 |
| `SCHEDULER_WORKER_ID` | 空 | 节点 workerId；空则用 hostname 派生 |
| `SCHEDULER_LOOP_SCAN_DELAY_MS` | `5000` | 引擎扫描周期 |
| `SCHEDULER_WORKER_STALE_AFTER_SECONDS` | `30` | owner worker 心跳失联判定窗口(活性优先接管)。**有 worker 在心跳时有效上限 60s**：worker 侧自清把 `last_seen` 早于 60s 的行删除，而回收判据把「行缺失」视为死亡，故调至 >60s 不再延长回收窗；全体 worker 停止心跳后无人清理，窗口按配置值生效 |
| `SCHEDULER_RECONCILE_DELAY_MS` | `15000` | 对账回收/终态汇聚周期 |

Flyway 自动迁移 schema。多节点实例共享同一数据库，经 advisory lock 选主协调。

### 独立执行 worker（`scheduler-worker`）

执行端与调度控制面分离：worker 是一个**数据库驱动**进程，通过**共享 DB 心跳行**上报活性作为主要存活来源，
并额外暴露 `GET http://localhost:8081/actuator/health`（`spring-boot-starter-web` + actuator）作为 HTTP
可探测健康端点，随 actuator 一起提供 `health,info,prometheus` 指标。启停内存、调度、重试逻辑自 M6 起由
worker 进程独立承载；worker 经 `execution_shard` 的原子认领与 server 共享同一张执行表，多 worker 可并行
分摊同一任务的散片。

- 启动前需先由 server（Flyway V1–V8）建好 schema；worker 侧 `spring.flyway.enabled=false`，不迁移建表。
- 活性契约 = DB `worker` 表的一行 `ALIVE`，且 `(now() - last_seen)` 随 10s 心跳保持为个位数秒（主要存活来源）；`/actuator/health` 的 HTTP 健康为额外可探测手段。
- `server.port: 8081` 为真实监听端口：`GET /actuator/health` 返回 `{"status":"UP"}`，默认不暴露 DB 依赖探针。

```bash
cd scheduler-worker
# 与 server 同款：生成含测试依赖的 classpath（供本地类路径启动）
mvn -q -o dependency:build-classpath -Dmdep.outputFile=cp-test.txt -DincludeScope=test
# 主类 == dev.scheduler.worker.WorkerApplication；DB 变量与 server 一致
DB_URL=jdbc:postgresql://localhost:5433/scheduler \
DB_USER=scheduler DB_PASSWORD=scheduler \
java -cp "target/classes;$(cat cp-test.txt)" dev.scheduler.worker.WorkerApplication
```

worker 配置（环境变量）：

| 环境变量 | 默认 | 说明 |
|----------|------|------|
| `DB_URL` / `DB_USER` / `DB_PASSWORD` | `scheduler` 库同上 | 共享数据库连接 |
| `SCHEDULER_WORKER_ID` | 空 | node workerId；空则生成 `worker@<hostname>:<pid>`（同机多 worker 自动唯一，跨重启 PID 复用可接续在途租约） |
| `SCHEDULER_LOOP_WORK_DELAY_MS` | `100` | 认领散片循环节流（`scheduler.loop.work-delay-ms`） |
| `SCHEDULER_LEASE_SECONDS` | `60` | 运行分片在线续租目标(健康 worker 续租周期保住) |
| `SCHEDULER_LEASE_RENEW_SECONDS` | `15` | worker 续租检查周期 |

启动即注册一行 `worker`，随后按 `heartbeat.interval-ms`（默认 10s）周期心跳；每次心跳 upsert 覆盖该行 `last_seen`，即存活证据。

- 多 worker 分摊：想增并行度，再多起 worker 进程指向同一 `scheduler` 库即可；散片经 `execution_shard` 原子认领分摊到各 worker，互不重复（执行详情每个 shard 的 `workerId` 可见归属）。
- workerId 默认 `worker@<hostname>:<pid>`（同机多 worker 自动唯一）；固定身份用 `SCHEDULER_WORKER_ID` 覆盖（如 `worker-b`）。
- 第二个真实 handler：`echo`（ref `echo`）。验证「不改控制面/前端加任务类型」——只需 worker 注册即在前端建任务下拉框出现。`echo` 的执行归属写在 `execution_shard.result_payload`：`{"echoed","workerId","shardIndex","at"}`。

示例：起 server(:8080) + 两个 worker(:8081、:8082) 后，建 `echo` 任务 `shardCount=3` 并触发 → 3 个 shard 由两个 worker 分别认领执行、全 SUCCESS。

### 前端（端口 `5173`）

```bash
cd web && npm install && npm run build   # 构建
cd web && npm run dev                     # 开发，/api 与 /actuator 代理到 :8080
```

## Web 控制台路由

| 路由 | 页面 | 说明 |
|------|------|------|
| `/tasks` | 任务列表 | 任务 CRUD、编辑、暂停/恢复、手动触发、重跑；5s 轮询 |
| `/executions` | 执行列表 | 按 任务/状态/时间窗 过滤 + 分页；查看执行明细；取消执行 |
| `/dlq` | 死信队列 | 列出 `dead_letter` shard；单条 requeue 回队 |
| `/reconcile` | 对账 | 待回收积压明细 + 最近决策流水（append-only reconcile_decision） |
| `/dags` | 工作流 (DAG) | 工作流列表（启停/分页）+ 新建工作流可视化构建器（添加步骤、每步勾选上游）+ run 批次/详情 + 单节点重跑、终止批次；5s 轮询 |
| `/metrics` | 指标面板 | 15 张指标卡 + 内联 SVG sparkline + 执行 SLO 快照；5s 轮询 |

## REST API

统一前缀 `/api/v1`。错误统一走 `ApiExceptionHandler`：4xx 业务错误（含 404 不存在、409 并发/非法状态）、5xx 服务端异常。

**列表统一分页包裹**：所有列表端点返回 `Page<T> = { items: T[], total, offset, limit }`（`items` 当前页，`total` 为过滤后全量计数，前端用它渲染页数与计数器）。query 参数 `limit`（默认 100，钳制 1–500）、`offset`（默认 0）对下列所有列表端点通用。

### Tasks

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/tasks` | 列出任务；query：`name`（子串，不区分大小写）、`paused`（`true`/`false`） |
| `GET` | `/api/v1/tasks/{id}` | 单个任务 |
| `POST` | `/api/v1/tasks` | 创建任务 |
| `PUT` | `/api/v1/tasks/{id}` | 更新任务 |
| `POST` | `/api/v1/tasks/{id}/pause` | 暂停（不扫入新调度） |
| `POST` | `/api/v1/tasks/{id}/resume` | 恢复 |
| `POST` | `/api/v1/tasks/{id}/trigger` | 手动触发一次 → `200 Execution` |
| `DELETE` | `/api/v1/tasks/{id}` | 物理删除任务：仅当无任何 `execution` 且未被任何 DAG 节点/运行引用（否则 `409` 说明阻塞项）；不存在 → `404`；成功 → `204`。有历史执行/被 DAG 引用的任务不可删 |

任务字段：`name`、`kind`、`handlerRef`、`cron`、`shardCount`、`timeoutSeconds`、`maxRetries`、`backoffMs`、`retryableFailurePattern`、`maxActiveConcurrent`、`enabled`、`paused`。

### Executions

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/executions` | 执行列表（`Page<Execution>`）；query：`taskId`、`status`、`from`、`to`（ISO-8601 带偏移） |
| `GET` | `/api/v1/executions/{id}` | 执行明细（含 shards、`rerunOf`） |
| `POST` | `/api/v1/executions/{id}/rerun` | **M6.5 真重跑**：引用某一轮终态执行（SUCCESS/FAILED/CANCELED/ORPHANED），复制其 `args` 新建一轮并溯源（`rerunOf`=源轮 id）→ `201 Execution`；源轮非终态 → `409`；不存在 → `404`。同一源轮可多次重跑，每次独立一轮（键 `rerun:<srcId>:<uuid>`）。 |
| `POST` | `/api/v1/executions/{id}/cancel` | 取消执行 → `200 Execution` |
| `GET` | `/api/v1/executions/dlq` | 死信 shard 列表（`Page<DlqRow>`，行含 `taskName`/`handlerRef` 与 `failureDetail` 最近一次失败日志）；query：`taskId` |
| `POST` | `/api/v1/executions/shards/{shardId}/requeue` | 死信出队重跑 → `200 Shard` |

### Reconcile（对账，E3 对账行为可观测化）

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/reconcile/backlog` | 当前待回收积压明细（`Page<ReclaimableShard>`：`id/executionId/taskId/workerId/attempt/ageSeconds`）；query：`taskId` |
| `GET` | `/api/v1/reconcile/activity` | 最近决策流水（`Page<ReconcileDecision>`，`reconcile_decision` 按 `created_at DESC, id DESC` 倒序） |

### Dags（工作流，M5.3）

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/dags` | 列出 DAG（`Page<Dag>`）；query：`name`（子串） |
| `GET` | `/api/v1/dags/{id}` | DAG 详情（含 nodes + edges） |
| `POST` | `/api/v1/dags` | 创建 DAG |
| `POST` | `/api/v1/dags/{id}/pause` / `.../resume` | 暂停 / 恢复 |
| `POST` | `/api/v1/dags/{id}/trigger` | 触发一次批次 → `200 DagRun` |
| `GET` | `/api/v1/dags/runs` | 批次列表（`Page<DagRun>`）；query：`dagId`、`status` |
| `GET` | `/api/v1/dags/runs/{runId}` | run 详情（节点 + 各节点 shard） |
| `POST` | `/api/v1/dags/runs/{runId}/cancel` | 终止批次 → `200 RunDetail` |
| `POST` | `/api/v1/dags/runs/{runId}/nodes/{nodeId}/rerun` | **单节点重跑**：终态节点回 RUNNING 并重开批次（同事务置 run 为 PENDING）；非终态/竞态 → `409`；不存在 → `404`。→ `200 DagRunNode` |

> DAG 单节点重跑复用 RUNNING 状态机；每轮重跑生成新的 execution。终态→RUNNING 属 operator 回绕，经显式 CAS 保护；outcome 追加式幂等。

## 指标（Prometheus）

后端暴露 `/actuator/prometheus`（`management.endpoints.web.exposure.include: health,info,prometheus`）。控制台 `/metrics` 页聚合为 15 张 gauge 卡（另有执行 SLO 快照卡，取自 `/api/v1/metrics/executions`，非 Prometheus）。除表末两行外**均为全局懒查询 gauge**（scrape 时实读 DB，不带任何标签）：新建任务/DAG 无需重启即计入。

| 指标 | 含义 |
|------|------|
| `scheduler_active_runs` | 活跃分片数：所有 `RUNNING` 且租约有效（`lease_until > now()`）的 `execution_shard` |
| `scheduler_due_queue_max_age_seconds` | DUE 队列最深队龄（秒）：最老 DUE 分片自入队（`shard.queued_at`）至今，重试/重排后从重新入队起算 |
| `scheduler_dag_runs_active` | 活跃 DAG 批次数：全部 `PENDING` 的 `dag_run` |
| `scheduler_dlq_depth` | 死信队列深度：`FAILED AND dead_letter` 的 shard 数 |
| `scheduler_worker_active` | 存活 worker 数：`worker` 表 `last_seen` 距今 ≤30s 且 `ALIVE` 的进程数（读心跳表，非选主锁） |
| `scheduler_execution_completed_1h` | 近 1h 完成执行数 |
| `scheduler_execution_failed_1h` | 近 1h 失败执行数 |
| `scheduler_execution_failure_rate_1h` | 近 1h 失败率 = 失败 /(完成+失败)，无样本 → 0 |
| `scheduler_execution_latency_p95_ms` | 近 24h 完成延迟 p95（毫秒） |
| `scheduler_reconcile_timeout_reclaimed_1h` | 近 1h 超时回收计数 |
| `scheduler_reconcile_orphan_reclaimed_1h` | 近 1h 孤儿回收计数 |
| `scheduler_reconcile_aggregated_1h` | 近 1h 父级汇聚计数 |
| `scheduler_reconcile_near_miss_1h` | 近 1h CAS 失手/near-miss 计数 |
| `scheduler_reconcile_backlog` | 当前待回收积压分片数(属主已死且仍 RUNNING) |
| `scheduler_reconcile_backlog_max_age_seconds` | 最老待回收分片的积压龄(秒) |
| `scheduler_reconcile_scan_duration` | **Timer（进程内）**：`Reconciler.scanOnce()` 耗时分布，非 DB gauge |
| `scheduler_reconcile_scan_failures_total` | **Counter（进程内）**：`scanOnce()` 抛异常次数（`ConfigurableLoop` 兜底不杀线程），非 DB gauge |

## 开发方式

设计契约见 `docs/superpowers/specs/`（逐里程碑），实现计划见 `docs/superpowers/plans/`。每个里程碑经独立特性分支 + 逐任务实现/审查 + whole-branch 复审合并入 `main`。