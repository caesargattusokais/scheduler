# 六项边界风险深挖:可达性、后果分层与修复建议

> **性质**:静态分析归档,非设计变更。承接 `concurrency-cas-review.md` §3 的诚实清单,对每项做源码级下钻。
> **基准**:`fix/e3-review-round2-tasks` 分支(2026-12-02),复审收尾提交之后。
> **方法**:每项固定回答四个问题——**根因机制 / 可达性(什么条件才触发) / 后果分层 / 是否有兜底**,最后给修复建议与严重度重估。
> **纪律**:行号一律来自当前源码;凡"设计内取舍"明确标注,不计为缺陷;凡代码不可达的路径如实说明。

---

## 0. 结论速览(严重度重估)

| # | 风险 | 原评级 | 重估 | 一句话结论 |
|---|------|--------|------|------------|
| 1 | 失锁永久降级 | 运维级 | **运维级(上调关注度)** | 不是"全站停摆",是**控制面停摆、执行面继续**;真正的缺口是 **leader 状态没有可观测出口**,运维无法从探针发现 |
| 2 | `findCandidate` 快照漂移 | 低 | 低(维持) | 确认无害;真正值得记的是分片数 < worker 数时"摊开退化为争抢",属吞吐而非正确性 |
| 3 | 空归属 RUNNING 行 | 低 | 低(但影响大) | **正常代码路径造不出来**(claim 必带 worker_id);只能由人工改库/旧数据产生,一旦产生父永久卡死且无告警 |
| 4 | `fireQuietly` 不可达 | 信息级 | 信息级(维持) | 确认生产路径无可捕获异常源;保留包裹是零成本防御,但**不得计入修复成果** |
| 5 | 60s 有效上限条件化 | 低 | **低-中 → 已修复** | 原精确表述 `min(stale, 60s)` 已过期:worker 自清阈值改为 `max(60, 2×stale)` 后,调大配置窗真正生效;见 §5 末「修复状态」 |
| 6 | `ON CONFLICT` 不改父字段 | 低 | 低(维持) | 唯一可触达场景是"事件重放 + 期间改分片数",沿用旧值正是幂等语义,非缺陷 |

---

## 1. 失锁永久降级 — 控制面停摆,不是全站停摆

### 根因机制
`AdvisoryLockLeaderElection.java`:
- `:40-44` 专属连接上 `pg_try_advisory_lock(LOCK_KEY)`,会话级锁。
- `:72-84` `probeLock()` 每 2s 在同一连接复检:同会话再次 `pg_try_advisory_lock` 幂等返回 true;锁被别的会话抢走返回 false;连接死亡抛 `SQLException`。两条路径都进 `degrade()`。
- `:86-91` `degrade()` 只做两件事:`leader=false` + `heartbeat.shutdownNow()`。**不重夺、不自愈、不发通知**。
- `:73` 用局部引用读 `lockConnection`,避免与 `close()` 并发时 NPE——这个细节是对的。

### 可达性
非常容易触发。任何让持锁连接中断的事件都算:DB 重启、空闲踢线、网络抖动、防火墙断链。
测试 `AdvisoryLockLeaderElectionTest.java:48-70` 直接关闭底层 `Connection`,100ms 心跳下稳定降级。

### 后果分层(**关键纠正**)
原清单写"停摆全部 server 循环"——不准确。核实结果:
- **worker 侧完全没有 leader 概念**(`scheduler-worker/src/main` 中 `isLeader`/`LeaderElection` 零引用)。已在途的分片继续被 worker claim、续租、执行、写回。
- leader 门控只在 server 控制面,共 8 处:
  - `TriggerEngine.java:44`、`EventEngine.java:39`、`DagEngine.java:59`
  - `ReconcileLoop`(`Beans.java:542`)、`AuditRetentionLoop`(`:560`)、`NotificationLoop`(`:611`)、`DlqReplayLoop`(`:630`)、`AlertLoop`(`:654`)

所以准确后果是:
1. **不再产生新执行**:cron / interval / 事件 / DAG 触发全部停摆。
2. **僵死分片永不回收**:`ReconcileLoop` 停 → 孤儿 RUNNING 无人 `reclaim` → 其父 execution 永远等不到全兄弟终态(`Reconciler.java:123`),父永久停在 DUE。**这是最重的二阶后果**,原清单没点出。
3. **观测面停摆**:告警、通知派发、DLQ 重放、审计归档全部停。
4. **存量 DUE 分片仍会被 worker 跑完**——所以故障初期系统看起来"还在动",掩盖了控制面已死。

### 兜底与可观测性缺口
- 唯一恢复路径:**重启 JVM**(重新走构造器抢锁)。多节点下,若另一节点已持锁,重启的原 leader 只会变 follower。
- **未发现任何自定义 `HealthIndicator` 或 leader 状态指标**。`application.yml` 只暴露 `health,info,prometheus`,`web/` 与 `actuator` 目录下无 leader 相关代码。运维只能靠日志里的 `log.warn("leader lock lost ...")`(`AdvisoryLockLeaderElection.java:89`)发现降级,探针仍是 UP。
- 这比"需人工重启"更值得关注:**故障发生时监控系统不会报警**。

### 修复建议(按侵入性排序)
1. **最小改动、强烈建议**:加一个 `HealthIndicator`(或 Gauge 指标)暴露 `leader.isLeader()`,降级时置 DOWN。让已有探针/告警能发现,不改变降级语义。
2. **可选**:`degrade()` 后主动退出进程(或让健康检查触发编排层重启),加速恢复。需与编排层配合,顺序上应**先有探针再谈自愈**。
3. **不要做**:改回重夺。重夺在"旧连接尚在、新连接已抢到"的窗口会产生双主,违背 I1/I3。终局降级是正确的正确性取舍。

---

## 2. `findCandidate` 快照漂移 — 确认无害,真正的问题是摊开退化

### 根因机制
`JdbcShardRepository.java:150-167`:
- `:155-159` 一条 SQL 数 `total`(DUE 且 `next_retry_at` 到期)。
- `:162-166` 另一条 SQL 用 `ORDER BY s.id LIMIT 1 OFFSET ?`,offset = `workerId.hashCode() & 0x7fffffff` 再 `% total`(`:154,161`)。
- 两条 SQL **不在同一事务/快照**内,中间有其他 worker claim 时集合收窄。

### 可达性与后果
- 越界 → `query` 返回空 → `Optional.empty()` → 本拍不认领,下拍重算 `total` 再试。`WorkLoop` 是周期 tick,所以自愈。注释 `:153` 已明确记录这一点。
- **不违反 I1**:候选读出后必经 `claim` 的 `status='DUE'` CAS + `FOR UPDATE` 行锁(`:188`),陈旧候选只会 CAS 失手让位。

### 深挖发现(值得补记,但不算缺陷)
"按 workerId 哈希摊开"是**尽力而为**,不是保证:
- 当 `total` 远大于 worker 数时,不同 worker 的 offset 大概率不同 → 认领不同分片,摊开有效。
- 当 `total` 小(如 1-2 个 DUE 片)而 worker 多时,多个 worker 会 hash 到同一 offset,都看中同一片 → 只有 1 个 CAS 成功,其余失手等下拍。退化为争抢,吞吐下降但正确性无损。
- `findCandidate` 只按 `status='DUE'` + `next_retry_at` 过滤,**不看 `lease_until`**——被回收后放回 DUE 的分片立即可见,符合预期。

### 建议
维持现状。若要优化摊开,可让 offset 每拍叠加 tick 序号做轮转,但这属于性能调优,不在正确性范畴。

---

## 3. 空归属 RUNNING 行 — 代码路径造不出来,但一旦出现无兜底

### 根因机制
`findExpiredRunning`(`JdbcShardRepository.java:245`)和 `findOverRuntime`(`:259`)都带 `s.worker_id IS NOT NULL`,注释 `:259` 称"已认领才算运行(未认领异常行不参与超时)"。

### 可达性核实(逐条排除)
- 全代码唯一把分片写成 `RUNNING` 的路径是 `claim`(`:178`),它**必然同时设置 `worker_id=?`**(参数来自调用者,非 null)。
- `markStatus`(`:370`)与 `markStatusOwned`(`:395`)都写 `worker_id=COALESCE(?, worker_id)`——传 null 时保留原值,**不会置空**。
- 状态机 `ExecutionTransitions.java:8` 中 `DUE→RUNNING` 是唯一入口,不存在别的迁移路径。
- schema `V3__sharding.sql:7` `worker_id TEXT` 可空、无 CHECK 约束——DB 层不兜底。

结论:**正常代码路径不可能产生 `RUNNING + worker_id IS NULL`**。产生途径只剩人工改库、旧版本遗留数据、或未来代码引入。

### 后果(假设真的出现)
- 不被活性回收、不被超时回收(两个查询都过滤掉它)。
- `countActive`(`:198-211`)也不计它,所以不占 `maxConcurrent` 配额——不会堵别人。
- 但父汇聚要求**所有兄弟终态**(`Reconciler.java:123`)→ 这一行永远非终态 → 父 execution 永久停在 DUE,且**无巡检、无告警**。

### 建议
低优先级防御纵深:增加一条周期巡检,找出 `status='RUNNING' AND worker_id IS NULL AND started_at < now()-X` 的行并走 `reclaim`。由于空归属意味着没有 worker 持有,回收不会产生双跑,安全性可控。当前不必改。

---

## 4. `fireQuietly` 不可达 — 确认,且测试与生产语义错位

### 根因机制
`Reconciler.java:88-94` 的 `fireQuietly` 捕获 `RuntimeException`。核实完整调用链:
- `fireQuietly` 的 3 处调用(`:68`、`:147`、`:151`)传入的 Runnable 都只调 `NotificationFirer` 的 3 个方法。
- `NotificationFirer.java:27-61` 三个方法全部只调 `hub.fire(...)`。
- `NotificationHub.java:29-38` 的 `fire` 内部 `try { json.writeValueAsString; notifications.enqueue } catch (Exception e) { log.warn }`,**吞掉所有 Exception**。

所以生产路径下 `fireQuietly` 没有可捕获的异常源(`Error` 如 OOM 不在 `RuntimeException` 范围内,也抓不到)。

### 复审原文的定性是对的
`2026-10-19-scheduler-e3-review-findings.md:26` 明确:"不得把'修复了点火中止扫描的 bug'作为已修缺陷对外表述"。测试(`ReconcilerTest.java:643` 附近 `firerThrows_onDeadLetter_everySiblingStillFires`)用 mock 抛异常证明包裹有效,但 mock 抛是**生产当前无法产生的场景**。

### 深挖发现
真正的问题不是"代码不可达",而是**测试验证的性质与生产语义错位**:测试证明的是"如果 firer 抛异常,循环仍继续"——这个性质对当前生产既无害也无功。它的价值只在**未来接缝被替换**(如 `NotificationFirer` 引入会抛的直发 HTTP 通道)时才兑现。

### 建议
保留包裹(零成本、未来接缝防护),但:
- 不将其计入任何"已修复缺陷"的表述。
- 若追求测试诚实,可在测试注释里标注"mock-throw 是假设性场景,验证防御接缝而非当前 bug"。

---

## 5. 60s 有效上限 — 准确公式是 `min(staleAfter, 60s)`

> **修复状态(2026-12-02)**:本节分析的是修复前的行为,作为历史根因保留。
> 落地提交 `fix/leader-health-and-liveness-cap` 分支:worker 自清阈值已改为 `max(60s, 2×staleAfterSeconds)`,
> `WorkerRegistrar` 注入 `scheduler.worker.stale-after-seconds`(与 server 5 处读者同源,默认值同为 30),
> 并新增 `WorkerLivenessWindowWiringTest` 钉住键名同源 + 阈值放大。**调大配置窗不再被静默压回 60s**。
> README / CLAUDE.md 的 60s 封顶表述已同步移除。

### 根因机制
`WorkerRegistrar.java:23-32`:
- `:25` 每拍心跳 `upsertHeartbeat(..., now, "ALIVE")`。
- `:31` 硬编码 `repo.purgeStale(now.minusSeconds(60))` → `JdbcWorkerRepository.java:69` `DELETE FROM worker WHERE last_seen < ?`。
- 读侧判活 `findExpiredRunning` 把"worker 行缺失"视为死亡(`NOT EXISTS`,`:246-249`)。

### 精确化推理(比复审原文更准)
这里有两个窗口在博弈:
- **判死窗口 = 配置的 `staleAfter`**(默认 30s):worker 停跳超过它,`last_seen >= now()-stale` 失效 → `NOT EXISTS` 命中 → 分片可回收。
- **行删除窗口 = 硬编码 60s**:有存活 worker 心跳时,其 `purgeStale` 删掉 60s 未更新的行 → `NOT EXISTS` 命中 → 分片同样可回收。

两条都能触发回收,取先到者,所以:
```
实际判死窗口 = min(配置的 staleAfter, 60s)   [前提:至少有一个 worker 仍心跳]
若全体 worker 停跳 → 无人执行 purgeStale → 窗口 = 配置的 staleAfter
```
- 默认 `staleAfter=30`:窗口就是 30s,60s 自清根本不咬合(只是清理垃圾行)。README 那句"上限 60s"在默认情况下**不产生任何效果**。
- 调大到 `staleAfter=600`:30→60s 区间仍判活,60s 后行被删 → 窗口被**静默压回 60s**。运维以为拿到 600s 容错,实际只有 60s。

### 后果
配置值与行为沉默不符。调大 `stale-after-seconds` 不报错、不警告,但预期容错不兑现。复审 Task 3 已在 README 加了"有 worker 在心跳时"限定,但**代码层面仍无提示**。

### 建议
按侵入性排序:
1. **最小改动**:`purgeStale` 阈值改为 `max(60s, 2×staleAfter)`,让清理阈值随配置放大,消除沉默压制。需要把 `staleAfterSeconds` 注入 `WorkerRegistrar`。
2. **更干净**:干脆不删行,只靠 `status/last_seen` 判活——行是审计资产,删除必要性存疑。代价是 `worker` 表膨胀,需评估。
3. 至少在启动时 log 一句:当 `staleAfter > 60` 且清理阈值未同步时,警告"实际窗口被 60s 自清压制"。

无论选哪条,都要先更新 `LivenessWindowWiringTest` 的断言——该测试目前钉住了 5 处 `@Value` 读者同源,若新增第 6 处(worker 侧)应一并纳入。

---

## 6. `ON CONFLICT` 不改父字段 — 唯一可触达场景是幂等语义本身

### 根因机制
`JdbcShardRepository.java:64-84`:
- `:69` `DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key`——自赋值 no-op,只为了 `RETURNING id` 总能拿到既有行。
- `:72-80` `existing==0` 才插 shard。父行的 `shardCount/args/rerun_of` 在冲突时全部沿用首次值。

### 调用链核实
| 触发源 | key | args | shardCount |
|--------|-----|------|------------|
| cron / interval (`TriggerEngine.java:68-80`) | `forTrigger(taskId, epochMs)` | null | 当前 `task.shardCount()` |
| 事件 (`EventEngine.java:59-60`) | `forEvent(dedupeKey)` | null | 当前 `task.shardCount()` |
| 手动重跑 (`ExecutionController.java:118-123`) | `forTaskRerun(srcId, suffix)` | `source.args()` | `source.shardCount()` |

### 可达性分析
- **cron/interval**:key 含触发时刻 epochMs。同一时刻同一 task 的 `shardCount` 是同一个值,除非在两次扫描的极短间隔内改了任务配置——实际上不可能。
- **手动重跑**:带 requestToken 时重放,但 `source` 是固定 execution,args/shardCount 不变。不带 token 时每次新 UUID,不冲突。
- **事件重放**:key = `dedupeKey`。同一事件重放时,若期间运维改了 `task.shardCount()`,则沿用旧值。**这是唯一可触达的场景**。

### 后果判断
同一事件重放产生的新一轮执行沿用旧分片数——这正是"同一事件 = 同一轮执行"的幂等语义,不是缺陷。想用新配置,应使用新的 `dedupeKey`。

### 建议
维持现状。可选的低价值改进:在 `ON CONFLICT` 分支加一条日志,当检测到传入的 `shardCount/args` 与既有行不同时,记 warn"幂等键复用但参数已变化,沿用首次值"。但注意这会给高频 cron 触发增加 DB 读出开销,收益有限。

---

## 7. 汇总:按优先级给出下一步

| 优先级 | 风险 | 动作 | 状态 |
|--------|------|------|------|
| **P1** | #1 失锁降级的可观测性 | leader 三态 `HealthIndicator`(仅 DEGRADED 报 DOWN)+ `scheduler_leader_state` gauge | **已落地**(提交 `6189cf8`) |
| **P2** | #5 60s 静默压制 | `purgeStale` 阈值改 `max(60, 2×stale)`,worker 侧属性键同源守卫 | **已落地**(本分支,待提交) |
| **P3** | #3 空归属行 | 加周期巡检作为防御纵深 | 可选,低优先级 |
| — | #2 / #4 / #6 | 维持现状,仅在文档中保留诚实记录 | 不改 |

**总体结论**:六项中没有发现违反 I1/I2/I3 的存活竞态。真正值得动手的只有两处——都是**可观测性/配置行为**问题(leader 降级不被监控发现、60s 静默压制),而非并发正确性问题。其余四项要么是设计内取舍,要么是代码不可达的防御留白。
