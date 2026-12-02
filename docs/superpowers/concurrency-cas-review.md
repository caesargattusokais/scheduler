# Scheduler 并发正确性推演:逐条 CAS 的竞态窗口

> **性质**:静态分析归档,非设计变更。基于 2026-12-02 的 `main`(提交 `b054686`)+ 复审收尾分支 `fix/e3-review-round2-tasks`。
> **范围**:execution_shard 生命周期上全部条件写(CAS)、父汇聚、选主、以及与上述四条设计纪律的关系。
> **方法**:对每条 CAS 列出「判定谓词 / 受影响行数裁决 / 竞态窗口 / 失手后果」,再组合论证三核心不变量。
> **源码锚点**:`scheduler-persistence/.../JdbcShardRepository.java`(下称 `ShardRepo`)、`scheduler-server/.../Reconciler.java`、`scheduler-worker/.../ExecutorWorker.java`、`scheduler-core/.../ExecutionTransitions.java`。

---

## 0. 三条不变量(要先钉死,否则逐条 CAS 无从评判)

| 编号 | 不变量 | 违反后果 |
|------|--------|----------|
| **I1 唯一认领** | 同一 shard 同一 attempt,至多一个 worker 持有 `RUNNING + worker_id=X` 的执行权 | 两 worker 同跑 → 双副作用 |
| **I2 无双跑** | 已被回收/重认领的旧 attempt,其任何迟到写回都不得落库、不得影响新 attempt | 旧 handler 结果覆盖新执行 |
| **I3 单一权威** | 父 execution 终态只由 Reconciler 经 `finalizeParent` 派生;worker 只读父行 | 兄弟 shard 竞相 finalize 父 → 撕裂 |

全系统只有 **一个写者规则** 在撑这三件事:worker 是 `DUE→RUNNING` 的唯一路径,Reconciler 是 `RUNNING→FAILED/SUCCESS`(回收)/父汇聚的唯一 leader 路径。CAS 的「受影响行数」是唯一并发裁决器——`1` 表示本方赢,`0` 表示快照过期、让位。

---

## 1. 逐条 CAS 竞态窗口

### 1.1 `createParentWithShards` — 幂等物化父 + N shard
**锚点**:`ShardRepo:58-85`。单事务内三件事:
1. `INSERT ... ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key=EXCLUDED.idempotency_key RETURNING id`
2. `SELECT count(*) FROM execution_shard WHERE execution_id=pid`
3. `existing==0` 才 `batchUpdate` 插 N 行 shard

- **判定谓词**:唯一键 `idempotency_key`;物化闸 `existing==0`。
- **竞态窗口**:两个 server 节点(或重放)同时以同一 key 调用。DB 唯一约束保证第 1 步只产生一行(id 相同),`DO UPDATE ... = EXCLUDED` 是自赋值 no-op——**故意用 UPDATE 而非 DO NOTHING,换取 `RETURNING id` 总能拿到既有行 id**。第 2 步的 count 在事务内,故第 3 步的批量插入要么全做要么全不做。
- **失手后果**:第二调用者 `existing>0` → 跳过插入,拿同一父。不会重复 shard。
- **残余风险**:父行的 `shardCount/args` 在 `ON CONFLICT` 时**不更新**(只自赋值 key)。即同一 key 用不同 shardCount 重入 → 沿用首次的 shard 集合。这是幂等的代价,由调用方保证 key 唯一映射一次触发(见 `IdempotencyKeys.java` 各工厂方法)。

### 1.2 `claim` — 唯一认领(I1 的基石)
**锚点**:`ShardRepo:169-196`。事务内:
```sql
SELECT id FROM app_task WHERE id=? FOR UPDATE;   -- :188 行锁锚点
WITH active AS (SELECT count(*) c FROM execution_shard s JOIN execution e ...
                WHERE e.task_id=? AND s.status='RUNNING' AND s.lease_until > now())
UPDATE execution_shard SET status='RUNNING', worker_id=?, lease_until=?,
       attempt=attempt+1, started_at=now()
  FROM active, (SELECT id, task_id FROM execution) e
 WHERE s.id=? AND s.status='DUE' AND e.id=s.execution_id AND e.task_id=? AND active.c < ?;
```
- **判定谓词**:`s.status='DUE'` + 任务归属 + `active.c < maxConcurrent`。
- **竞态窗口**:两个 worker 都经 `findCandidate`(`ShardRepo:150-167`)看到同一 DUE 片(读在事务外,必然有陈旧窗口)。`FOR UPDATE` 把同任务的所有 claim 串行化:后者阻塞到前者 commit,届时重读 `active` 已含新 RUNNING 行 → `active.c` 反映已提交认领。这解决的是 MED-1「配额读-算-写竞态」:没有行锁,`active.c` 是快照,并发认领会一起通过配额检查导致超配。
- **受影响行数裁决**:`==1` 才写 `execution_shard_outcome(RUNNING, "claim")` 并置 `ok=true`;`==0` 表示他人先认领或配额满 → 静默跳过,**绝不对未认领分片回写**(ExecutorWorker:66-67)。
- **attempt 语义**:`attempt=attempt+1` 在 CAS 内原子递增。worker 拿到的是**认领前快照**(`shard.attempt()`),故后续所有写回都用 `shard.attempt()+1` 作期望值(ExecutorWorker:75,89,110,117,130,138,143)。这 +1 是全代码最易错的一处,注释在 `:87` 明确标注。

### 1.3 `renewLease` / `recordProgress` — 每-attempt 栅栏(I2 的运行期守护)
**锚点**:`ShardRepo:221-237`。
```sql
UPDATE execution_shard SET lease_until=?      -- 或 last_progress_at=now()
 WHERE id=? AND status='RUNNING' AND worker_id=? AND attempt=?;
```
- **判定谓词**:三个条件缺一不可——仍 RUNNING、仍归本 worker、attempt 未变。
- **竞态窗口**:handler 长跑期间,Reconciler 可能已把片判死并回收(改 worker_id + FAILED→DUE),或新 worker 已重认领(attempt+1)。此时续租的 `WHERE` 必然 0 行。
- **失手后果**:`false` → ExecutorWorker 两条自栅栏路径:
  - 运行前(`:75-80`):`renewLease` 失败 → 不调度 handler、不起续租线程,直接让位。
  - 运行中(`:89-102`):续租线程每 tick 失败 → 记日志;写回侧由 `markStatusOwned` 再兜一层。
- **为什么 attempt 是 fencing token**:回收路径 `scheduleRetry` 会把片放回 DUE,新 worker `claim` 时 `attempt=attempt+1`。旧 worker 手里 attempt 是旧值,其 `renewLease(..., oldAttempt)` 永远匹配不上 → 天然 fencing,无需额外 token。这是「用 DB 行内单调计数当 token」的经典手法。

### 1.4 `markStatus` — 恢复者 CAS(Reconciler 用)
**锚点**:`ShardRepo:370-393`。
- **判定谓词**:事务外先 `findShard` + `ExecutionTransitions.canTransition(from,to)` 做**合法性预检**(`:371-374`);非法迁移直接抛 `IllegalStateException`。事务内以「读到的旧 status」为 CAS 条件:`WHERE id=? AND status=?`。
- **竞态窗口**:预检后、CAS 前,该行可能已被 owner 抢先完成(SUCCESS)或被超时阶段先收(FAILED)。此时 CAS 0 行。
- **失手后果**:`false` 且不落 outcome(`:383-387` 的 debug 抑制)。Reconciler.reclaim 捕获 `IllegalStateException`(`:108-113`)并记 `near_miss` 决策。关键:**0 行不是错误,是并发的正常裁决**。
- **FIX 语义**:`worker_id=COALESCE(?, worker_id)`,Reconciler 传自己的 `"reconciler"` → 改写归属。这正是 I2 的第二道锁:回收后原 worker 的 `markStatusOwned(..., 原workerId, ...)` 因 worker_id 不匹配而失败。

### 1.5 `markStatusOwned` — 执行者归属 CAS(I2 的落库守卫)
**锚点**:`ShardRepo:395-416`。
```sql
UPDATE execution_shard SET status=?, worker_id=COALESCE(?,worker_id), ...
 WHERE id=? AND status=? AND worker_id=? AND attempt=?;
```
- **判定谓词**:四重——旧 status、worker_id、attempt,外加事务外 `canTransition` 预检。
- **竞态窗口**:worker 执行完 handler 准备写 SUCCESS/FAILED/CANCELED 时,可能已被 Reconciler 回收(worker_id 改写 + status 变 DUE/FAILED),或已被取消请求改写。四个条件任一不匹配 → 0 行。
- **失手后果**:`false` → ExecutorWorker 对 FAILED 分支**连带抑制整个 `failureResolver.handle`**(`:140-145`),避免对被接管的分片误判重试/死信;对 SUCCESS 分支则不写 payload。这是「stale 写回不产生任何副作用」的严格实现。
- **CancellationException 路径**(`:136-139`)单独落 CANCELED,不路由到 FailureResolver——协作取消不算业务失败,不进重试/死信。

### 1.6 `scheduleRetry` / `markDeadLetter` / `requeueShard` — 失败分流
**锚点**:`ShardRepo:418-462, 590-606`。三者 CAS 谓词都是 `WHERE id=? AND status='FAILED'`(requeue 还 `attempt=0`、清 `next_retry_at/dead_letter/cancel_requested`)。
- **竞态窗口**:FailureResolver.handle 在调用方已把行置 FAILED 之后执行(注释 `:10-11` 显式约束)。若两个消费者同时处理同一 FAILED 行(正常路径不会发生,但崩溃重放可能),CAS 保证只有一个的 `scheduleRetry` 或 `markDeadLetter` 生效——**互斥**:一行不能既回 DUE 又进 DLQ。
- **失手后果**:0 行静默 suppress outcome(`:434-440`)。`markDeadLetter` 只置标记不动 status,故无 outcome 行。
- **预算窗**:`retry_budget_until` 首次进重试时用 `CASE WHEN ... IS NULL` 置 `now()+W`;DB `now()` 盖章,与调用方传入的 `retryAt`(JVM 算的退避时延)分工——绝对时刻由 JVM 注入,窗口预算由 DB 锚定。

### 1.7 `finalizeParent` — 父终态汇聚(I3)
**锚点**:`ShardRepo:481-493`。
```sql
UPDATE execution SET status=?, finished_at=now() WHERE id=? AND status='DUE';
-- 成功则 INSERT execution_outcome
```
- **判定谓词**:父只在 `DUE→终态`,从不存 RUNNING(`:482`)。
- **竞态窗口**:Reconciler 是单 leader(选主门控),但仍可能同节点连续两拍都扫到待汇聚父:第二拍 CAS 0 行 → 返回 false → **不落第二个 outcome**。这就是「finalize 幂等」。
- **父汇聚前置**:`Reconciler.aggregateParents`(`:119-154`)先 `parentsNeedingAggregation()`(父 DUE 且有任一子终态),再 `findShards` 要求**全部终态**才推导(`:123`);任一兄弟未终态 → 保持 DUE 等下一拍。终态由 `SuccessPolicy.aggregateTerminal`(纯函数,`SuccessPolicy.java:37-42`)按策略算。
- **不变量**:worker 从不写父(`ExecutorWorker:69-71` 只读 `findParent` 取 args/shardCount)。父状态的唯一写者是 Reconciler 的 finalizeParent,彻底排除「兄弟 shard 竞相 finalize 父」。

### 1.8 `cancelSiblings` / `requestCancelParent` / `cancelParentImmediate` — 协作取消
**锚点**:`ShardRepo:495-550`。
- **判定谓词**分三类:
  - RUNNING 兄弟:只置 `cancel_requested=true`(留在 RUNNING 等 worker 自检退出,`:499-501`)。**不直接改 status**——尊重「执行中 handler 的自主退出权」。
  - DUE 兄弟:CTE `upd ... RETURNING id` + `INSERT outcome SELECT ... FROM upd`,CAS on `status='DUE'`(`:503-510`)。
  - 父:`cancelParentImmediate` 对 `WHERE id=? AND status='DUE'` 做 CAS + outcome(`:536-541`)。
- **竞态窗口**:DUE 兄弟可能在同一时刻被 worker claim 成 RUNNING——CTE 的 `IN (SELECT id FROM targets)` 只会命中仍 DUE 的行;已 RUNNING 的走置位取消信号分支。两条路径互补,无遗漏。
- **失手后果**:RUNNING 分支的 worker 自检 `isCancelRequested`(ExecutorWorker:116-119,127-129)会在运行前/后落 CANCELED;若 worker 已崩溃,Reconciler 的活性回收会接手。协作取消不依赖 worker 存活。

### 1.9 `markOfflineBackdated` — 强制放弃摘活(DB 时钟,复审 Task 4 新修)
**锚点**:`JdbcWorkerRepository.java:44-49`。
```sql
UPDATE worker SET last_seen = now() - make_interval(secs => GREATEST(?, 2 * ?::double precision))
 WHERE id=?;
```
- **判定谓词**:无 CAS,按 id 直写。但它改写的是**读侧判据本身**(`isAlive` 与 `findExpiredRunning` 都以 `last_seen >= now()-stale` 判活)。
- **竞态窗口(旧版缺陷)**:旧代码在 JVM 侧 `Instant.now().minusSeconds(max(600,2×stale))`,而读侧用 DB `now()` → JVM/DB 偏斜会破坏「单一时钟」。10 分钟级偏斜才咬合,但一旦咬合,要么摘活后仍留在窗内(属主复活),要么把存活 worker 误判死。
- **修复**:把 `now()` 下沉进 SQL,读写同源;`GREATEST(600,2×stale)` 在 DB 算。调用方只传窗口秒数,不传时间戳,信任边界上没有 JVM 时钟。

### 1.10 选主 advisory lock — 全局单点门控
**锚点**:`AdvisoryLockLeaderElection.java:35-112`。会话级 `pg_try_advisory_lock(LOCK_KEY)`,专属连接;2s 心跳复检(`:72-84`),失锁即**终局降级**(`:86-91`,不重夺不自愈)。
- **竞态窗口**:两节点同时启动抢锁——DB 保证只有一个 `acquired=true`。网络抖动导致持锁连接被释放 → 复检 `SQLException` 或另一会话抢到 → `leader=false`。
- **为什么终局降级而非重夺**:重夺在「旧连接尚在、新连接已抢到」的窗口会产生双主。宁可停摆也不双跑,与 I1/I3 一致。代价是需人工重启恢复。
- **门控覆盖**:Trigger/Dag/Event/Reconcile/Alert/Notification/AuditRetention/DlqReplay 循环全部 `if(!leader.isLeader()) return`。

---

## 2. 组合论证:三条不变量如何被 CAS  collectively 保证

**I1(唯一认领)**:`claim` 的 `status='DUE'` CAS + `FOR UPDATE` 行锁 → 同一 shard 同一时刻只有一个 RUNNING 归属。✓

**I2(无双跑)**:四道栅栏串联——
1. `claim` 递增 attempt → 生成 fencing token;
2. 运行期 `renewLease` 每-attempt 校验 → 失权即自停(运行前硬停,运行中记日志);
3. `markStatus` 回收时改写 worker_id → 剥夺旧 owner 身份;
4. `markStatusOwned` 四重 CAS → 旧 attempt 的任何迟到写回 0 行、抑制 outcome 与重试决策。
任一旧 worker 在任意阶段恢复,都无法影响新 attempt 的行。✓

**I3(单一权威)**:worker 全程只读父行(`ExecutorWorker:69-71`);父终态唯一经 `finalizeParent(DUE→终态)` 的 CAS 派生;`parentsNeedingAggregation` + `allMatch(terminal)` 保证汇聚只发生在兄弟全终态之后。✓

---

## 3. 已识别的边界与残余风险(诚实清单)

> **深挖**:以下 6 项已逐项下钻至可达性、后果分层与修复建议,见 [`boundary-risks-deep-dive.md`](./boundary-risks-deep-dive.md)。
> 其中三项结论有实质修正:①失锁降级是**控制面停摆、执行面继续**(worker 无 leader 门控),真正缺口是 leader 状态无可观测出口;③空归属行在正常代码路径**造不出来**;⑤60s 上限的精确公式是 `min(staleAfter, 60s)`。

| 风险 | 严重度 | 说明 |
|------|--------|------|
| 失锁永久降级 | 运维级 | 网络抖动即停摆全部 server 循环,需人工重启。正确性换可用性的刻意选择 |
| `findCandidate` 快照漂移 | 低 | `total` 与 `SELECT ... OFFSET` 之间集合收窄 → offset 越界 → 本拍 empty,下一拍重试,无害(代码注释 `:153`) |
| `findExpiredRunning` 要求 `worker_id IS NOT NULL` | 低 | 异常产生的 RUNNING 空归属行永不被回收,会卡父汇聚;无兜底巡检 |
| `fireQuietly` 当前不可达 | 信息级 | `NotificationHub.fire` 已自行 catch,防御性包裹仅未来接缝替换才生效(复审记录明确不得称"修了 bug") |
| 60s 有效上限条件化 | 低 | 仅"有 worker 心跳"时成立;全体停跳后无人自清,窗口按配置生效(已在 README 限定) |
| `ON CONFLICT` 不改父字段 | 低 | 同 key 重入沿用首次 shardCount/args,靠 key 唯一映射规避 |

**结论**:未发现违反 I1/I2/I3 的存活竞态。所有条件写都以「受影响行数」为唯一裁决,失手路径一律静默让位而非抛错升级,符合声明式对账的设计纪律。唯一实质改动是复审 Task 4 修掉的 JVM/DB 时钟混用(1.9),其余为设计内的取舍。
