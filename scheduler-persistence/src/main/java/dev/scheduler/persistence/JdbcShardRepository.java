package dev.scheduler.persistence;

import dev.scheduler.core.Execution;
import dev.scheduler.core.ExecutionStatus;
import dev.scheduler.core.ExecutionTransitions;
import dev.scheduler.core.Shard;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

public class JdbcShardRepository implements ShardRepository {
  private static final Logger log = LoggerFactory.getLogger(JdbcShardRepository.class);
  private final JdbcTemplate jdbc;
  private final TransactionTemplate tx;

  public JdbcShardRepository(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
    this.tx = new TransactionTemplate(new DataSourceTransactionManager(jdbc.getDataSource()));
  }

  private static final RowMapper<Execution> PARENT_MAP = (rs, i) -> new Execution(
      rs.getLong("id"), rs.getLong("task_id"),
      ExecutionStatus.valueOf(rs.getString("status")), rs.getString("idempotency_key"),
      rs.getString("args"), rs.getInt("shard_index"), rs.getInt("shard_count"),
      rs.getInt("attempt"), rs.getString("worker_id"),
      rs.getTimestamp("lease_until") != null ? rs.getTimestamp("lease_until").toInstant() : null,
      rs.getTimestamp("next_retry_at") != null ? rs.getTimestamp("next_retry_at").toInstant() : null,
      rs.getTimestamp("started_at") != null ? rs.getTimestamp("started_at").toInstant() : null,
      rs.getTimestamp("finished_at") != null ? rs.getTimestamp("finished_at").toInstant() : null,
      rs.getString("result_payload"), (Long) rs.getObject("rerun_of"));

  private static final RowMapper<Shard> MAP = (rs, i) -> new Shard(
      rs.getLong("id"), rs.getLong("execution_id"), rs.getInt("shard_index"),
      rs.getString("shard_data"), ExecutionStatus.valueOf(rs.getString("status")),
      rs.getInt("attempt"), rs.getString("worker_id"),
      rs.getTimestamp("lease_until") != null ? rs.getTimestamp("lease_until").toInstant() : null,
      rs.getTimestamp("next_retry_at") != null ? rs.getTimestamp("next_retry_at").toInstant() : null,
      rs.getBoolean("cancel_requested"), rs.getBoolean("dead_letter"),
      rs.getTimestamp("started_at") != null ? rs.getTimestamp("started_at").toInstant() : null,
      rs.getTimestamp("finished_at") != null ? rs.getTimestamp("finished_at").toInstant() : null,
      rs.getString("result_payload"));

  @Override public Execution createParentWithShards(long taskId, String parentKey, int shardCount) {
    return createParentWithShards(taskId, parentKey, shardCount, null, null);
  }

  @Override public Execution createParentWithShards(long taskId, String parentKey, int shardCount,
                                                    String args, Long rerunOf) {
    // 防御守卫:M3 扇出按 shardCount 物化 N 个 shard;0 会得到 0 个 shard → 父 execution 恒 DUE 无法汇聚终态。
    if (shardCount < 1) throw new IllegalArgumentException("shardCount must be >= 1");
    // 单事务内:父 execution 创建(状态 DUE,幂等 by parent_key,works on update 兼容多次扫描)、
    // existing==0 闸、N 个 shard 批量插入 三者原子提交;中途崩溃不留孤儿父/部分 shard。
    Long parentId = tx.execute(s -> {
      Long id = jdbc.queryForObject("""
        INSERT INTO execution (task_id, status, idempotency_key, shard_index, shard_count,
                               started_at, args, rerun_of)
        VALUES (?, 'DUE', ?, 0, ?, now(), ?, ?)
        ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
        RETURNING id""", Long.class, taskId, parentKey, shardCount, args, rerunOf);
      final long pid = id;
      int existing = jdbc.queryForObject(
          "SELECT count(*) FROM execution_shard WHERE execution_id=?", Integer.class, pid);
      if (existing == 0) { // 首次物化:插入 N 个 shard(幂等:父重复创建不重复插)
        jdbc.batchUpdate("""
          INSERT INTO execution_shard (execution_id, shard_index, status)
          VALUES (?, ?, 'DUE')""",
          java.util.stream.IntStream.range(0, shardCount)
              .mapToObj(i -> new Object[]{pid, i}).toList());
      }
      return id;
    });
    // 事务提交后回读创建出的父(same return contract as today)
    return findParent(parentId).orElseThrow();
  }

  @Override public Optional<Execution> findParent(long executionId) {
    return jdbc.query("SELECT * FROM execution WHERE id=?", PARENT_MAP, executionId).stream().findFirst();
  }

  @Override public List<Shard> findShards(long executionId) {
    return jdbc.query(
        "SELECT * FROM execution_shard WHERE execution_id=? ORDER BY shard_index", MAP, executionId);
  }

  @Override public Optional<Shard> findShard(long shardId) {
    return jdbc.query("SELECT * FROM execution_shard WHERE id=?", MAP, shardId).stream().findFirst();
  }

  /** 分片最近一次 FAILED outcome 的 detail:DISTINCT ON(shard_id) 每组按 created_at/id 取最新一条。 */
  @Override public Map<Long, String> findFailureDetails(long executionId) {
    return jdbc.query("""
        SELECT DISTINCT ON (s.id) s.id, o.detail
        FROM execution_shard s
        JOIN execution_shard_outcome o ON o.shard_id = s.id
        WHERE s.execution_id = ? AND o.status = 'FAILED'
        ORDER BY s.id, o.created_at DESC, o.id DESC""",
        rs -> {
          Map<Long, String> m = new LinkedHashMap<>();
          while (rs.next()) m.put(rs.getLong(1), rs.getString(2));
          return m;
        }, executionId);
  }

  /** 给定分片集合内各分片最近一次 FAILED outcome 的 detail(空集时直接返回空表,避免空 IN)。 */
  @Override public Map<Long, String> findFailureDetailsByShardIds(Collection<Long> shardIds) {
    if (shardIds.isEmpty()) return Map.of();
    String in = String.join(",", Collections.nCopies(shardIds.size(), "?"));
    return jdbc.query("""
        SELECT DISTINCT ON (s.id) s.id, o.detail
        FROM execution_shard s
        JOIN execution_shard_outcome o ON o.shard_id = s.id
        WHERE s.id IN (%s) AND o.status = 'FAILED'
        ORDER BY s.id, o.created_at DESC, o.id DESC""".formatted(in),
        rs -> {
          Map<Long, String> m = new LinkedHashMap<>();
          while (rs.next()) m.put(rs.getLong(1), rs.getString(2));
          return m;
        }, shardIds.toArray());
  }

  /** 给定分片集合内各分片所属任务名/handlerRef(空集时直接返回空表)。 */
  @Override public Map<Long, TaskRef> findTaskRefsByShardIds(Collection<Long> shardIds) {
    if (shardIds.isEmpty()) return Map.of();
    String in = String.join(",", Collections.nCopies(shardIds.size(), "?"));
    return jdbc.query("""
        SELECT s.id AS sid, t.name AS tname, t.handler_ref AS href
        FROM execution_shard s
        JOIN execution e ON e.id = s.execution_id
        JOIN app_task t ON t.id = e.task_id
        WHERE s.id IN (%s)
        ORDER BY s.id""".formatted(in),
        rs -> {
          Map<Long, TaskRef> m = new LinkedHashMap<>();
          while (rs.next()) m.put(rs.getLong(1), new TaskRef(rs.getString("tname"), rs.getString("href")));
          return m;
        }, shardIds.toArray());
  }

  @Override public Optional<Shard> findCandidate(long taskId, String workerId) {
    // 重试闸:仅当 next_retry_at 为空或已到期待时才视为可领取(否则被重试调度待到点才放行)。
    // 4c 选片摊开:统计该任务可领集合大小 total,取 workerId 哈希的稳定 offset 落入其中,使不同 worker 认领不同片;
    // workerId 为 null → offset 0(旧行为)。total 与 SELECT 之间他方认领会让集合收窄,offset 越界 → 本拍 empty,下拍重试(无害)。
    long seed = workerId == null ? 0 : (workerId.hashCode() & 0x7fffffff);
    int total = jdbc.queryForObject(
        "SELECT count(*) FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " WHERE e.task_id=? AND s.status='DUE'"
            + " AND (s.next_retry_at IS NULL OR s.next_retry_at <= now())",
        Integer.class, taskId);
    if (total == 0) return Optional.empty();
    int offset = (int) (seed % total);
    return jdbc.query(
        "SELECT s.* FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " WHERE e.task_id=? AND s.status='DUE'"
            + " AND (s.next_retry_at IS NULL OR s.next_retry_at <= now()) ORDER BY s.id LIMIT 1 OFFSET ?",
        MAP, taskId, offset).stream().findFirst();
  }

  @Override public boolean claim(long shardId, long taskId, String workerId,
                                 Instant leaseUntil, int maxConcurrent) {
    // 受 task 级 maxConcurrent 闸门:active = 该任务下仍持有有效租约的 RUNNING shard 数。
    String update = """
      WITH active AS (
        SELECT count(*) AS c FROM execution_shard s
         JOIN execution e ON e.id = s.execution_id
         WHERE e.task_id=? AND s.status='RUNNING' AND s.lease_until > now()
      )
      UPDATE execution_shard s SET status='RUNNING', worker_id=?, lease_until=?,
             attempt=attempt+1, started_at=now()
        FROM active, (SELECT id, task_id FROM execution) e
       WHERE s.id=? AND s.status='DUE' AND e.id=s.execution_id AND e.task_id=? AND active.c < ?""";
    java.sql.Timestamp lease = java.sql.Timestamp.from(leaseUntil);
    final boolean[] ok = {false};
    tx.executeWithoutResult(s -> {
      // MED-1:任务行级锁作「每任务串行化锚点」——同一任务的不同 execution/shard 并发 claim 在此互斥。
      // 被阻塞者对端提交后重读 active 已含新 RUNNING 行,故 active.c < maxConcurrent 读到的是含已提交
      // 认领的计数 → 硬配额(不再并发突发超配)。worker 是唯一把 DUE→RUNNING 的路径,故该锁覆盖全部增量。
      jdbc.query("SELECT id FROM app_task WHERE id=? FOR UPDATE", (rs, i) -> rs.getLong(1), taskId);
      if (jdbc.update(update, taskId, workerId, lease, shardId, taskId, maxConcurrent) == 1) {
        jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail) VALUES (?,?,?)",
            shardId, "RUNNING", "claim");
        ok[0] = true;
      }
    });
    return ok[0];
  }

  @Override public long countActive(long taskId) {
    Long c = jdbc.queryForObject(
        "SELECT count(*) FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " WHERE e.task_id=? AND s.status='RUNNING' AND s.lease_until > now()",
        Long.class, taskId);
    return c == null ? 0 : c;
  }

  @Override public long countActive() {
    Long c = jdbc.queryForObject(
        "SELECT count(*) FROM execution_shard s WHERE s.status='RUNNING' AND s.lease_until > now()",
        Long.class);
    return c == null ? 0 : c;
  }

  @Override public long maxDueQueueAgeSeconds() {
    Long v = jdbc.queryForObject(
        "SELECT COALESCE(MAX(EXTRACT(EPOCH FROM (now() - s.queued_at))::int8), 0)::int8"
            + " FROM execution_shard s WHERE s.status='DUE'",
        Long.class);
    return v == null ? 0 : v;
  }

  @Override public boolean renewLease(long shardId, String ownerWorkerId, int expectedAttempt, Instant leaseUntil) {
    // 所有权守卫续约(B1 每-attempt 栅栏):仅当仍归本 worker(RUNNING 且 worker_id 匹配)且 attempt 未变
    // (=== expectedAttempt)才延长;被接管(worker_id 变)或重认领(attempt 递增)则 0 行静默,让位给写回/回收判定。
    return jdbc.update("""
        UPDATE execution_shard SET lease_until=?
         WHERE id=? AND status='RUNNING' AND worker_id=? AND attempt=?""",
        java.sql.Timestamp.from(leaseUntil), shardId, ownerWorkerId, expectedAttempt) == 1;
  }

  @Override public boolean recordProgress(long shardId, String ownerWorkerId, int expectedAttempt) {
    // E3 进度落库(镜像 renewLease 每-attempt 栅栏):DB now() 盖章(单一时钟,JVM 不传时间戳)。
    // 仅当仍归本 worker(RUNNING + worker_id 匹配)且 attempt 未变才置 last_progress_at;被接管/重认领则 0 行静默。
    return jdbc.update("""
        UPDATE execution_shard SET last_progress_at = now()
         WHERE id=? AND status='RUNNING' AND worker_id=? AND attempt=?""",
        shardId, ownerWorkerId, expectedAttempt) == 1;
  }

  @Override public List<ExpiredShard> findExpiredRunning(long taskId, int staleAfterSeconds) {
    // B1 统一活性门控回收(§4.1):唯一回收判据 = 属主 worker 非 ALIVE(status 非 'ALIVE'、last_seen 失联、或行缺失)。
    // 租约过期不再单独构成回收信号——活体 worker 的 shard 即便租约过期/运行超时也绝不回收,避免同一物理 shard 被
    // 重新派发而双跑(双副作用)。worker 判活口径与 server active 指标一致(status='ALIVE' AND last_seen >= now()-stale)。
    return jdbc.query(
        "SELECT s.id, s.attempt FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " WHERE e.task_id=? AND s.status='RUNNING' AND s.worker_id IS NOT NULL"
            + " AND NOT EXISTS (SELECT 1 FROM worker w"
            + "                  WHERE w.id = s.worker_id"
            + "                    AND w.status = 'ALIVE'"
            + "                    AND w.last_seen >= now() - make_interval(secs => ?))",
        (rs, i) -> new ExpiredShard(rs.getLong("id"), rs.getInt("attempt")),
        taskId, (double) staleAfterSeconds);
  }

  @Override public List<ExpiredShard> findOverRuntime(long taskId, int timeoutSeconds, int staleAfterSeconds) {
    // §4.1 同一活性门:超时亦只在属主非 ALIVE 时回收;活体 worker 慢/超时绝不回收。两回收源共用一条 liveness 判据。
    return jdbc.query(
        "SELECT s.id, s.attempt FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " WHERE e.task_id=? AND s.status='RUNNING'"
            + " AND s.worker_id IS NOT NULL"            // 已认领才算运行(未认领异常行不参与超时)
            + " AND now() - s.started_at > make_interval(secs => ?)"
            + " AND NOT EXISTS (SELECT 1 FROM worker w"
            + "                  WHERE w.id = s.worker_id"
            + "                    AND w.status = 'ALIVE'"
            + "                    AND w.last_seen >= now() - make_interval(secs => ?))",
        (rs, i) -> new ExpiredShard(rs.getLong("id"), rs.getInt("attempt")),
        taskId, (double) timeoutSeconds, (double) staleAfterSeconds);
  }

  @Override public List<ShardRepository.StuckShard> findStuckAliveRunning(Long taskId, int staleAfterSeconds) {
    // E3 渐进谓词(spec §3):未 opt-in → 复用 E2B timeout/started_at;opt-in(progress_timeout>0)→ 改按 COALESCE(last_progress_at, started_at)。
    String base = "SELECT s.id, s.execution_id, s.shard_index, s.worker_id, s.attempt, s.started_at,"
        + " t.timeout_seconds, s.last_progress_at, t.progress_timeout_seconds"
        + " FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
        + " JOIN app_task t ON t.id = e.task_id";
    String cond = " s.status='RUNNING' AND s.worker_id IS NOT NULL"
        + " AND ("
        + "   (t.progress_timeout_seconds IS NULL OR t.progress_timeout_seconds = 0)"
        + "     AND t.timeout_seconds > 0"
        + "     AND now() - s.started_at > make_interval(secs => t.timeout_seconds::double precision)"
        + "   OR"
        + "   (t.progress_timeout_seconds > 0)"
        + "     AND now() - COALESCE(s.last_progress_at, s.started_at)"
        + "           > make_interval(secs => t.progress_timeout_seconds::double precision)"
        + " )"
        + " AND EXISTS (SELECT 1 FROM worker w"
        + "             WHERE w.id = s.worker_id AND w.status = 'ALIVE'"
        + "             AND w.last_seen >= now() - make_interval(secs => ?))";
    RowMapper<ShardRepository.StuckShard> map = (rs, i) -> new ShardRepository.StuckShard(
        rs.getLong("id"), rs.getLong("execution_id"), rs.getInt("shard_index"),
        rs.getString("worker_id"), rs.getInt("attempt"),
        rs.getTimestamp("started_at").toInstant(), rs.getLong("timeout_seconds"),
        rs.getTimestamp("last_progress_at") != null ? rs.getTimestamp("last_progress_at").toInstant() : null,
        rs.getObject("progress_timeout_seconds", Integer.class));
    if (taskId != null) {
      return jdbc.query(base + " WHERE e.task_id = ? AND" + cond, map, taskId, (double) staleAfterSeconds);
    }
    return jdbc.query(base + " WHERE" + cond, map, (double) staleAfterSeconds);
  }

  @Override public long countStuckAliveRunning(int staleAfterSeconds) {
    Long n = jdbc.queryForObject(
        "SELECT count(*) FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
            + " JOIN app_task t ON t.id = e.task_id"
            + " WHERE s.status='RUNNING' AND s.worker_id IS NOT NULL"
            + " AND ("
            + "   (t.progress_timeout_seconds IS NULL OR t.progress_timeout_seconds = 0)"
            + "     AND t.timeout_seconds > 0"
            + "     AND now() - s.started_at > make_interval(secs => t.timeout_seconds::double precision)"
            + "   OR"
            + "   (t.progress_timeout_seconds > 0)"
            + "     AND now() - COALESCE(s.last_progress_at, s.started_at)"
            + "           > make_interval(secs => t.progress_timeout_seconds::double precision)"
            + " )"
            + " AND EXISTS (SELECT 1 FROM worker w"
            + "             WHERE w.id = s.worker_id AND w.status = 'ALIVE'"
            + "             AND w.last_seen >= now() - make_interval(secs => ?))",
        Long.class, (double) staleAfterSeconds);
    return n == null ? 0L : n;
  }

  @Override public long countReclaimableRunning(Long taskId, int staleAfterSeconds) {
    StringBuilder sql = new StringBuilder(
        "SELECT count(*) FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
        + " WHERE s.status='RUNNING' AND s.worker_id IS NOT NULL"
        + " AND NOT EXISTS (SELECT 1 FROM worker w2"
        + "                  WHERE w2.id = s.worker_id AND w2.status = 'ALIVE'"
        + "                    AND w2.last_seen >= now() - make_interval(secs => ?))");
    java.util.List<Object> args = new java.util.ArrayList<>();
    args.add((double) staleAfterSeconds);
    if (taskId != null) { sql.append(" AND e.task_id=?"); args.add(taskId); }
    Long c = jdbc.queryForObject(sql.toString(), Long.class, args.toArray());
    return c == null ? 0 : c;
  }

  @Override public long maxReclaimableAgeSeconds(int staleAfterSeconds) {
    Long v = jdbc.queryForObject(
        "SELECT COALESCE(MAX(GREATEST(EXTRACT(EPOCH FROM now() - COALESCE(w.last_seen, s.lease_until))::bigint, 0)), 0)"
            + " FROM execution_shard s LEFT JOIN worker w ON w.id = s.worker_id"
            + " WHERE s.status='RUNNING' AND s.worker_id IS NOT NULL"
            + " AND NOT EXISTS (SELECT 1 FROM worker w2"
            + "                  WHERE w2.id = s.worker_id AND w2.status = 'ALIVE'"
            + "                    AND w2.last_seen >= now() - make_interval(secs => ?))",
        Long.class, (double) staleAfterSeconds);
    return v == null ? 0 : v;
  }

  @Override public List<ReclaimableShard> findReclaimableRunning(Long taskId, int staleAfterSeconds,
                                                                 int limit, int offset) {
    StringBuilder sql = new StringBuilder(
        "SELECT s.id, s.execution_id, e.task_id, s.worker_id, s.attempt,"
        + " COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - COALESCE(w.last_seen, s.lease_until))::bigint, 0), 0) AS age"
        + " FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
        + " LEFT JOIN worker w ON w.id = s.worker_id"
        + " WHERE s.status='RUNNING' AND s.worker_id IS NOT NULL"
        + " AND NOT EXISTS (SELECT 1 FROM worker w2"
        + "                  WHERE w2.id = s.worker_id AND w2.status = 'ALIVE'"
        + "                    AND w2.last_seen >= now() - make_interval(secs => ?))");
    java.util.List<Object> args = new java.util.ArrayList<>();
    args.add((double) staleAfterSeconds);
    if (taskId != null) { sql.append(" AND e.task_id=?"); args.add(taskId); }
    sql.append(" ORDER BY age DESC, s.id LIMIT ? OFFSET ?");
    args.add(limit); args.add(offset);
    return jdbc.query(sql.toString(),
        (rs, i) -> new ReclaimableShard(rs.getLong("id"), rs.getLong("execution_id"),
            rs.getLong("task_id"), rs.getString("worker_id"), rs.getInt("attempt"),
            rs.getLong("age")),
        args.toArray());
  }

  @Override public boolean markStatus(long shardId, ExecutionStatus to, String workerId, String detail) {
    Shard cur = findShard(shardId).orElseThrow(() -> new IllegalStateException("no shard " + shardId));
    if (!ExecutionTransitions.canTransition(cur.status(), to)) {
      throw new IllegalStateException("illegal transition " + cur.status() + " -> " + to);
    }
    // 事务内以"读取到的旧状态"做原子 CAS:若 0 行,说明行已被其他动作改走(如另一 shard 某些竞态/回收后
    // 状态变化),cancel/回收竞态视为良性,不落误导性 outcome 静默返回;非法路径已由上面的 read-validate 先行拦截。
    final boolean[] ok = {false};
    tx.executeWithoutResult(s -> {
      int updated = jdbc.update("""
        UPDATE execution_shard SET status=?, worker_id=COALESCE(?, worker_id),
          finished_at=CASE WHEN ? IN ('SUCCESS','FAILED','CANCELED') THEN now() ELSE finished_at END
          WHERE id=? AND status=?""", to.name(), workerId, to.name(), shardId, cur.status().name());
      if (updated == 0) {
        log.debug("markStatus lost CAS race: shard {} no longer {} (owner/status changed); "
            + "suppressing outcome", shardId, cur.status().name());
        return;
      }
      jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail) VALUES (?,?,?)",
          shardId, to.name(), detail);
      ok[0] = true;
    });
    return ok[0];
  }

  @Override public boolean markStatusOwned(long shardId, ExecutionStatus to, String ownerWorkerId,
                                         int expectedAttempt, String detail) {
    Shard cur = findShard(shardId).orElseThrow(() -> new IllegalStateException("no shard " + shardId));
    if (!ExecutionTransitions.canTransition(cur.status(), to)) return false; // 行已在他处终态 → stale,静默
    final boolean[] ok = {false};
    tx.executeWithoutResult(s -> {
      int updated = jdbc.update("""
        UPDATE execution_shard SET status=?, worker_id=COALESCE(?, worker_id),
          finished_at=CASE WHEN ? IN ('SUCCESS','FAILED','CANCELED') THEN now() ELSE finished_at END
          WHERE id=? AND status=? AND worker_id=? AND attempt=?""",
          to.name(), ownerWorkerId, to.name(), shardId, cur.status().name(), ownerWorkerId, expectedAttempt);
      if (updated == 0) {
        log.debug("markStatusOwned lost ownership race: shard {} no longer owned by {} at attempt {}; "
            + "suppressing outcome", shardId, ownerWorkerId, expectedAttempt);
        return;
      }
      jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail) VALUES (?,?,?)",
          shardId, to.name(), detail);
      ok[0] = true;
    });
    return ok[0];
  }

  @Override public void scheduleRetry(long shardId, Instant retryAt, Long retryBudgetMs, String detail) {
    // FAILED -> DUE,期待值时延由调用方(RetryPolicy,注入 clock)预先算好;仓库只写值。
    // 预算窗:首次进重试(COALESCE 未置)置 now()+W;未设预算(nullptr)保持 NULL(仅按次数)。
    java.sql.Timestamp ts = java.sql.Timestamp.from(retryAt);
    // make_interval 无名参 msecs,只有 secs(secs double precision):ms/1000.0 转秒;null 预算不触发 THEN 分支。
    // 显式 ?::double precision 让 PG 在准备期即锁定参数类型 float8,null 值时函数仍可解析(否则 unknown 报错)。
    Object wSecs = retryBudgetMs == null ? null : retryBudgetMs / 1000.0;
    tx.executeWithoutResult(s -> {
      int updated = jdbc.update("""
          UPDATE execution_shard SET status='DUE', next_retry_at=?, queued_at=now(),
            retry_budget_until = CASE
              WHEN (?::bigint) IS NOT NULL AND retry_budget_until IS NULL
                   THEN now() + make_interval(secs => (?::double precision))
              ELSE retry_budget_until END
          WHERE id=? AND status='FAILED'""",
          ts, retryBudgetMs, wSecs, shardId);
      if (updated == 0) {
        log.debug("scheduleRetry lost CAS race: shard {} no longer FAILED; "
            + "suppressing outcome", shardId);
        return;
      }
      jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail) VALUES (?,?,?)",
          shardId, "DUE", detail);
    });
  }

  @Override public boolean retryBudgetExhausted(long shardId) {
    Boolean v = jdbc.queryForObject(
        "SELECT retry_budget_until IS NOT NULL AND retry_budget_until <= now()"
            + " FROM execution_shard WHERE id=?",
        Boolean.class, shardId);
    return Boolean.TRUE.equals(v);
  }

  @Override public void markDeadLetter(long shardId, String detail) {
    // 仅置 dead_letter 标记,不动 status,故无 outcome 行。
    tx.executeWithoutResult(s -> {
      int updated = jdbc.update(
          "UPDATE execution_shard SET dead_letter=true WHERE id=? AND status='FAILED'", shardId);
      if (updated == 0) {
        log.debug("markDeadLetter lost CAS race: shard {} no longer FAILED; skipping (detail: {})",
            shardId, detail);
      }
    });
  }

  @Override public boolean isCancelRequested(long shardId) {
    Boolean b = jdbc.queryForObject("SELECT cancel_requested FROM execution_shard WHERE id=?",
        Boolean.class, shardId);
    return b != null && b;
  }

  // ---- Task 3:父汇聚 + FAIL_FAST + 父取消 + DLQ/requeue ----

  @Override public List<ParentAgg> parentsNeedingAggregation() {
    return jdbc.query("""
      SELECT e.id AS id, e.task_id AS task_id FROM execution e
       WHERE e.status='DUE'
         AND EXISTS (SELECT 1 FROM execution_shard s WHERE s.execution_id=e.id
                     AND s.status IN ('SUCCESS','FAILED','CANCELED'))
       ORDER BY e.id""", (rs, i) -> new ParentAgg(rs.getLong("id"), rs.getLong("task_id")));
  }

  @Override public boolean finalizeParent(long parentId, ExecutionStatus terminal, String detail) {
    // 父只 DUE→终态(从不存 RUNNING)。CAS on status='DUE':0 行=已被他方终态/已推进 → 幂等返回 false。
    // tx.execute(callback) 返回 Boolean,保证父 CAS 与父 execution_outcome 原子。
    return tx.execute(s -> {
      int updated = jdbc.update(
          "UPDATE execution SET status=?, finished_at=now() WHERE id=? AND status='DUE'",
          terminal.name(), parentId);
      if (updated == 0) return false;
      jdbc.update("INSERT INTO execution_outcome (execution_id, status, detail) VALUES (?,?,?)",
          parentId, terminal.name(), detail);
      return true;
    });
  }

  @Override public void cancelSiblings(long shardId, String detail) {
    // FAIL_FAST:同父其它 shard(排除自身)。RUNNING 兄弟仅置协作取消信号(留在 RUNNING 等 worker 自检退出);
    // DUE 兄弟直接编 CANCELED(CAS on status='DUE';并发已 claim→RUNNING 的行走上一条 RUNNING 分支)。
    tx.executeWithoutResult(s -> {
      jdbc.update("UPDATE execution_shard SET cancel_requested=true"
          + " WHERE execution_id=(SELECT execution_id FROM execution_shard WHERE id=?)"
          + " AND id<>? AND status='RUNNING'", shardId, shardId);
      jdbc.update("""
        WITH targets AS (
          SELECT id FROM execution_shard
           WHERE execution_id=(SELECT execution_id FROM execution_shard WHERE id=?)
             AND id<>? AND status='DUE')
        , upd AS (UPDATE execution_shard SET status='CANCELED', finished_at=now()
                  WHERE id IN (SELECT id FROM targets) RETURNING id)
        INSERT INTO execution_shard_outcome (shard_id, status, detail)
        SELECT id, 'CANCELED', ? FROM upd""", shardId, shardId, detail);
    });
  }

  @Override public boolean requestCancelParent(long parentId) {
    // 协作取消请求:置位 RUNNING shard 的取消信号(等 worker 自检回写),DUE shard 直编 CANCELED+outcome,
    // 父置 cancel_requested。返回事务后是否仍有 RUNNING shard(即本次是否确有 RUNNING 片被置信号)。
    tx.executeWithoutResult(s -> {
      jdbc.update("UPDATE execution_shard SET cancel_requested=true WHERE execution_id=? AND status='RUNNING'",
          parentId);
      jdbc.update("""
        WITH targets AS (
          SELECT id FROM execution_shard WHERE execution_id=? AND status='DUE')
        , upd AS (UPDATE execution_shard SET status='CANCELED', finished_at=now()
                  WHERE id IN (SELECT id FROM targets) RETURNING id)
        INSERT INTO execution_shard_outcome (shard_id, status, detail)
        SELECT id, 'CANCELED', ? FROM upd""", parentId, "cascade cancel");
      jdbc.update("UPDATE execution SET cancel_requested=true WHERE id=? AND status='DUE'", parentId);
    });
    return hasRunningShard(parentId); // 事务后读
  }

  @Override public void cancelParentImmediate(long parentId) {
    // DUE 父直取消(父终态)+ 全部非终态(RUNNING/DUE)shard 一并 CANCELED+outcome。父 CAS 0 行=父已终态,
    // 不落父 outcome;shard 侧 CTE 对已无非终态片自然 0 行,幂等。
    tx.executeWithoutResult(s -> {
      int updated = jdbc.update(
          "UPDATE execution SET status='CANCELED', finished_at=now() WHERE id=? AND status='DUE'", parentId);
      if (updated == 1) {
        jdbc.update("INSERT INTO execution_outcome (execution_id, status, detail) VALUES (?,?,?)",
            parentId, "CANCELED", "cancel parent");
      }
      jdbc.update("""
        WITH targets AS (
          SELECT id FROM execution_shard WHERE execution_id=? AND status IN ('DUE','RUNNING'))
        , upd AS (UPDATE execution_shard SET status='CANCELED', finished_at=now()
                  WHERE id IN (SELECT id FROM targets) RETURNING id)
        INSERT INTO execution_shard_outcome (shard_id, status, detail)
        SELECT id, 'CANCELED', ? FROM upd""", parentId, "cancel parent");
    });
  }

  @Override public boolean hasRunningShard(long parentId) {
    Integer c = jdbc.queryForObject(
        "SELECT count(*) FROM execution_shard WHERE execution_id=? AND status='RUNNING'",
        Integer.class, parentId);
    return c != null && c > 0;
  }

  @Override public long countDeadLetter() {
    Long c = jdbc.queryForObject("SELECT count(*) FROM execution_shard WHERE status='FAILED' AND dead_letter", Long.class);
    return c == null ? 0 : c;
  }

  @Override public List<Shard> findDeathLetterShards() {
    return findDeathLetterShards(null, Integer.MAX_VALUE, 0);
  }

  /** taskId 过滤经 JOIN execution(s.* 只投影 shard 列,避免与 e 列歧义);无过滤时也带无害 JOIN。 */
  @Override public List<Shard> findDeathLetterShards(Long taskId, int limit, int offset) {
    StringBuilder sql = new StringBuilder(
        "SELECT s.* FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
        + " WHERE s.status='FAILED' AND s.dead_letter");
    List<Object> args = new ArrayList<>();
    if (taskId != null) { sql.append(" AND e.task_id=?"); args.add(taskId); }
    sql.append(" ORDER BY s.id LIMIT ? OFFSET ?");
    args.add(limit); args.add(offset);
    return jdbc.query(sql.toString(), MAP, args.toArray());
  }

  @Override public long countDeathLetterShards(Long taskId) {
    StringBuilder sql = new StringBuilder(
        "SELECT count(*) FROM execution_shard s JOIN execution e ON e.id = s.execution_id"
        + " WHERE s.status='FAILED' AND s.dead_letter");
    List<Object> args = new ArrayList<>();
    if (taskId != null) { sql.append(" AND e.task_id=?"); args.add(taskId); }
    Long c = jdbc.queryForObject(sql.toString(), Long.class, args.toArray());
    return c == null ? 0 : c;
  }

  @Override public boolean requeueShard(long shardId) {
    // FAILED → DUE 并重置 attempt/next_retry_at/dead_letter/cancel_requested(MED-2:不清 cancel 标记会让
    //  先前被协作取消标记、后以真实错误失败的片重排后立即又被判取消)。CAS on status='FAILED':0 行=竞态/非 FAILED → false。
    //  replay_count 自增:手动与自动重放共用本方法,重放即计入项下的自动重放额度消耗。
    final boolean[] ok = {false};
    tx.executeWithoutResult(s -> {
      if (jdbc.update(
          "UPDATE execution_shard SET status='DUE', attempt=0, next_retry_at=NULL, dead_letter=false,"
              + " cancel_requested=false, replay_count=replay_count+1, queued_at=now()"
              + " WHERE id=? AND status='FAILED'", shardId) == 1) {
        jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail) VALUES (?,?,?)",
            shardId, "DUE", "requeue");
        ok[0] = true;
      }
    });
    return ok[0];
  }

  /**
   * DLQ 聚合快照:总量 / 按任务 / 按归一化根因 / 最早一条。
   *
   * <p>根因归一化在 SQL 里做({@code regexp_replace(detail,'[0-9]+','#','g')}):死信日志里的分片号、execution id、
   * 端口、耗时几乎总是变量,不折叠就永远聚合不出「同一根因」。只取每个分片**最近一次** FAILED outcome
   * (DISTINCT ON + created_at/id DESC,与 {@link #findFailureDetailsByShardIds} 同口径),避免老日志把新根因淹没。</p>
   *
   * <p>三查不合成一个 CTE:三个问题各自可走索引,合并反而全表扫。byReason 只留前 8 条 —— 长尾根因单条计数极低,
   * 摊在页面上只是噪音,超过 8 条的剩余量由「其他」隐含。</p>
   */
  @Override public DlqSummary dlqSummary() {
    long total = countDeathLetterShards(null);
    List<DlqSummary.TaskBucket> byTask = jdbc.query("""
        SELECT e.task_id, t.name, count(*) AS n
        FROM execution_shard s
        JOIN execution e ON e.id = s.execution_id
        LEFT JOIN app_task t ON t.id = e.task_id
        WHERE s.status='FAILED' AND s.dead_letter
        GROUP BY e.task_id, t.name
        ORDER BY n DESC, e.task_id""",
        (rs, i) -> new DlqSummary.TaskBucket(rs.getLong(1), rs.getString(2), rs.getLong(3)));
    List<DlqSummary.ReasonBucket> byReason = jdbc.query("""
        WITH dead AS (
          SELECT s.id FROM execution_shard s WHERE s.status='FAILED' AND s.dead_letter
        ), latest AS (
          SELECT DISTINCT ON (o.shard_id) o.shard_id, o.detail
          FROM execution_shard_outcome o JOIN dead d ON d.id = o.shard_id
          WHERE o.status = 'FAILED'
          ORDER BY o.shard_id, o.created_at DESC, o.id DESC
        )
        SELECT left(regexp_replace(coalesce(detail, '(无失败详情)'), '[0-9]+', '#', 'g'), 160) AS reason,
               count(*) AS n
        FROM latest
        GROUP BY 1
        ORDER BY n DESC, reason
        LIMIT 8""",
        (rs, i) -> new DlqSummary.ReasonBucket(rs.getString(1), rs.getLong(2)));
    // 积压起点取 finished_at(分片被判死的时刻);异常数据里偶有 finished_at 缺失,
    // 退到 started_at/queued_at —— 宁可少报几秒,也不要让「最早一条」突然变 null 让页头空掉。
    Instant oldestAt = jdbc.queryForObject(
        "SELECT min(coalesce(finished_at, started_at, queued_at))"
            + " FROM execution_shard WHERE status='FAILED' AND dead_letter",
        Instant.class);
    return new DlqSummary(total, byTask, byReason, oldestAt);
  }

  /**
   * 批量重排死信:一条 UPDATE 处置整组同因分片,而不是前端循环打 N 个单条请求。
   *
   * <p>守卫放在 WHERE 里({@code status='FAILED' AND dead_letter}):批量点击前后若有分片被自动重放循环或别人先处置了,
   * 这里静默跳过,不会把已经在跑的分片重新洗回 DUE(那会让同一个分片被两份租约跑)。RETURNING 拿回真正命中的 id,
   * 调用方据此记审计、算 skipped。DUE outcome 同事务补写,保持与 {@link #requeueShard} 相同的历史语义。</p>
   */
  @Override public List<Long> requeueDeadLetterShards(Collection<Long> shardIds) {
    if (shardIds == null || shardIds.isEmpty()) return List.of();
    List<Long> ids = List.copyOf(new LinkedHashSet<>(shardIds));
    String in = String.join(",", Collections.nCopies(ids.size(), "?"));
    List<Long> done = new ArrayList<>();
    Object[] args = ids.toArray();
    tx.executeWithoutResult(s -> {
      List<Long> hit = jdbc.query(
          "UPDATE execution_shard SET status='DUE', attempt=0, next_retry_at=NULL, dead_letter=false,"
              + " cancel_requested=false, replay_count=replay_count+1, queued_at=now()"
              + " WHERE id IN (" + in + ") AND status='FAILED' AND dead_letter"
              + " RETURNING id",
          (rs, i) -> rs.getLong(1), args);
      if (!hit.isEmpty()) {
        String hitIn = String.join(",", Collections.nCopies(hit.size(), "?"));
        jdbc.update("INSERT INTO execution_shard_outcome (shard_id, status, detail)"
            + " SELECT id, 'DUE', 'requeue' FROM execution_shard WHERE id IN (" + hitIn + ")",
            hit.toArray());
      }
      done.addAll(hit);
    });
    return done;
  }

  @Override public List<DlqReplayCandidate> findDlqReplayCandidates(int limit) {
    // 仅对 enabled AND NOT paused 且 dlq_max_replays>0 的任务取其死信分片;0 上限/暂停/禁用任务不在自动重放之列。
    return jdbc.query(
        "SELECT s.id, s.replay_count, t.dlq_max_replays"
            + " FROM execution_shard s"
            + " JOIN execution e ON e.id = s.execution_id"
            + " JOIN app_task t ON t.id = e.task_id"
            + " WHERE s.status='FAILED' AND s.dead_letter AND t.dlq_max_replays > 0"
            + "   AND t.enabled AND NOT t.paused"
            + " ORDER BY s.id LIMIT ?",
        (rs, row) -> new DlqReplayCandidate(
            rs.getLong("id"), rs.getInt("replay_count"), rs.getInt("dlq_max_replays")),
        limit);
  }

  @Override public boolean discardShard(long shardId) {
    int rows = jdbc.update(
        "DELETE FROM execution_shard WHERE id=? AND status='FAILED' AND dead_letter", shardId);
    return rows > 0;
  }

  @Override public boolean recordResultPayload(long shardId, String ownerWorkerId, String payload) {
    int updated = jdbc.update(
        "UPDATE execution_shard SET result_payload=? WHERE id=? AND worker_id=? AND status='SUCCESS'",
        payload, shardId, ownerWorkerId);
    return updated == 1;
  }
}
