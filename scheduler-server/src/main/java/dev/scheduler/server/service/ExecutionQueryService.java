package dev.scheduler.server.service;

import dev.scheduler.core.Execution;
import dev.scheduler.core.ExecutionStatus;
import dev.scheduler.core.Shard;
import dev.scheduler.persistence.ExecutionRepository;
import dev.scheduler.persistence.ShardRepository;
import dev.scheduler.server.web.Page;
import dev.scheduler.server.web.Paging;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/** 执行读取服务:承载 GET /executions 的原生 SQL 查询与行映射,以及详情(父 header + 其 shard)。只读,无行为改动。 */
public class ExecutionQueryService {

  /** 执行页的聚合快照:总量、近 24h 量、按状态分布、热点任务 top6。
   *  三次简单聚合而非一次 CTE:12k 行量级下差异可忽略,但 SQL 可读且与 list() 共用同一张父表口径。 */
  public record ExecutionSummary(long total, long last24h, Map<String, Long> byStatus,
                                 List<TaskStat> byTask) {}

  /** 热点任务:执行数 top N(供 hero 的「谁在占执行量」堆叠条)。 */
  public record TaskStat(long taskId, long count) {}

  private final JdbcTemplate jdbc;
  private final ExecutionRepository executions;
  private final ShardRepository shards;

  public ExecutionQueryService(JdbcTemplate jdbc, ExecutionRepository executions,
                               ShardRepository shards) {
    this.jdbc = jdbc;
    this.executions = executions;
    this.shards = shards;
  }

  private static final RowMapper<Execution> ROW = (rs, i) -> new Execution(
      rs.getLong("id"), rs.getLong("task_id"),
      ExecutionStatus.valueOf(rs.getString("status")), rs.getString("idempotency_key"),
      rs.getString("args"), rs.getInt("shard_index"), rs.getInt("shard_count"),
      rs.getInt("attempt"), rs.getString("worker_id"),
      rs.getTimestamp("lease_until") != null ? rs.getTimestamp("lease_until").toInstant() : null,
      rs.getTimestamp("next_retry_at") != null ? rs.getTimestamp("next_retry_at").toInstant() : null,
      rs.getTimestamp("started_at") != null ? rs.getTimestamp("started_at").toInstant() : null,
      rs.getTimestamp("finished_at") != null ? rs.getTimestamp("finished_at").toInstant() : null,
      rs.getString("result_payload"), (Long) rs.getObject("rerun_of"));

  /**
   * 执行列表:taskId/status/from/to 可选过滤 + limit/offset 分页,返回 Page{items,total,offset,limit}。
   * 时间窗按 started_at 过滤(Timestamp.from 显式转 timestamptz 参数);确定序为
   * started_at DESC NULLS LAST, id DESC(稳定同毫秒平局)支撑分页/时间窗。
   * limit 默认 100 上限 500,offset 默认 0(经 {@link Paging} 归一)。
   */
  public Page<Execution> list(Long taskId, String status, Instant from, Instant to,
                              Integer limit, Integer offset) {
    Paging p = Paging.of(limit, offset);
    StringBuilder sql = new StringBuilder("SELECT * FROM execution WHERE true");
    StringBuilder cnt = new StringBuilder("SELECT count(*) FROM execution WHERE true");
    List<Object> args = new ArrayList<>();
    List<Object> cntArgs = new ArrayList<>();
    if (taskId != null) { sql.append(" AND task_id=?"); cnt.append(" AND task_id=?"); args.add(taskId); cntArgs.add(taskId); }
    if (status != null && !status.isBlank()) { sql.append(" AND status=?"); cnt.append(" AND status=?"); args.add(status); cntArgs.add(status); }
    if (from != null) { sql.append(" AND started_at >= ?"); cnt.append(" AND started_at >= ?"); args.add(Timestamp.from(from)); cntArgs.add(Timestamp.from(from)); }
    if (to != null) { sql.append(" AND started_at <= ?"); cnt.append(" AND started_at <= ?"); args.add(Timestamp.from(to)); cntArgs.add(Timestamp.from(to)); }
    sql.append(" ORDER BY started_at DESC NULLS LAST, id DESC");
    sql.append(" LIMIT ? OFFSET ?");
    args.add(p.limit());
    args.add(p.offset());
    Long total = jdbc.queryForObject(cnt.toString(), Long.class, cntArgs.toArray());
    return new Page<>(jdbc.query(sql.toString(), ROW, args.toArray()),
        total == null ? 0 : total, p.offset(), p.limit());
  }

  /** 执行页聚合快照。状态计数用 LinkedHashMap 保序(按条数降序),前端据此直接画分布条,不再自己排序。 */
  public ExecutionSummary summary() {
    long total = jdbc.queryForObject("SELECT count(*) FROM execution", Long.class);
    long last24h = jdbc.queryForObject(
        "SELECT count(*) FROM execution WHERE started_at >= now() - interval '24 hours'", Long.class);
    Map<String, Long> byStatus = new LinkedHashMap<>();
    jdbc.query("SELECT status, count(*) c FROM execution GROUP BY status ORDER BY c DESC, status",
        (org.springframework.jdbc.core.RowCallbackHandler) rs ->
            byStatus.put(rs.getString("status"), rs.getLong("c")));
    List<TaskStat> byTask = jdbc.query(
        "SELECT task_id, count(*) c FROM execution GROUP BY task_id ORDER BY c DESC, task_id LIMIT 6",
        (rs, i) -> new TaskStat(rs.getLong("task_id"), rs.getLong("c")));
    return new ExecutionSummary(total, last24h, byStatus, byTask);
  }

  /** 派生控制面展示的父 status:父非终态(DUE/RUNNING)且 ≥1 RUNNING shard → 读作 RUNNING。读取只映射,不写库。 */
  public static ExecutionStatus deriveStatus(Execution parent, List<Shard> shards) {
    ExecutionStatus s = parent.status();
    if ((s == ExecutionStatus.DUE || s == ExecutionStatus.RUNNING)
        && shards.stream().anyMatch(sh -> sh.status() == ExecutionStatus.RUNNING)) {
      return ExecutionStatus.RUNNING;
    }
    return s;
  }

  /** 执行详情:父 header + 其全部分片(按 shard_index 升序)。展示的父 status 为派生值,DB 中父仍存原值。
   *  每个分片补充该分片最近一次 FAILED outcome 的 detail(failureDetail,失败日志;无则为 null)。 */
  public Optional<ExecutionDetail> getDetail(long id) {
    return executions.findById(id).map(parent -> {
      List<Shard> ss = shards.findShards(id);
      Map<Long, String> failed = shards.findFailureDetails(id);
      List<ExecutionDetail.ShardView> views = ss.stream()
          .map(s -> new ExecutionDetail.ShardView(
              s.id(), s.executionId(), s.shardIndex(), s.shardData(), s.status(), s.attempt(),
              s.workerId(), s.leaseUntil(), s.nextRetryAt(), s.cancelRequested(), s.deadLetter(),
              s.startedAt(), s.finishedAt(), s.resultPayload(),
              s.status() == ExecutionStatus.FAILED ? failed.get(s.id()) : null))
          .toList();
      return new ExecutionDetail(id, parent.taskId(), deriveStatus(parent, ss), ss.size(),
          parent.rerunOf(), views);
    });
  }
}
