package dev.scheduler.persistence;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

public class JdbcWorkerRepository implements WorkerRepository {
  private final JdbcTemplate jdbc;

  public JdbcWorkerRepository(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  private static final RowMapper<WorkerRegistration> MAP = (rs, i) -> from(rs);

  private static WorkerRegistration from(ResultSet rs) throws SQLException {
    String refs = rs.getString("refs");
    return new WorkerRegistration(
        rs.getString("id"),
        refs == null || refs.isBlank() ? List.of() : Arrays.asList(refs.split(",")),
        rs.getTimestamp("last_seen").toInstant(),
        rs.getString("status"));
  }

  @Override
  public void upsertHeartbeat(WorkerRegistration w) {
    jdbc.update("INSERT INTO worker (id, refs, last_seen, status) VALUES (?, ?, ?, ?) "
        + "ON CONFLICT (id) DO UPDATE SET refs=EXCLUDED.refs, "
        + "last_seen=EXCLUDED.last_seen, status=EXCLUDED.status",
        w.id(), String.join(",", w.refs()), java.sql.Timestamp.from(w.lastSeen()), w.status());
  }

  @Override
  public void markOffline(String workerId, Instant at) {
    // last_seen 置为 at(极早)→ findAllAlive(now-30s)不再返回本 worker(除非再刷心跳)
    jdbc.update("UPDATE worker SET last_seen = ? WHERE id = ?", java.sql.Timestamp.from(at), workerId);
  }

  @Override
  public void markOfflineBackdated(String workerId, int staleAfterSeconds) {
    // 单一时钟:写侧 now() 与读侧 isAlive 的 now() 同源,不受 JVM/DB 偏斜影响。
    // 回拨量 GREATEST(600, 2×stale):下限 600s 保持「极早」语义,窗被调大(≥600s)时随之放大,
    // 否则极早时间戳落回窗内 → 刚判死的属主立刻复活,与刚通过的活性门自相矛盾。
    jdbc.update("UPDATE worker SET last_seen = now() - make_interval(secs => GREATEST(?, 2 * ?::double precision))"
            + " WHERE id = ?",
        (double) 600L, (double) staleAfterSeconds, workerId);
  }

  @Override
  public List<WorkerRegistration> findAllAlive(Instant lastSeenAtLeast) {
    return jdbc.query("SELECT id, refs, last_seen, status FROM worker "
        + "WHERE status='ALIVE' AND last_seen >= ?", MAP, java.sql.Timestamp.from(lastSeenAtLeast));
  }

  @Override public boolean isAlive(String workerId, int staleAfterSeconds) {
    Integer n = jdbc.queryForObject(
        "SELECT count(*) FROM worker WHERE id=? AND status='ALIVE'"
            + " AND last_seen >= now() - make_interval(secs => ?)",
        Integer.class, workerId, (double) staleAfterSeconds);
    return n != null && n > 0;
  }

  @Override
  public void purgeStale(Instant olderThan) {
    jdbc.update("DELETE FROM worker WHERE last_seen < ?", java.sql.Timestamp.from(olderThan));
  }
}