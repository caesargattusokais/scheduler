package dev.scheduler.worker.registration;

import dev.scheduler.persistence.WorkerRegistration;
import dev.scheduler.persistence.WorkerRepository;
import dev.scheduler.worker.handler.HandlerRegistry;
import java.time.Clock;
import java.time.Instant;

/** 向共享 DB 注册本 worker 并周期心跳:上报服务的 handler refs + 活性。 */
public class WorkerRegistrar {
  private final WorkerRepository repo;
  private final HandlerRegistry registry;
  private final String workerId;
  private final Clock clock;
  private final int staleAfterSeconds;

  public WorkerRegistrar(WorkerRepository repo, HandlerRegistry registry, String workerId, Clock clock,
                         int staleAfterSeconds) {
    this.repo = repo;
    this.registry = registry;
    this.workerId = workerId;
    this.clock = clock;
    this.staleAfterSeconds = staleAfterSeconds;
  }

  /** 自清阈值 = max(60s, 2×staleAfter):既保留原有 60s 下限语义,又不再把调大的活性窗静默压回 60s。
   *  读侧 findExpiredRunning 把「worker 行缺失」判为死,故清理阈值必须严格大于判死窗,否则行先被删、
   *  孤儿提前回收。2× 因子给出与 server 侧 markOfflineBackdated 一致的余量。 */
  public long purgeBackoffSeconds() {
    return Math.max(60L, 2L * staleAfterSeconds);
  }

  public void heartbeat() {
    Instant now = clock.instant();
    repo.upsertHeartbeat(new WorkerRegistration(workerId, registry.refs(), now, "ALIVE"));
    // 自清死行:存活判断全靠读时窗口(findAllAlive),清理阈值必须严格大于判死窗(见 purgeBackoffSeconds)。
    repo.purgeStale(now.minusSeconds(purgeBackoffSeconds()));
  }

  /** 停机排空完成后调用:把 last_seen 置极早,本 worker 立即离开存活视界,在途分片立可他 worker 认领。幂等。 */
  public void deregister() {
    repo.markOffline(workerId, clock.instant().minusSeconds(600));
  }
}