package dev.scheduler.server.leader;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * 把选主三态接入 Actuator 健康探针,让「失锁终局降级」可被监控发现。
 *
 * <p>关键设计:<b>只有 DEGRADED 才 DOWN</b>。HA 集群中恰有一个 LEADER、其余 FOLLOWER 是健康态——
 * 若按 isLeader 布尔判定,健康的 follower 会被探针误杀。LEADER/FOLLOWER 均 UP,
 * 仅曾持锁后失锁(需人工重启)报 DOWN 并附原因。
 */
public class LeaderHealthIndicator implements HealthIndicator {
  private final LeaderElection election;

  public LeaderHealthIndicator(LeaderElection election) {
    this.election = election;
  }

  @Override
  public Health health() {
    LeaderElection.State state = election.state();
    Health.Builder b = switch (state) {
      case DEGRADED -> Health.down();
      case LEADER, FOLLOWER -> Health.up();
    };
    b.withDetail("state", state.name());
    if (state == LeaderElection.State.DEGRADED) {
      b.withDetail("reason", election.degradedReason() == null ? "advisory lock lost" : election.degradedReason())
          .withDetail("recovery", "restart required; re-acquisition is intentionally disabled to avoid split-brain");
    }
    return b.build();
  }
}
