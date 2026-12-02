package dev.scheduler.server.leader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

/**
 * 三态健康探针语义:只有 DEGRADED 才 DOWN。核心回归是 FOLLOWER 必须 UP——
 * HA 集群中健康的 follower 若被判 DOWN,会被编排探针误杀,导致反复重启。
 */
class LeaderHealthIndicatorTest {

  private static LeaderElection fake(LeaderElection.State state) {
    return new LeaderElection() {
      @Override public boolean isLeader() { return state == State.LEADER; }
      @Override public State state() { return state; }
      @Override public String degradedReason() {
        return state == State.DEGRADED ? "advisory lock connection lost: test" : null;
      }
    };
  }

  @Test void leaderIsUp() {
    var health = new LeaderHealthIndicator(fake(LeaderElection.State.LEADER)).health();
    assertEquals(Status.UP, health.getStatus());
    assertEquals("LEADER", health.getDetails().get("state"));
    assertFalse(health.getDetails().containsKey("reason"));
  }

  @Test void healthyFollowerIsUp_notMistakenForDegraded() {
    var health = new LeaderHealthIndicator(fake(LeaderElection.State.FOLLOWER)).health();
    assertEquals(Status.UP, health.getStatus(), "健康的 follower 必须 UP,否则 HA 副本会被探针误杀");
    assertEquals("FOLLOWER", health.getDetails().get("state"));
    assertFalse(health.getDetails().containsKey("reason"));
  }

  @Test void degradedIsDownWithReasonAndRecoveryHint() {
    var health = new LeaderHealthIndicator(fake(LeaderElection.State.DEGRADED)).health();
    assertEquals(Status.DOWN, health.getStatus());
    assertEquals("DEGRADED", health.getDetails().get("state"));
    assertEquals("advisory lock connection lost: test", health.getDetails().get("reason"));
    assertTrue(String.valueOf(health.getDetails().get("recovery")).contains("restart"));
  }

  @Test void defaultStateFallsBackToBoolean_forOtherImplementations() {
    LeaderElection leader = () -> true;
    LeaderElection follower = () -> false;
    assertEquals(LeaderElection.State.LEADER, leader.state());
    assertEquals(LeaderElection.State.FOLLOWER, follower.state());
  }
}
