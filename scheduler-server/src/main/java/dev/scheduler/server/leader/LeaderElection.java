package dev.scheduler.server.leader;

/** 选主状态机:三态而非布尔,供观测面区分「正常 follower」与「曾持锁后失锁的降级节点」。
 *  HA 集群里恰有一个 LEADER,其余 FOLLOWER 是健康态;只有 DEGRADED 需要告警/人工介入。 */
public interface LeaderElection {
  enum State {
    LEADER,   // 本节点独占持锁,调度循环运行
    FOLLOWER, // 启动时未抢到锁(或已主动退位),正常待命
    DEGRADED  // 曾持有锁后失锁:终局降级、不再调度,需重启恢复
  }

  boolean isLeader();

  /** 当前选主状态。默认实现兼容其他实现:仅按 isLeader 二态映射(永不报 DEGRADED)。 */
  default State state() {
    return isLeader() ? State.LEADER : State.FOLLOWER;
  }

  /** 降级原因(仅 DEGRADED 有意义);其余状态返回 null。 */
  default String degradedReason() {
    return null;
  }

  /** 停机/退位时释放本会话持有的 leader 锁(幂等)。滚动发布时让另一副本立即选主。 */
  default void shutdown() {}
}
