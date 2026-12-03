package dev.scheduler.persistence;

import java.time.Instant;
import java.util.List;

/**
 * DLQ 聚合快照(只读投影):一次回答治理页的三个问题 —— 谁在吐死信(byTask)、同一根因占多少(byReason)、
 * 最早一条积压了多久(oldestAt)。逐页翻表看不出这些,分组才是处置决策的起点。
 *
 * <p>byReason 的 reason 已归一化(数字折叠成 #),否则 {@code shard 3 of exec 517} 与 {@code shard 4 of exec 519}
 * 会被当成两个不同根因而无法聚合;它就是"给人看的"摘要,不保证可回查原始 detail。</p>
 */
public record DlqSummary(long total, List<TaskBucket> byTask, List<ReasonBucket> byReason, Instant oldestAt) {

  /** 按任务分桶(死信数量降序);任务被删时 taskName 为 null,前端回落成 {@code 任务 #id}。 */
  public record TaskBucket(long taskId, String taskName, long count) {}

  /** 按归一化根因分桶(数量降序,最多 {@code DlqSummary} 实现里约定的条数)。 */
  public record ReasonBucket(String reason, long count) {}
}
