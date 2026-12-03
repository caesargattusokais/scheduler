package dev.scheduler.core;

import java.time.Instant;

/** 告警对外的展示形状(controller/前端用)。由 JdbcAlertRepository 查询 join target_name 后组装;
 *  resolvedAt/resolvedValue 在 OPEN 时为 null,openedValue 在 OPEN 时非 null。
 *  ackedBy/ackedAt 为人工认领标记(见 V34 迁移):null = 无人认领;
 *  它不影响 status(状态仍由 AlertEngine 独占),只表达「谁在处理」。 */
public record AlertEpisodeView(
    long id, String rule, String targetType, Long targetId, String targetName,
    String severity, String status, String value,
    Instant openedAt, String openedValue, Instant resolvedAt, String resolvedValue,
    String ackedBy, Instant ackedAt) {}
