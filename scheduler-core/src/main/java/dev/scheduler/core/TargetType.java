package dev.scheduler.core;

/** 审计目标类型:与 app_audit.target_type 列值一一对应。NONE = 不针对具体资源(控制面自身的 access.denied / audit.archive)。 */
public enum TargetType {
  TASK("task"), EXECUTION("execution"), SHARD("shard"), DAG("dag"), DAG_RUN("dag_run"),
  /** 告警 episode 本身(认领/解除认领的审计目标;app_audit.target_type 无 CHECK 约束,短码安全性由列宽 VARCHAR(16) 兜底)。 */
  ALERT("alert"),
  NONE("none");
  private final String db;
  TargetType(String db) { this.db = db; }
  public String db() { return db; }
}