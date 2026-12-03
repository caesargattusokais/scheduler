/**
 * 状态徽章:把执行/DAG 状态映射为「浅色底 + 深色字」的 pill + 中文文案。
 * 色只用语义:运行中蓝、成功绿、排队/活跃琥珀、失败/死血红、终态灰。
 */
const COLORS: Record<string, string> = {
  RUNNING: 'badge-blue',
  PENDING: 'badge-amber',
  DUE: 'badge-amber',
  SUCCESS: 'badge-green',
  /** 3c:部分成功——达标但存在失败,琥珀(介于成功绿与失败红之间)。 */
  PARTIAL_SUCCESS: 'badge-amber',
  FAILED: 'badge-red',
  CANCELED: 'badge-slate',
  SKIPPED: 'badge-slate',
  ORPHANED: 'badge-violet',
};

/** 枚举 → 中文(未知状态原样透出,保证新状态不炸)。 */
const LABELS: Record<string, string> = {
  RUNNING: '运行中',
  PENDING: '待调度',
  DUE: '待执行',
  SUCCESS: '成功',
  PARTIAL_SUCCESS: '部分成功',
  FAILED: '失败',
  CANCELED: '已取消',
  SKIPPED: '已跳过',
  ORPHANED: '孤立',
};

export default function StatusBadge({ status }: { status: string }) {
  return <span className={`badge ${COLORS[status] ?? 'badge-slate'}`}>{LABELS[status] ?? status}</span>;
}
