/**
 * 时间展示统一格式:后端下发的是 ISO-8601 带微秒 + Z 的字符串,
 * 直接上屏是灾难(`2026-12-03T02:10:13.223175Z`)。这里统一转本地时间。
 */

/** `12-03 10:10:13` — 表格/列表用,紧凑且带秒。 */
export function fmtTime(iso?: string | null): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  const p = (n: number) => String(n).padStart(2, '0');
  return `${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** `2026-12-03 10:10:13` — 详情/审计用,带年份。 */
export function fmtDateTime(iso?: string | null): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  const p = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** 相对时间:`3 分钟前` / `2 小时前` / `昨天 14:20`。 */
export function fmtRelative(iso?: string | null): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d.getTime())) return iso;
  const diff = Date.now() - d.getTime();
  const min = Math.floor(diff / 60000);
  if (min < 1) return '刚刚';
  if (min < 60) return `${min} 分钟前`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${hr} 小时前`;
  if (hr < 48) return `昨天 ${fmtTime(iso).slice(6)}`;
  return fmtTime(iso);
}
