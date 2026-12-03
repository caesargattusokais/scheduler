// web/src/pages/MetricsPage.tsx
// 指标页 — mono editorial(Corbel 语汇):
// 4 张 KPI 底色节奏(黑/白/浅灰/浅灰) + 按「域」分组的指标网格(队列 / 对账 / 负载)
// + 执行 SLO 快照(延迟标尺 + 每任务吞吐表)。
// 15 个 gauge 不再平铺成 15 张同构小卡(那像计算器键盘),改为「4 个重点 + 3 组语义面板」。
// 数据源:/actuator/prometheus(5s 轮询,gauge 落 20 点历史画趋势)+ /api/v1/metrics/executions(SLO)。
import { useEffect, useState } from 'react';
import { Info, Layers, Server, Waves, type LucideIcon } from 'lucide-react';
import { fetchMetrics, getExecutionSlo } from '../api/client';
import type { ExecutionSlo, ParsedMetric } from '../api/types';
import { useInterval } from '../lib/useInterval';
import { PageHeader } from '../components/ui';

type Agg = 'sum' | 'max' | 'raw';

/** 数值拆分:主数字 + 单位后缀——两级字号排版,避免「45.11s ms」这种单位粘连。 */
interface Fmt { main: string; suffix?: string }

interface MetricDef {
  key: string;
  label: string;
  agg: Agg;
  format: (v: number) => Fmt;
  hint?: string;
  /** 值 > 0 时标红(只给「失败」这类负向指标用)。 */
  negativeWhenPositive?: boolean;
}

const plain = (v: number): Fmt => ({ main: Math.round(v).toLocaleString() });
const secs = (v: number): Fmt => ({ main: v.toFixed(0), suffix: 's' });
const rate = (v: number): Fmt => ({ main: (v * 100).toFixed(1), suffix: '%' });
const latency = (v: number): Fmt =>
  v >= 1000 ? { main: (v / 1000).toFixed(2), suffix: 's' } : { main: String(Math.round(v)), suffix: 'ms' };

/** 顶部 4 张 KPI:最需要一眼看到的四个数。 */
const KPI: MetricDef[] = [
  { key: 'scheduler_active_runs', label: '活跃执行', agg: 'sum', format: plain, hint: 'RUNNING 且租约有效' },
  { key: 'scheduler_execution_completed_1h', label: '1h 完成', agg: 'sum', format: plain, hint: '近 1 小时终态成功' },
  { key: 'scheduler_execution_failed_1h', label: '1h 失败', agg: 'sum', format: plain, hint: '失败 + 超时 + 死信', negativeWhenPositive: true },
  { key: 'scheduler_execution_failure_rate_1h', label: '失败率', agg: 'raw', format: rate, hint: '近 1 小时失败占比' },
];

/** 三组语义面板:队列存量 / 对账动作 / 调度容量。 */
const GROUPS: Array<{ title: string; hint: string; icon: LucideIcon; items: MetricDef[] }> = [
  {
    title: '队列与积压',
    hint: '待调度与待回收的存量',
    icon: Layers,
    items: [
      { key: 'scheduler_due_queue_max_age_seconds', label: 'DUE 最深队龄', agg: 'max', format: secs, hint: '最老待调度分片等了多久' },
      { key: 'scheduler_dlq_depth', label: 'DLQ 深度', agg: 'raw', format: plain, hint: '死信队列存量' },
      { key: 'scheduler_reconcile_backlog', label: '待回收积压', agg: 'raw', format: plain, hint: '属主已死仍 RUNNING' },
      { key: 'scheduler_reconcile_backlog_max_age_seconds', label: '积压最老龄', agg: 'raw', format: secs, hint: '积压中最老一条的年龄' },
    ],
  },
  {
    title: '对账回收 · 近 1h',
    hint: '声明式对账器的动作计数',
    icon: Waves,
    items: [
      { key: 'scheduler_reconcile_timeout_reclaimed_1h', label: '超时回收', agg: 'sum', format: plain, hint: '租约超预算被收回' },
      { key: 'scheduler_reconcile_orphan_reclaimed_1h', label: '孤儿回收', agg: 'sum', format: plain, hint: '属主已死被收回' },
      { key: 'scheduler_reconcile_aggregated_1h', label: '父级汇聚', agg: 'sum', format: plain, hint: '分片全终态触发父级' },
      { key: 'scheduler_reconcile_near_miss_1h', label: '竞态跳过', agg: 'sum', format: plain, hint: 'CAS 落空主动让出' },
    ],
  },
  {
    title: '调度负载',
    hint: '并发与在线容量',
    icon: Server,
    items: [
      { key: 'scheduler_dag_runs_active', label: '活跃 DAG 批次', agg: 'sum', format: plain },
      { key: 'scheduler_worker_active', label: '存活 worker', agg: 'raw', format: plain },
      { key: 'scheduler_execution_latency_p95_ms', label: 'p95 延迟', agg: 'raw', format: latency },
    ],
  },
];

const ALL_DEFS: MetricDef[] = [...KPI, ...GROUPS.flatMap((g) => g.items)];
const HISTORY = 20;

function aggregate(metrics: ParsedMetric[], def: MetricDef): number {
  const hits = metrics.filter((m) => m.name === def.key);
  if (!hits.length) return 0;
  const vals = hits.map((m) => m.value);
  if (def.agg === 'max') return Math.max(...vals);
  if (def.agg === 'raw') return vals[0];
  return vals.reduce((a, b) => a + b, 0);
}

const fmtMs = (v: number) => (v >= 1000 ? `${(v / 1000).toFixed(2)}s` : `${Math.round(v)}ms`);

export default function MetricsPage() {
  const [err, setErr] = useState<string | null>(null);
  /** 每指标保留末 HISTORY 点(5s 轮询追加),用于卡内趋势。 */
  const [hist, setHist] = useState<Record<string, number[]>>({});
  /** 执行 SLO 快照(DB 聚合,与 prometheus 并行拉取)。 */
  const [slo, setSlo] = useState<ExecutionSlo | null>(null);
  const [sampledAt, setSampledAt] = useState<Date | null>(null);

  const tick = async () => {
    try {
      const metrics = await fetchMetrics();
      setHist((prev) => {
        const next: Record<string, number[]> = { ...prev };
        for (const d of ALL_DEFS) {
          next[d.key] = [...(prev[d.key] ?? []), aggregate(metrics, d)].slice(-HISTORY);
        }
        return next;
      });
      setErr(null);
      setSampledAt(new Date());
    } catch (e) {
      setErr(String(e));
    }
    // SLO 拉取失败不阻断 gauge 面板,也不清空上一次快照(避免数字闪成空)。
    try { setSlo(await getExecutionSlo()); } catch { /* 保留旧快照 */ }
  };

  useEffect(() => { void tick(); /* eslint-disable-next-line react-hooks/exhaustive-deps */ }, []);
  useInterval(tick, 5000);

  return (
    <>
      <PageHeader
        title="指标"
        sub="运维 gauge 与执行 SLO · 每 5 秒自动采样"
        actions={
          <span className="kpi-chip">
            <span className={`kpi-dot ${err ? 'bg-red-500' : 'bg-emerald-500'}`} />
            {err ? '采样失败' : sampledAt ? `采样于 ${sampledAt.toLocaleTimeString('zh-CN', { hour12: false })}` : '首次采样中'}
          </span>
        }
      />

      {err && (
        <div className="mb-3.5 flex items-center gap-2 rounded-[14px] border border-red-200 bg-white px-4 py-2.5 text-[12.5px] text-red-700">
          <span className="h-1.5 w-1.5 rounded-full bg-red-500" />
          读取 /actuator/prometheus 失败:{err}
        </div>
      )}

      {/* ============ KPI 行:四底色节奏(黑 / 白 / 浅灰 / 浅灰) ============ */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-4">
        {KPI.map((d, i) => (
          <KpiCard
            key={d.key}
            def={d}
            vals={hist[d.key] ?? []}
            variant={i === 0 ? 'ink' : i === 1 ? 'plain' : 'muted'}
            ring={d.key === 'scheduler_execution_failure_rate_1h'}
          />
        ))}
      </div>

      {/* ============ 语义面板:队列 / 对账 ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 lg:grid-cols-2">
        {GROUPS.slice(0, 2).map((g) => <GroupCard key={g.title} group={g} hist={hist} />)}
      </div>

      {/* ============ 负载(1fr) + 执行 SLO(2.2fr) ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 lg:grid-cols-[1fr_2.2fr]">
        <LoadCard group={GROUPS[2]} hist={hist} />
        <SloPanel slo={slo} />
      </div>
    </>
  );
}

/* ============================ 子组件(纯展示) ============================ */

/** KPI 卡:大数字 + 卡内趋势 + 底部口径。variant 决定底色节奏。 */
function KpiCard({ def, vals, variant, ring }: {
  def: MetricDef;
  vals: number[];
  variant: 'ink' | 'plain' | 'muted';
  ring?: boolean;
}) {
  const last = vals.length ? vals[vals.length - 1] : NaN;
  const f = Number.isNaN(last) ? null : def.format(last);
  const ink = variant === 'ink';
  const base = ink ? 'card-ink' : variant === 'muted' ? 'card-muted' : 'card';
  const warn = def.negativeWhenPositive && !Number.isNaN(last) && last > 0;

  return (
    <div className={`${base} flex min-h-[134px] flex-col p-[18px]`}>
      <div className={`flex items-center gap-1.5 text-[12.5px] font-medium ${ink ? 'text-white/55' : 'text-stone-500'}`}>
        {def.label}
        <Info size={11} className={ink ? 'text-white/25' : 'text-stone-300'} />
      </div>

      <div className="mt-2.5 flex items-end justify-between gap-3">
        <div className="flex items-baseline gap-1">
          <span className={`text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums ${
            warn ? 'text-[color:var(--color-negative)]' : ink ? 'text-white' : 'text-stone-900'}`}>
            {f?.main ?? '—'}
          </span>
          {f?.suffix && (
            <span className={`text-[13px] font-medium ${ink ? 'text-white/45' : 'text-stone-400'}`}>{f.suffix}</span>
          )}
        </div>
        {ring && f
          ? <RateRing rate={Number.isNaN(last) ? null : last} ink={ink} />
          : <Trend vals={vals} className={ink ? 'text-white/40' : 'text-stone-300'} />}
      </div>

      <div className={`card-foot mt-auto text-[11px] ${ink ? 'card-foot-ink text-white/40' : 'text-stone-400'}`}>
        <span>{def.hint}</span>
      </div>
    </div>
  );
}

/** 分组面板:标题 + 2×2 指标网格(顶部发丝线做栏格感,不是空格子)。 */
function GroupCard({ group, hist }: { group: typeof GROUPS[number]; hist: Record<string, number[]> }) {
  const Icon = group.icon;
  return (
    <div className="card p-[22px]">
      <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
        <Icon size={14} className="text-stone-400" />
        {group.title}
        <Info size={11} className="text-stone-300" />
      </div>
      <div className="mt-1 text-[12px] text-stone-500">{group.hint}</div>

      <div className="mt-4 grid grid-cols-2">
        {group.items.map((m, i) => (
          <div
            key={m.key}
            className={`${i >= 2 ? 'border-t border-[color:var(--color-hairline)] pt-3.5' : 'pt-0'} ${
              i % 2 === 0 ? 'pr-4' : 'pl-4'} pb-3.5`}
          >
            <MiniMetric def={m} vals={hist[m.key] ?? []} />
          </div>
        ))}
      </div>
    </div>
  );
}

/** 负载面板:3 个指标竖向排列(label 左、值右),与网格面板形成节奏差异。 */
function LoadCard({ group, hist }: { group: typeof GROUPS[number]; hist: Record<string, number[]> }) {
  const Icon = group.icon;
  return (
    <div className="card flex flex-col p-[22px]">
      <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
        <Icon size={14} className="text-stone-400" />
        {group.title}
        <Info size={11} className="text-stone-300" />
      </div>
      <div className="mt-1 text-[12px] text-stone-500">{group.hint}</div>

      <div className="mt-3 flex flex-1 flex-col justify-center divide-y divide-[color:var(--color-hairline)]">
        {group.items.map((m) => {
          const vals = hist[m.key] ?? [];
          const last = vals.length ? vals[vals.length - 1] : NaN;
          const f = Number.isNaN(last) ? null : m.format(last);
          return (
            <div key={m.key} className="flex items-center justify-between gap-3 py-3">
              <span className="text-[12.5px] font-medium text-stone-500">{m.label}</span>
              <span className="flex items-baseline gap-1">
                <span className="text-[20px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-stone-900">
                  {f?.main ?? '—'}
                </span>
                {f?.suffix && <span className="text-[11.5px] font-medium text-stone-400">{f.suffix}</span>}
              </span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

/** 网格内的小指标:标签 / 大数字 / 极短趋势。边框与内距由外层栅格控制,便于线贯通。 */
function MiniMetric({ def, vals }: { def: MetricDef; vals: number[] }) {
  const last = vals.length ? vals[vals.length - 1] : NaN;
  const f = Number.isNaN(last) ? null : def.format(last);
  const warn = def.negativeWhenPositive && !Number.isNaN(last) && last > 0;
  return (
    <>
      <div className="text-[12px] font-medium text-stone-500">{def.label}</div>
      <div className="mt-2 flex items-end justify-between gap-2">
        <div className="flex items-baseline gap-1">
          <span className={`text-[23px] font-semibold leading-none tracking-[-0.035em] tabular-nums ${
            warn ? 'text-[color:var(--color-negative)]' : 'text-stone-900'}`}>
            {f?.main ?? '—'}
          </span>
          {f?.suffix && <span className="text-[11.5px] font-medium text-stone-400">{f.suffix}</span>}
        </div>
        <Trend vals={vals} className="text-stone-300" />
      </div>
      {def.hint && <div className="mt-2 truncate text-[10.5px] text-stone-400">{def.hint}</div>}
    </>
  );
}

/**
 * 执行 SLO 快照:左侧延迟标尺(P50 实心 / P95 斜纹)+ 右侧每任务吞吐表。
 * perTask 为空时给一句人话空态,不留白板。
 */
function SloPanel({ slo }: { slo: ExecutionSlo | null }) {
  const hours = slo ? Math.max(1, Math.round(slo.windowSeconds / 3600)) : 1;
  return (
    <div className="card flex flex-col p-[22px]">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
            执行 SLO 快照
            <Info size={11} className="text-stone-300" />
          </div>
          <div className="mt-1 text-[12px] text-stone-500">近 {hours} 小时终态执行 · DB 聚合口径</div>
        </div>
        {slo && (
          <div className="flex flex-wrap items-center gap-1.5">
            {[
              { k: '失败', v: slo.recentFailures.failed, bad: true },
              { k: '死信', v: slo.recentFailures.deadLettered, bad: true },
              { k: '超时', v: slo.recentFailures.timedOut, bad: true },
            ].map((c) => (
              <span key={c.k} className="inline-flex items-center gap-1 rounded-full bg-black/[0.045] px-2 py-[3px] text-[11px] text-stone-500">
                {c.k}
                <b className={`font-semibold tabular-nums ${c.v > 0 ? 'text-[color:var(--color-negative)]' : 'text-stone-700'}`}>{c.v}</b>
              </span>
            ))}
          </div>
        )}
      </div>

      {!slo ? (
        <div className="flex flex-1 flex-col justify-center gap-2 py-10">
          <span className="skeleton mx-auto h-3 w-40" />
          <span className="skeleton mx-auto h-3 w-24" />
        </div>
      ) : (
        <div className="mt-5 grid flex-1 grid-cols-1 gap-x-6 gap-y-5 md:grid-cols-2">
          {/* 左:延迟标尺 */}
          <div className="flex flex-col">
            <div className="flex items-start justify-between gap-3">
              <div>
                <div className="text-[11.5px] font-medium text-stone-500">P50 父延迟</div>
                <div className="mt-1.5 text-[22px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-stone-900">
                  {fmtMs(slo.parentLatencyP50Ms)}
                </div>
              </div>
              <div className="text-right">
                <div className="text-[11.5px] font-medium text-stone-500">P95 父延迟</div>
                <div className="mt-1.5 text-[22px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-stone-900">
                  {fmtMs(slo.parentLatencyP95Ms)}
                </div>
              </div>
            </div>
            <LatencyScale p50={slo.parentLatencyP50Ms} p95={slo.parentLatencyP95Ms} />
            <div className="mt-auto flex items-center justify-between border-t border-[color:var(--color-hairline)] pt-3 text-[11.5px] text-stone-400">
              <span className="flex items-center gap-3">
                <span className="flex items-center gap-1.5"><i className="inline-block h-2 w-4 rounded-full bg-[color:var(--color-ink)]" />P50</span>
                <span className="flex items-center gap-1.5">
                  <i className="inline-block h-2 w-4 rounded-full bg-[repeating-linear-gradient(45deg,#9d9b91_0_1px,#efefe8_1px_3px)]" />P95
                </span>
              </span>
              <span>分片均时 <b className="font-semibold tabular-nums text-stone-700">{fmtMs(slo.shardAvgDurationMs)}</b></span>
            </div>
          </div>

          {/* 右:每任务吞吐 + 成功率 */}
          <div className="flex flex-col border-t border-[color:var(--color-hairline)] pt-4 md:border-l md:border-t-0 md:pl-6 md:pt-0">
            <div className="flex items-center justify-between text-[11.5px] text-stone-500">
              <span className="font-medium">任务吞吐 · 成功率</span>
              <span className="text-stone-400">近 {hours}h</span>
            </div>
            {slo.perTask.length === 0 ? (
              <div className="flex flex-1 items-center justify-center py-8 text-center text-[12px] text-stone-400">
                近窗无终态任务
              </div>
            ) : (
              <div className="mt-1.5 flex flex-col divide-y divide-[color:var(--color-hairline)]">
                {slo.perTask.slice(0, 5).map((t) => (
                  <div key={t.taskId} className="flex items-center gap-3 py-[9px]">
                    <span className="min-w-0 flex-1 truncate text-[12.5px] text-stone-700" title={`#${t.taskId} ${t.taskName}`}>
                      <span className="mr-1.5 tabular-nums text-stone-400">#{t.taskId}</span>
                      {t.taskName}
                    </span>
                    <span className="shrink-0 tabular-nums text-[11.5px] text-stone-500">{t.throughput} 次</span>
                    <span className="flex w-[74px] shrink-0 items-center gap-1.5">
                      <i className="h-1 flex-1 overflow-hidden rounded-full bg-black/[0.07]">
                        <b className="block h-full rounded-full bg-[color:var(--color-ink)]"
                          style={{ width: `${Math.min(100, Math.max(0, t.successRate * 100))}%` }} />
                      </i>
                      <b className="w-7 text-right text-[11px] font-medium tabular-nums text-stone-600">
                        {(t.successRate * 100).toFixed(0)}%
                      </b>
                    </span>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

/** 延迟标尺:轨道 + P50 实心段 + P95 斜纹段 + 两根刻度线。 */
function LatencyScale({ p50, p95 }: { p50: number; p95: number }) {
  const W = 320; const H = 46;
  const trackY = 8; const trackH = 11;
  const max = Math.max(p95 * 1.16, p50 * 1.16, 1);
  const x50 = Math.max(3, (p50 / max) * W);
  const x95 = Math.max(3, (p95 / max) * W);
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="mt-4 w-full" role="img" aria-label="父延迟 P50 与 P95 标尺">
      <defs>
        <pattern id="latHatch" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
          <rect width="5" height="5" fill="#f1f1ea" />
          <line x1="0" y1="0" x2="0" y2="5" stroke="#a9a79d" strokeWidth="1.6" />
        </pattern>
      </defs>
      <rect x="0" y={trackY} width={W} height={trackH} rx={trackH / 2} fill="#edede6" />
      <rect x="0" y={trackY} width={x95} height={trackH} rx={trackH / 2} fill="url(#latHatch)" />
      <rect x="0" y={trackY} width={x50} height={trackH} rx={trackH / 2} fill="#131311" />
      <line x1={x50} y1={trackY - 4} x2={x50} y2={trackY + trackH + 4} stroke="#131311" strokeWidth="1" />
      <line x1={x95} y1={trackY - 4} x2={x95} y2={trackY + trackH + 4} stroke="#a9a79d" strokeWidth="1" strokeDasharray="2 2" />
      <text x={Math.min(Math.max(x50, 12), W - 12)} y={H - 4} textAnchor="middle"
        fontSize="9.5" fill="#7b7a71" fontFamily="Inter, sans-serif">P50</text>
      <text x={Math.min(Math.max(x95, 12), W - 12)} y={H - 4} textAnchor="middle"
        fontSize="9.5" fill="#a9a79d" fontFamily="Inter, sans-serif">P95</text>
    </svg>
  );
}

/**
 * 采样趋势:最近 14 个采样点画成 sparkline,末端加实心点标「当前」。
 * 恒定值画一条水平线(读数就是"稳定");但样本 < 3 时一律不画——
 * 只有两点时那条短线会被读成一道划痕/分隔符,不如留白。
 */
function Trend({ vals, className = '' }: { vals: number[]; className?: string }) {
  const view = vals.slice(-14);
  if (view.length < 3) return null;
  const W = 64; const H = 22;
  const max = Math.max(...view);
  const min = Math.min(...view);
  const span = max - min;
  const pts = view.map((v, i) => {
    const x = (i / (view.length - 1)) * W;
    const y = span === 0 ? H / 2 : H - 3 - ((v - min) / span) * (H - 6);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const [lx, ly] = pts[pts.length - 1].split(',');
  return (
    <svg viewBox={`0 0 ${W} ${H}`} className={`h-6 w-[68px] shrink-0 ${className}`} aria-hidden>
      {/* 面积填充:恒定值时也有"一条带子"的量感,不至于读成一道划痕 */}
      <polygon points={`0,${H} ${pts.join(' ')} ${W},${H}`} fill="currentColor" opacity="0.10" />
      <polyline points={pts.join(' ')} fill="none" stroke="currentColor" strokeWidth="1.4"
        strokeLinecap="round" strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
      <circle cx={lx} cy={ly} r="1.6" fill="currentColor" vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

/** 失败率小环:比例类指标用环比柱更直观。 */
function RateRing({ rate: r, ink }: { rate: number | null; ink: boolean }) {
  const R = 14; const C = 2 * Math.PI * R;
  return (
    <svg viewBox="0 0 36 36" className="h-9 w-9 shrink-0">
      <circle cx="18" cy="18" r={R} fill="none" stroke={ink ? 'rgba(255,255,255,0.18)' : '#dcdad0'} strokeWidth="4.5" />
      {r != null && r > 0 && (
        <circle cx="18" cy="18" r={R} fill="none" stroke={r > 0 ? '#c0392b' : '#131311'} strokeWidth="4.5"
          strokeLinecap="round" strokeDasharray={`${Math.min(1, r) * C} ${C}`} transform="rotate(-90 18 18)" />
      )}
    </svg>
  );
}
