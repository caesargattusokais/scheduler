import { useEffect, useState } from 'react';
import { fetchMetrics, getExecutionSlo } from '../api/client';
import type { ExecutionSlo, ParsedMetric } from '../api/types';
import { useInterval } from '../lib/useInterval';
import { Gauge } from 'lucide-react';
import { PageHeader } from '../components/ui';

/** 每卡聚合规则:计数类取系列和(DLQ/活跃),最老队龄取最大值。 */
interface CardDef { key: string; label: string; unit?: string; agg: 'sum' | 'max' | 'raw'; nice?: (v: number) => string; }

const CARDS: CardDef[] = [
  { key: 'scheduler_active_runs', label: '活跃执行', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_due_queue_max_age_seconds', label: 'DUE 最深队龄', agg: 'max', nice: (v) => `${v.toFixed(0)}s` },
  { key: 'scheduler_dag_runs_active', label: '活跃 DAG 批次', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_dlq_depth', label: 'DLQ 深度', agg: 'raw', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_worker_active', label: '存活 worker', agg: 'raw', nice: (v) => `${Math.round(v)} 个` },
  { key: 'scheduler_execution_completed_1h', label: '1h 完成', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_execution_failed_1h', label: '1h 失败', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_execution_failure_rate_1h', label: '失败率', agg: 'raw', nice: (v) => `${(v * 100).toFixed(1)}%` },
  { key: 'scheduler_execution_latency_p95_ms', label: 'p95 延迟', agg: 'raw', nice: (v) => `${v >= 1000 ? (v / 1000).toFixed(2) + 's' : Math.round(v) + 'ms'}` },
  { key: 'scheduler_reconcile_timeout_reclaimed_1h', label: '超时回收', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_reconcile_orphan_reclaimed_1h', label: '孤儿回收', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_reconcile_aggregated_1h', label: '父级汇聚', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_reconcile_near_miss_1h', label: '竞态跳过', agg: 'sum', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_reconcile_backlog', label: '待回收积压', agg: 'raw', nice: (v) => String(Math.round(v)) },
  { key: 'scheduler_reconcile_backlog_max_age_seconds', label: '积压最老龄', agg: 'raw', nice: (v) => `${v.toFixed(0)}s` },
];

const HISTORY = 20;

function aggregate(metrics: ParsedMetric[], def: CardDef): number {
  const hits = metrics.filter((m) => m.name === def.key);
  if (!hits.length) return 0;
  const vals = hits.map((m) => m.value);
  if (def.agg === 'max') return Math.max(...vals);
  if (def.agg === 'raw') return vals[0];
  return vals.reduce((a, b) => a + b, 0);
}

function drawPath(vals: number[]): string {
  if (!vals.length) return '';
  const w = 120, h = 24;
  const min = Math.min(...vals), max = Math.max(...vals);
  const span = max - min || 1;
  const denom = vals.length - 1 || 1; // 单样本时 0/0→NaN x,兜底为 1
  return vals.map((v, i) =>
    `${i === 0 ? 'M' : 'L'}${(i / denom) * w},${h - ((v - min) / span) * (h - 4) - 2}`).join(' ');
}

export default function MetricsPage() {
  const [err, setErr] = useState<string | null>(null);
  // 面板数据源路径:每卡保留末 HISTORY 点画 sparkline(5s 轮询追加)
  const [hist, setHist] = useState<Record<string, number[]>>({});
  // 4-2 执行 SLO 快照(DB 聚合,与 /actuator/prometheus 并行拉取)。
  const [slo, setSlo] = useState<ExecutionSlo | null>(null);

  const tick = async () => {
    try {
      const metrics = await fetchMetrics();
      setHist((prev) => {
        const next: Record<string, number[]> = { ...prev };
        for (const c of CARDS) {
          const v = aggregate(metrics, c);
          next[c.key] = [...(prev[c.key] ?? []), v].slice(-HISTORY);
        }
        return next;
      });
      setErr(null);
    } catch (e) { setErr(String(e)); }
    try {
      setSlo(await getExecutionSlo());
    } catch (e) {
      if (err == null) setSlo(null);
    }
  };

  useEffect(() => { tick(); }, []);
  useInterval(tick, 5000);

  const fmtMs = (v: number) => (v >= 1000 ? `${(v / 1000).toFixed(2)}s` : `${Math.round(v)}ms`);

  return (
    <div>
      <PageHeader icon={Gauge} title="指标" sub="15 个运维 + SLI gauge · 每 5s 刷新（数据源 /actuator/prometheus）+ 执行 SLO 快照（/api/v1/metrics/executions）" />

      {err && <div className="mb-4 rounded-md border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">{err}</div>}

      <div className="grid grid-cols-2 gap-3.5 md:grid-cols-3 xl:grid-cols-5">
        {CARDS.map((c) => {
          const vals = hist[c.key] ?? [];
          const last = vals.length ? vals[vals.length - 1] : NaN;
          return (
            <div key={c.key} className="metric-card relative p-4 pb-9">
              <div className="text-[12px] font-medium text-stone-500">{c.label}</div>
              <div className="metric-value mt-2.5 text-[26px]">
                {Number.isNaN(last) ? <span className="text-stone-300">—</span> : c.nice ? c.nice(last) : last}
                {!Number.isNaN(last) && c.unit && <span className="metric-unit">{c.unit}</span>}
              </div>
              {/* sparkline 绝对定位在卡底留白区:高度统一,无数据时也不留洞 */}
              {vals.length > 1 && (
                <div className="pointer-events-none absolute inset-x-4 bottom-3 h-6 text-accent/45">
                  <svg width={120} height={24} viewBox="0 0 120 24" preserveAspectRatio="none" className="h-full w-full">
                    <polyline points={drawPath(vals)} fill="none" stroke="currentColor" strokeWidth={1.5} strokeLinejoin="round" strokeLinecap="round" />
                  </svg>
                </div>
              )}
            </div>
          );
        })}
      </div>

      {slo && (
        <div className="mt-5 grid grid-cols-2 gap-3.5 md:grid-cols-4">
          <div className="metric-card">
            <div className="text-[12px] font-medium text-stone-500">父延迟 p50 · p95</div>
            <div className="metric-value whitespace-nowrap text-[22px]">
              {fmtMs(slo.parentLatencyP50Ms)}<span className="metric-unit"> / {fmtMs(slo.parentLatencyP95Ms)}</span>
            </div>
            <div className="mt-2 text-[11px] text-stone-400">近 {slo.windowSeconds / 3600}h 终态父执行(execution)</div>
          </div>
          <div className="metric-card">
            <div className="text-[12px] font-medium text-stone-500">分片平均时长</div>
            <div className="metric-value text-[22px]">{fmtMs(slo.shardAvgDurationMs)}</div>
            <div className="mt-2 text-[11px] text-stone-400">近窗分片 finished−started</div>
          </div>
          <div className="metric-card">
            <div className="text-[12px] font-medium text-stone-500">近窗失败</div>
            <div className={`metric-value text-[22px] ${slo.recentFailures.failed > 0 ? 'text-red-600' : ''}`}>{slo.recentFailures.failed}</div>
            <div className="mt-2 text-[11px] text-stone-400">死信 {slo.recentFailures.deadLettered} · 超时 {slo.recentFailures.timedOut}</div>
          </div>
          <div className="metric-card">
            <div className="text-[12px] font-medium text-stone-500">任务吞吐 / 成功率</div>
            <div className="metric-value text-[22px]">
              {slo.perTask.length === 0 ? <span className="text-stone-300">—</span> : <>{slo.perTask.reduce((a, t) => a + t.throughput, 0)}<span className="metric-unit">次</span></>}
            </div>
            <div className="mt-2 line-clamp-2 text-[11px] leading-relaxed text-stone-400">
              {slo.perTask.length === 0 ? '近窗无终态任务' : slo.perTask.map((t) =>
                `#${t.taskId} ${t.taskName}:${t.throughput}次 ${(t.successRate * 100).toFixed(0)}%`).join(' · ')}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}