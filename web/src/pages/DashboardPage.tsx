// web/src/pages/DashboardPage.tsx
// 概览页 — mono editorial(Corbel 语汇):
// 巨型标题 + 四底色 KPI(黑/白/浅灰/浅灰) + 黑色半圆健康仪表
// + 斜纹执行量柱状图 + 灰度时段热力图 + 执行状态环 + 最近执行。
// 各数据源独立加载,失败格互不拖垮;执行聚合基于最近 500 条记录(真实数据,不造假曲线)。
import { Fragment, useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import {
  Activity, AlertTriangle, ArrowDownRight, ArrowRight, ArrowUpRight, Clock, Info,
  PlayCircle, RefreshCw, TriangleAlert,
} from 'lucide-react';
import {
  fetchMetrics, listAlertEpisodes, listExecutions, listTasks, getReconcileBacklog,
} from '../api/client';
import type { AlertEpisodeView, Execution, ParsedMetric, ReclaimableShard, Task } from '../api/types';
import StatusBadge from '../components/StatusBadge';
import { EmptyState, PageHeader, SkeletonRows, Ticker } from '../components/ui';
import { useInterval } from '../lib/useInterval';

const TREND_DAYS = 12;

export default function DashboardPage() {
  const [tasks, setTasks] = useState<Task[] | null>(null);
  const [recent, setRecent] = useState<Execution[] | null>(null);
  /** 近 500 条执行:趋势/热力/分布的唯一数据源。 */
  const [execs, setExecs] = useState<Execution[] | null>(null);
  const [alerts, setAlerts] = useState<AlertEpisodeView[] | null>(null);
  const [metrics, setMetrics] = useState<ParsedMetric[] | null>(null);
  const [backlog, setBacklog] = useState<ReclaimableShard[] | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [lastLoad, setLastLoad] = useState<Date>(new Date());
  const [period, setPeriod] = useState<7 | 12>(12);

  const load = async () => {
    setRefreshing(true);
    // 各数据源独立失败:一格失败只影响该格(--),不拖垮整页。
    listTasks({ limit: 200 }).then((p) => setTasks(p.items)).catch(() => setTasks(null));
    listExecutions({ limit: 8 }).then((p) => setRecent(p.items)).catch(() => setRecent(null));
    listExecutions({ limit: 500 }).then((p) => setExecs(p.items)).catch(() => setExecs(null));
    listAlertEpisodes().then(setAlerts).catch(() => setAlerts(null));
    fetchMetrics().then(setMetrics).catch(() => setMetrics(null));
    getReconcileBacklog({ limit: 200 }).then((p) => setBacklog(p.items)).catch(() => setBacklog(null));
    setRefreshing(false);
    setLastLoad(new Date());
  };

  useEffect(() => { void load(); }, []);
  // 副标题承诺的 15s 自动刷新(此前只写在文案里没实现)。
  useInterval(() => { void load(); }, 15000);

  const gauge = (name: string) =>
    metrics?.filter((m) => m.name === name).reduce((s, m) => s + m.value, 0) ?? null;
  const enabledTasks = tasks?.filter((t) => t.enabled && !t.paused).length ?? null;
  const activeEpisodes = alerts?.filter((a) => a.status !== 'RESOLVED').length ?? null;
  const backlogCount = backlog?.length ?? null;
  const activeRuns = gauge('scheduler_active_runs');
  const completed1h = gauge('scheduler_execution_completed_1h');
  const failed1h = gauge('scheduler_execution_failed_1h');

  /* ---------- 成功率:优先近 1h gauge;无样本退化为近期终态样本,并如实标注口径 ---------- */
  const total1h = (completed1h ?? 0) + (failed1h ?? 0);
  const rate1h = completed1h != null && failed1h != null && total1h > 0 ? completed1h / total1h : null;
  const { succeeded, failedAll, finishedAll } = useMemo(() => {
    let s = 0; let f = 0;
    for (const e of execs ?? []) {
      if (e.status === 'SUCCEEDED') s += 1;
      else if (e.status === 'FAILED') f += 1;
    }
    return { succeeded: s, failedAll: f, finishedAll: s + f };
  }, [execs]);
  const rateRecent = finishedAll > 0 ? succeeded / finishedAll : null;
  const successRate = rate1h ?? rateRecent;
  const rateScope = rate1h != null ? '近 1 小时' : rateRecent != null ? `近 ${finishedAll} 次终态执行` : '暂无样本';

  /* ---------- 近 N 天执行量(按 startedAt 落本地日期) ---------- */
  const trend = useMemo(() => {
    const now = new Date();
    const buckets = Array.from({ length: TREND_DAYS }, (_, i) => {
      const d = new Date(now);
      d.setDate(now.getDate() - (TREND_DAYS - 1 - i));
      d.setHours(0, 0, 0, 0);
      return { key: ymd(d), label: `${d.getMonth() + 1}/${d.getDate()}`, count: 0 };
    });
    const idx = new Map(buckets.map((b, i) => [b.key, i]));
    for (const e of execs ?? []) {
      const t = e.startedAt ?? e.finishedAt;
      if (!t) continue;
      const i = idx.get(ymd(new Date(t)));
      if (i != null) buckets[i].count += 1;
    }
    return buckets.slice(TREND_DAYS - period);
  }, [execs, period]);
  const trendMax = Math.max(1, ...trend.map((b) => b.count));
  const trendAvg = trend.reduce((s, b) => s + b.count, 0) / Math.max(1, trend.length);

  /* ---------- 7 天 × 4 时段热力图 ---------- */
  const HEAT_ROWS = ['00–06', '06–12', '12–18', '18–24'];
  const HEAT_COLS = ['一', '二', '三', '四', '五', '六', '日'];
  const heat = useMemo(() => {
    const m = Array.from({ length: 4 }, () => Array(7).fill(0) as number[]);
    for (const e of execs ?? []) {
      const t = e.startedAt ?? e.finishedAt;
      if (!t) continue;
      const d = new Date(t);
      m[Math.min(3, Math.floor(d.getHours() / 6))][(d.getDay() + 6) % 7] += 1;
    }
    return m;
  }, [execs]);
  const heatMax = Math.max(1, ...heat.flat());

  /* ---------- 执行状态分布 ---------- */
  const dist = useMemo(() => {
    const c: Record<string, number> = {};
    for (const e of execs ?? []) c[e.status] = (c[e.status] ?? 0) + 1;
    return c;
  }, [execs]);
  const distTotal = Object.values(dist).reduce((a, b) => a + b, 0);
  const donut = [
    { label: '成功', value: dist.SUCCEEDED ?? 0, color: '#131311' },
    { label: '失败', value: dist.FAILED ?? 0, color: '#c0392b' },
    { label: '运行中', value: dist.RUNNING ?? 0, color: '#9d9b91' },
    { label: '其它', value: distTotal - (dist.SUCCEEDED ?? 0) - (dist.FAILED ?? 0) - (dist.RUNNING ?? 0), color: '#dedcd3' },
  ].filter((s) => s.value > 0);

  const dagRuns = gauge('scheduler_dag_runs_active');
  const todayCount = trend.length ? trend[trend.length - 1].count : null;
  const yesterdayCount = trend.length > 1 ? trend[trend.length - 2].count : null;
  const dayDelta = todayCount != null && yesterdayCount != null && yesterdayCount > 0
    ? (todayCount - yesterdayCount) / yesterdayCount : null;

  return (
    <>
      <PageHeader
        title="调度概览"
        sub="调度健康度一览 · 每 15 秒自动刷新"
        actions={
          <>
            <span className="kpi-chip">
              <span className={`kpi-dot ${activeRuns ? 'animate-pulse bg-emerald-500' : 'bg-stone-300'}`} />
              活跃执行 <span className="font-semibold tabular-nums text-stone-900">{activeRuns ?? '--'}</span>
            </span>
            <button className="btn-primary" type="button" onClick={() => void load()} disabled={refreshing}>
              <RefreshCw size={14} className={refreshing ? 'animate-spin' : ''} />
              刷新
            </button>
          </>
        }
      />

      {/* ============ KPI 行:四底色节奏(黑 / 白 / 浅灰 / 浅灰) ============ */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-4">
        {/* ① 黑卡:视觉锚点 */}
        <Link to="/tasks" className="card-ink group flex min-h-[136px] flex-col p-[18px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            启用中任务 <Info size={11} className="text-white/30" />
          </div>
          <div className="mt-2.5 text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
            <Ticker value={enabledTasks} />
          </div>
          <div className="mt-2 flex items-center gap-1.5">
            <span className="text-[11px] font-medium text-white/45">共 {tasks?.length ?? '--'} 个任务</span>
          </div>
          <div className="card-foot card-foot-ink mt-auto text-white/60">
            <span className="transition-colors group-hover:text-white">查看任务</span>
            <ArrowUpRight size={13} className="transition-transform group-hover:-translate-y-0.5 group-hover:translate-x-0.5" />
          </div>
        </Link>

        {/* ② 白卡:今日执行量 + mini 柱条 */}
        <div className="card flex min-h-[136px] flex-col p-[18px]">
          <div className="flex items-center gap-1.5 stat-label">
            今日执行 <Info size={11} className="text-stone-300" />
          </div>
          <div className="mt-2.5 flex items-end justify-between gap-3">
            <div className="stat-value mt-0"><Ticker value={todayCount} /></div>
            <MiniBars data={trend.map((b) => b.count)} />
          </div>
          <div className="mt-2">
            {dayDelta == null ? (
              <span className="stat-delta stat-delta-flat">较昨日 —</span>
            ) : (
              <span className={`stat-delta ${dayDelta >= 0 ? 'stat-delta-up' : 'stat-delta-down'}`}>
                {dayDelta >= 0 ? <ArrowUpRight size={11} /> : <ArrowDownRight size={11} />}
                {Math.abs(dayDelta * 100).toFixed(0)}%
                <span className="font-normal opacity-70">较昨日</span>
              </span>
            )}
          </div>
          <div className="card-foot mt-auto text-stone-400">
            <span>近 {period} 天共 {trend.reduce((s, b) => s + b.count, 0)} 次</span>
            <Link to="/executions" className="text-stone-600 hover:text-stone-900">全部执行 →</Link>
          </div>
        </div>

        {/* ③ 浅灰卡:成功率迷你环 */}
        <div className="card-muted flex min-h-[136px] flex-col p-[18px]">
          <div className="flex items-center gap-1.5 stat-label">
            成功率 <Info size={11} className="text-stone-400" />
          </div>
          <div className="mt-2.5 flex items-center justify-between gap-3">
            <div className="text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-stone-900">
              {successRate == null ? '—' : `${(successRate * 100).toFixed(1)}`}
              {successRate != null && <span className="ml-0.5 text-[16px] font-medium text-stone-400">%</span>}
            </div>
            <MiniRing rate={successRate} />
          </div>
          <div className="mt-2 text-[11px] font-medium text-stone-500">{rateScope}</div>
          <div className="card-foot mt-auto text-stone-400">
            <span>完成 {completed1h ?? '--'} · 失败 {failed1h ?? '--'}</span>
          </div>
        </div>

        {/* ④ 浅灰卡:告警 / 积压 */}
        <div className="card-muted flex min-h-[136px] flex-col p-[18px]">
          <div className="flex items-center gap-1.5 stat-label">
            待处理 <Info size={11} className="text-stone-400" />
          </div>
          <div className="mt-2.5 flex items-baseline gap-3">
            <div className="text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-stone-900">
              {activeEpisodes ?? '—'}
            </div>
            <span className="text-[11.5px] font-medium text-stone-500">活跃告警</span>
          </div>
          <div className="mt-2 flex flex-wrap items-center gap-1.5">
            <span className={`stat-delta ${activeEpisodes ? 'stat-delta-down' : 'stat-delta-up'}`}>
              {activeEpisodes ? <AlertTriangle size={11} /> : <ArrowUpRight size={11} />}
              {activeEpisodes ? '需关注' : '全绿'}
            </span>
            <span className="text-[11px] text-stone-500">积压 {backlogCount ?? '--'}</span>
          </div>
          <div className="card-foot mt-auto text-stone-400">
            <Link to="/alerts" className="text-stone-600 hover:text-stone-900">告警中心 →</Link>
            <Link to="/dlq" className="text-stone-600 hover:text-stone-900">DLQ →</Link>
          </div>
        </div>
      </div>

      {/* ============ 第二行:黑色健康仪表(1/3) + 执行量斜纹柱图(2/3) ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 lg:grid-cols-[1fr_2fr]">
        <div className="card-ink flex flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            系统健康 <Info size={11} className="text-white/30" />
          </div>
          <Gauge rate={successRate} />
          <div className="mt-1 text-center">
            <div className="text-[13px] font-medium text-white">
              {successRate == null ? '暂无样本' : successRate >= 0.99 ? '运行平稳' : successRate >= 0.95 ? '轻微波动' : '需要关注'}
            </div>
            <div className="mt-1 text-[11.5px] leading-relaxed text-white/45">
              {successRate == null
                ? '触发一次任务后,这里会出现健康度'
                : `口径:${rateScope}终态执行的成功占比`}
            </div>
          </div>
          <div className="card-foot card-foot-ink mt-auto text-white/60">
            <Link to="/metrics" className="transition-colors hover:text-white">查看指标</Link>
            <ArrowUpRight size={13} />
          </div>
        </div>

        <div className="card flex flex-col p-[22px]">
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
                执行量 <Info size={11} className="text-stone-300" />
              </div>
              <div className="mt-1 text-[12px] text-stone-500">
                近 {period} 天共 <span className="font-semibold tabular-nums text-stone-800">{trend.reduce((s, b) => s + b.count, 0)}</span> 次 · 均值 {trendAvg.toFixed(1)}/天
              </div>
            </div>
            <div className="seg">
              <button type="button" className={`seg-item${period === 7 ? ' seg-item-active' : ''}`} onClick={() => setPeriod(7)}>近 7 天</button>
              <button type="button" className={`seg-item${period === 12 ? ' seg-item-active' : ''}`} onClick={() => setPeriod(12)}>近 12 天</button>
            </div>
          </div>
          <div className="mt-4 flex-1">
            <TrendChart data={trend.map((b) => ({ label: b.label, count: b.count }))} avg={trendAvg} />
          </div>
          <div className="mt-2 flex items-center justify-between text-[11px] text-stone-400">
            <span className="flex items-center gap-1.5"><Clock size={11} /> 截至 {lastLoad.toLocaleTimeString('zh-CN', { hour12: false })}</span>
            <span className="flex items-center gap-3">
              <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm bg-[color:var(--color-ink)]" />今天</span>
              <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm border border-stone-300 bg-[repeating-linear-gradient(45deg,#cfcdc4_0_1px,#f4f4ef_1px_3px)]" />历史</span>
            </span>
          </div>
        </div>
      </div>

      {/* ============ 第三行:时段热力图(2/3) + 状态分布环(1/3) ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 lg:grid-cols-[2fr_1fr]">
        <div className="card p-[22px]">
          <div className="flex items-start justify-between gap-3">
            <div>
              <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
                执行时段分布 <Info size={11} className="text-stone-300" />
              </div>
              <div className="mt-1 text-[12px] text-stone-500">近 500 次执行 · 按周内星期 × 时段聚合</div>
            </div>
            <div className="flex items-center gap-1.5 text-[10.5px] text-stone-400">
              <span>少</span>
              {['#eceae3', '#cdcbc1', '#9d9b91', '#5c5b54', '#131311'].map((c) => (
                <i key={c} className="inline-block h-3 w-3 rounded-[4px]" style={{ background: c }} />
              ))}
              <span>多</span>
            </div>
          </div>
          <div className="mt-5 grid grid-cols-[34px_repeat(7,1fr)] gap-1.5">
            <div />
            {HEAT_COLS.map((c) => (
              <div key={c} className="pb-1 text-center text-[11px] font-medium text-stone-400">{c}</div>
            ))}
            {heat.map((row, r) => (
              <Fragment key={`row-${r}`}>
                <div className="flex items-center text-[10.5px] tabular-nums text-stone-400">{HEAT_ROWS[r]}</div>
                {row.map((v, c) => (
                  <div key={`${r}-${c}`} className="heat-cell transition-transform duration-150 hover:scale-[1.06]"
                    style={{ background: shade(v, heatMax) }}
                    title={`周${HEAT_COLS[c]} ${HEAT_ROWS[r]} · ${v} 次`} />
                ))}
              </Fragment>
            ))}
          </div>
        </div>

        <div className="card flex flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
            执行状态分布 <Info size={11} className="text-stone-300" />
          </div>
          <div className="mt-1 text-[12px] text-stone-500">近 500 次执行</div>
          {distTotal === 0 ? (
            <EmptyState icon={PlayCircle} title="暂无执行记录" sub="触发任务后这里会出现分布" />
          ) : (
            <>
              <div className="mt-4 flex items-center justify-center">
                <Donut segments={donut} total={distTotal} />
              </div>
              <div className="mt-5 flex flex-col gap-2">
                {donut.map((s) => (
                  <div key={s.label} className="flex items-center gap-2 text-[12px]">
                    <i className="h-2 w-2 shrink-0 rounded-full" style={{ background: s.color }} />
                    <span className="flex-1 text-stone-500">{s.label}</span>
                    <span className="font-medium tabular-nums text-stone-800">{s.value.toLocaleString()}</span>
                  </div>
                ))}
              </div>
            </>
          )}
        </div>
      </div>

      {/* ============ 最近执行 ============ */}
      <div className="mt-3.5 card p-[22px]">
        <div className="mb-3 flex items-center justify-between">
          <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
            <Activity size={14} className="text-stone-400" /> 最近执行
          </div>
          <Link to="/executions" className="flex items-center gap-1 text-[12px] font-medium text-stone-500 hover:text-stone-900">
            全部执行 <ArrowRight size={12} />
          </Link>
        </div>
        {recent === null ? (
          <table className="table">
            <thead><tr><th className="num">ID</th><th>任务</th><th>状态</th><th>触发</th><th>开始</th></tr></thead>
            <SkeletonRows rows={4} />
          </table>
        ) : recent.length === 0 ? (
          <EmptyState icon={Activity} title="还没有执行记录" sub="创建任务并触发后,这里会出现最近的执行流水" />
        ) : (
          <table className="table">
            <thead><tr><th className="num">ID</th><th>任务</th><th>状态</th><th>触发</th><th>开始</th></tr></thead>
            <tbody>
              {recent.map((e) => (
                <tr key={e.id}>
                  <td className="num font-medium text-stone-800">#{e.id}</td>
                  <td className="font-medium text-stone-800">任务 #{e.taskId}</td>
                  <td><StatusBadge status={e.status} /></td>
                  <td className="text-stone-500">attempt {e.attempt}</td>
                  <td className="text-stone-500">{fmt(e.startedAt)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      {/* 未使用的指标接入点:活跃 DAG 批次(保留语义,低调放在页脚行) */}
      <div className="mt-3 flex items-center justify-between px-1 text-[11.5px] text-stone-400">
        <span className="flex items-center gap-4">
          <span className="flex items-center gap-1.5"><TriangleAlert size={11} /> 活跃 DAG 批次 <b className="font-semibold tabular-nums text-stone-700">{dagRuns ?? '--'}</b></span>
          <span>待回收积压 <b className="font-semibold tabular-nums text-stone-700">{backlogCount ?? '--'}</b></span>
        </span>
        <Link to="/dags" className="hover:text-stone-700">工作流 →</Link>
      </div>
    </>
  );
}

/* ============================ 子组件(纯展示) ============================ */

/** YYYY-M-D(本地时区),用于按日分桶。 */
function ymd(d: Date): string {
  return `${d.getFullYear()}-${d.getMonth() + 1}-${d.getDate()}`;
}

/** 热力块灰度阶梯:0 留最浅底,其余按占比四档。 */
function shade(v: number, max: number): string {
  if (!v) return '#eceae3';
  const p = v / max;
  if (p > 0.75) return '#131311';
  if (p > 0.5) return '#5c5b54';
  if (p > 0.25) return '#9d9b91';
  return '#cdcbc1';
}

/** 迷你柱条:近 N 天走势,末根实心黑;0 值留一枚矮灰点,避免"只剩两根竖线"的破碎感。 */
function MiniBars({ data }: { data: number[] }) {
  const max = Math.max(1, ...data);
  const view = data.slice(-8);
  return (
    <div className="flex h-9 items-end gap-[3px]">
      {view.map((v, i) => {
        const isLast = i === view.length - 1;
        const h = v > 0 ? Math.max(8, (v / max) * 36) : 4;
        return (
          <span key={i}
            className={`w-[5px] rounded-full ${isLast ? 'bg-[color:var(--color-ink)]' : v > 0 ? 'bg-stone-300' : 'bg-stone-200'}`}
            style={{ height: `${h}px` }} />
        );
      })}
    </div>
  );
}

/** 迷你环:成功率。 */
function MiniRing({ rate }: { rate: number | null }) {
  const R = 15;
  const C = 2 * Math.PI * R;
  return (
    <svg viewBox="0 0 40 40" className="h-10 w-10 shrink-0">
      <circle cx="20" cy="20" r={R} fill="none" stroke="#d6d4ca" strokeWidth="5" />
      {rate != null && (
        <circle cx="20" cy="20" r={R} fill="none" stroke="var(--color-ink)" strokeWidth="5"
          strokeLinecap="round" strokeDasharray={`${Math.max(0.01, rate) * C} ${C}`}
          transform="rotate(-90 20 20)" />
      )}
    </svg>
  );
}

/**
 * 半圆健康仪表(Corbel 语汇):弧 + 外圈刻度线 + 端点指针 + 中心巨字。
 * rate ∈ [0,1],null 时仅渲染空弧与刻度。
 */
function Gauge({ rate }: { rate: number | null }) {
  const cx = 120; const cy = 116; const r = 92;
  const arc = Math.PI * r;
  const pct = rate == null ? 0 : Math.max(0, Math.min(1, rate));
  const angle = Math.PI * (1 - pct);
  const px = cx + r * Math.cos(angle);
  const py = cy - r * Math.sin(angle);

  return (
    <div className="relative mx-auto mt-3 w-full max-w-[290px]">
      <svg viewBox="0 0 240 150" className="w-full">
        {/* 刻度线:0..100 共 21 根,每 10% 稍长 */}
        {Array.from({ length: 21 }, (_, i) => {
          const a = Math.PI * (1 - i / 20);
          const long = i % 5 === 0;
          const r1 = long ? 100 : 103;
          const r2 = 110;
          return (
            <line key={i}
              x1={cx + r1 * Math.cos(a)} y1={cy - r1 * Math.sin(a)}
              x2={cx + r2 * Math.cos(a)} y2={cy - r2 * Math.sin(a)}
              stroke="rgba(255,255,255,0.22)" strokeWidth={long ? 1.6 : 1} strokeLinecap="round" />
          );
        })}
        {/* 底弧 */}
        <path d={`M ${cx - r} ${cy} A ${r} ${r} 0 0 1 ${cx + r} ${cy}`}
          fill="none" stroke="rgba(255,255,255,0.14)" strokeWidth={10} strokeLinecap="round" />
        {/* 值弧 */}
        {rate != null && (
          <path d={`M ${cx - r} ${cy} A ${r} ${r} 0 0 1 ${cx + r} ${cy}`}
            fill="none" stroke="#fff" strokeWidth={10} strokeLinecap="round"
            strokeDasharray={`${pct * arc} ${arc}`} />
        )}
        {/* 端点指针 */}
        {rate != null && (
          <>
            <circle cx={px} cy={py} r="7.5" fill="#131311" stroke="#fff" strokeWidth="3" />
          </>
        )}
      </svg>
      <div className="pointer-events-none absolute inset-x-0 bottom-[30px] text-center">
        <div className="text-[38px] font-semibold leading-none tracking-[-0.045em] tabular-nums text-white">
          {rate == null ? '—' : (rate * 100).toFixed(1)}
          {rate != null && <span className="ml-0.5 align-top text-[16px] font-medium text-white/50">%</span>}
        </div>
        <div className="mt-1.5 text-[10.5px] uppercase tracking-[0.12em] text-white/35">success rate</div>
      </div>
    </div>
  );
}

/**
 * 执行量柱状图:历史柱用斜纹填充(编辑设计手法),今日柱实心黑;
 * 虚线均值线 + Y 轴网格(4 档)。纯 SVG,无图表库。
 */
function TrendChart({ data, avg }: { data: Array<{ label: string; count: number }>; avg: number }) {
  const W = 720; const H = 212;
  const padL = 34; const padB = 24; const padT = 14;
  const plotW = W - padL - 8;
  const plotH = H - padB - padT;
  const max = Math.max(1, ...data.map((d) => d.count));
  const niceMax = niceCeil(max);
  const slot = plotW / Math.max(1, data.length);
  const barW = Math.min(34, slot * 0.5);
  const y = (v: number) => padT + plotH * (1 - v / niceMax);
  const avgY = y(avg);
  /** 12 根标签会挤,隔一根显示(但最后一根(今天)始终显示)。 */
  const showEvery = data.length > 8 ? 2 : 1;

  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label="执行量趋势">
      <defs>
        <pattern id="hatchBar" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
          <rect width="5" height="5" fill="#f0f0ea" />
          <line x1="0" y1="0" x2="0" y2="5" stroke="#8f8d82" strokeWidth="1.7" />
        </pattern>
      </defs>

      {/* Y 网格 + 刻度 */}
      {[0, 0.25, 0.5, 0.75, 1].map((t) => {
        const v = niceMax * t;
        return (
          <g key={t}>
            <line x1={padL} y1={y(v)} x2={W - 8} y2={y(v)} stroke="#eeeee8" strokeWidth="1" />
            <text x={padL - 8} y={y(v) + 3.5} textAnchor="end" fontSize="10" fill="#a8a69b" fontFamily="Inter, sans-serif">
              {v >= 1000 ? `${(v / 1000).toFixed(1)}k` : Math.round(v)}
            </text>
          </g>
        );
      })}

      {/* 均值虚线(标签靠左,避免被末根柱压住) */}
      {avg > 0 && (
        <g>
          <line x1={padL} y1={avgY} x2={W - 8} y2={avgY} stroke="#8b897e" strokeWidth="1" strokeDasharray="4 4" />
          <text x={padL + 4} y={avgY - 6} fontSize="9.5" fill="#8b897e" fontFamily="Inter, sans-serif">
            均值 {avg.toFixed(1)}
          </text>
        </g>
      )}

      {/* 柱 + X 标签 */}
      {data.map((d, i) => {
        const cx = padL + slot * (i + 0.5);
        const h = Math.max(d.count > 0 ? 2 : 0, plotH * (d.count / niceMax));
        const isLast = i === data.length - 1;
        const showLabel = isLast || i % showEvery === 0;
        return (
          <g key={d.label}>
            {/* 空值也留一根可见基座:让"那天没跑"读得出来,而不是像图表丢数据 */}
            <rect x={cx - barW / 2} y={padT + plotH - Math.max(h, 6)} width={barW} height={Math.max(h, 6)}
              rx={3} fill={isLast ? '#131311' : h > 0 ? 'url(#hatchBar)' : '#e4e4dd'} />
            {showLabel && (
              <text x={cx} y={H - 7} textAnchor="middle" fontSize="10" fill="#a8a69b" fontFamily="Inter, sans-serif">
                {d.label}
              </text>
            )}
          </g>
        );
      })}
    </svg>
  );
}

/** 把最大值向上取整成图友好的刻度(1/1.5/2/2.5/3/4/5/6/8/10 × 10^n),避免柱子只用半屏。 */
function niceCeil(v: number): number {
  if (v <= 4) return 4;
  const exp = Math.floor(Math.log10(v));
  const base = Math.pow(10, exp);
  const n = v / base;
  const step = n <= 1 ? 1 : n <= 1.5 ? 1.5 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 3 ? 3
    : n <= 4 ? 4 : n <= 5 ? 5 : n <= 6 ? 6 : n <= 8 ? 8 : 10;
  return step * base;
}

/**
 * 状态分布环:粗环 + 段间 2px 间隙。
 * 中心显示**总数**而非成功率——此处口径是"近 500 次历史",与顶部近 1h 成功率不同,
 * 写百分比会与之冲突(出现过"75% 成功率"配"0% 成功环"的误导)。
 */
function Donut({ segments, total }: { segments: Array<{ label: string; value: number; color: string }>; total: number }) {
  const R = 54; const C = 2 * Math.PI * R;
  let acc = 0;
  return (
    <div className="relative">
      <svg viewBox="0 0 140 140" className="h-[142px] w-[142px]">
        <circle cx="70" cy="70" r={R} fill="none" stroke="#eeeee8" strokeWidth="22" />
        {segments.map((s) => {
          const len = (s.value / total) * C;
          const el = (
            <circle key={s.label} cx="70" cy="70" r={R} fill="none" stroke={s.color} strokeWidth="22"
              strokeDasharray={`${Math.max(0, len - 2)} ${C - Math.max(0, len - 2)}`}
              strokeDashoffset={-acc} transform="rotate(-90 70 70)" />
          );
          acc += len;
          return el;
        })}
      </svg>
      <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center">
        <div className="text-[21px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-stone-900">
          {total.toLocaleString()}
        </div>
        <div className="mt-1 text-[10px] font-medium uppercase tracking-[0.1em] text-stone-400">次执行</div>
      </div>
    </div>
  );
}

function fmt(iso?: string | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return isNaN(d.getTime()) ? iso : d.toLocaleString('zh-CN', { hour12: false });
}
