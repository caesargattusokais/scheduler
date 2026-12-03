// web/src/pages/DashboardPage.tsx
// bento v2 仪表盘:渐变 hero 横幅 + Ticker 数字滚动统计格 + 最近执行 + 快捷格。
// 各数据源独立加载,失败格互不拖垮。
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import {
  Activity, AlertTriangle, ArrowRight, Gauge, LayoutDashboard, ListChecks, PlayCircle,
  RefreshCw, RotateCw, TriangleAlert, Workflow,
} from 'lucide-react';
import {
  fetchMetrics, listAlertEpisodes, listExecutions, listTasks, getReconcileBacklog,
} from '../api/client';
import type { AlertEpisodeView, Execution, ParsedMetric, ReclaimableShard, Task } from '../api/types';
import StatusBadge from '../components/StatusBadge';
import { EmptyState, PageHeader, SkeletonRows, Ticker } from '../components/ui';

interface Stat {
  label: string;
  value: number | null;
  icon: typeof Activity;
  to: string;
  hint?: string;
  /** 图标底色:四格用不同语义色,给页面制造节奏。 */
  tint: string;
}

export default function DashboardPage() {
  const [tasks, setTasks] = useState<Task[] | null>(null);
  const [recent, setRecent] = useState<Execution[] | null>(null);
  const [alerts, setAlerts] = useState<AlertEpisodeView[] | null>(null);
  const [metrics, setMetrics] = useState<ParsedMetric[] | null>(null);
  const [backlog, setBacklog] = useState<ReclaimableShard[] | null>(null);
  const [refreshing, setRefreshing] = useState(false);

  const load = async () => {
    setRefreshing(true);
    // 各数据源独立失败:一格失败只影响该格(--),不拖垮整页。
    listTasks({ limit: 200 }).then((p) => setTasks(p.items)).catch(() => setTasks(null));
    listExecutions({ limit: 8 }).then((p) => setRecent(p.items)).catch(() => setRecent(null));
    listAlertEpisodes().then(setAlerts).catch(() => setAlerts(null));
    fetchMetrics().then(setMetrics).catch(() => setMetrics(null));
    getReconcileBacklog({ limit: 200 }).then((p) => setBacklog(p.items)).catch(() => setBacklog(null));
    setRefreshing(false);
  };

  useEffect(() => { void load(); }, []);

  const gauge = (name: string) =>
    metrics?.filter((m) => m.name === name).reduce((s, m) => s + m.value, 0) ?? null;
  const enabledTasks = tasks?.filter((t) => t.enabled && !t.paused).length ?? null;
  const activeEpisodes = alerts?.filter((a) => a.status !== 'RESOLVED').length ?? null;
  const backlogCount = backlog?.length ?? null;

  const stats: Stat[] = [
    { label: '启用中任务', value: enabledTasks, icon: ListChecks, to: '/tasks', hint: `共 ${tasks?.length ?? '--'} 个任务`, tint: 'bg-accent-soft text-accent' },
    { label: '活跃执行分片', value: gauge('scheduler_active_runs'), icon: PlayCircle, to: '/executions', hint: 'RUNNING 且租约有效', tint: 'bg-blue-50 text-blue-600' },
    { label: '待回收积压', value: backlogCount, icon: RefreshCw, to: '/reconcile', hint: '属主已死仍 RUNNING', tint: 'bg-amber-50 text-amber-600' },
    { label: '活跃告警', value: activeEpisodes, icon: AlertTriangle, to: '/alerts', hint: '未恢复 episode', tint: 'bg-red-50 text-red-600' },
  ];

  const dagRuns = gauge('scheduler_dag_runs_active');
  const failed1h = gauge('scheduler_execution_failed_1h');
  const completed1h = gauge('scheduler_execution_completed_1h');

  const QUICK_LINKS = [
    { to: '/executions', label: '执行记录', icon: RotateCw, badge: null as number | null },
    { to: '/dlq', label: '死信队列', icon: TriangleAlert, badge: null as number | null },
    { to: '/reconcile', label: '对账积压', icon: RefreshCw, badge: backlogCount },
    { to: '/alerts', label: '告警中心', icon: AlertTriangle, badge: activeEpisodes },
    { to: '/metrics', label: '系统指标', icon: Gauge, badge: null as number | null },
  ];

  /** 近 1h 成功率:完成 / (完成+失败);无样本 → null(显示 --)。 */
  const total1h = (completed1h ?? 0) + (failed1h ?? 0);
  const successRate = completed1h != null && failed1h != null && total1h > 0 ? completed1h / total1h : null;

  return (
    <>
      <PageHeader icon={LayoutDashboard} title="概览" sub="调度健康度一览 · 每 15s 自动刷新"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <span className="kpi-chip">
              <span className="kpi-dot bg-emerald-500" />
              近 1h 完成 <span className="font-semibold text-slate-900 tabular-nums">{completed1h ?? '--'}</span>
            </span>
            <span className="kpi-chip">
              <span className={`kpi-dot ${failed1h ? 'bg-red-500' : 'bg-stone-300'}`} />
              失败 <span className={`font-semibold tabular-nums ${failed1h ? 'text-red-600' : 'text-slate-900'}`}>{failed1h ?? '--'}</span>
            </span>
            <button className="btn-secondary" type="button" onClick={() => void load()} disabled={refreshing}>
              <RefreshCw size={14} className={refreshing ? 'animate-spin' : ''} />
              刷新
            </button>
          </div>
        } />

      {/* bento 第一行:四个统计格(Ticker 滚动数字) */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {stats.map((s) => (
          <Link key={s.label} to={s.to} className="metric-card block">
            <div className="flex items-start justify-between">
              <span className="text-[13px] font-medium text-stone-500">{s.label}</span>
              <span className={`flex h-8 w-8 items-center justify-center rounded-lg ${s.tint}`}><s.icon size={16} /></span>
            </div>
            <div className="metric-value"><Ticker value={s.value} /></div>
            <div className="mt-1.5 text-[11.5px] text-stone-400">{s.hint}</div>
          </Link>
        ))}
      </div>

      {/* bento 第二行:最近执行(宽) + 侧栏快捷格 */}
      <div className="mt-5 grid grid-cols-1 gap-4 lg:grid-cols-[7fr_3fr]">
        <div className="card card-pad">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-sm font-semibold text-slate-900">
              <Activity size={15} className="text-accent" /> 最近执行
            </h2>
            <Link to="/executions" className="flex items-center gap-1 text-xs font-medium text-accent hover:underline">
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
                    <td className="num font-medium text-slate-800">#{e.id}</td>
                    <td className="font-medium text-slate-800">任务 #{e.taskId}</td>
                    <td><StatusBadge status={e.status} /></td>
                    <td className="text-slate-500">attempt {e.attempt}</td>
                    <td className="text-slate-500">{fmt(e.startedAt)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>

        <div className="flex flex-col gap-4">
          <Link to="/dags" className="metric-card block">
            <div className="flex items-start justify-between">
              <span className="text-sm font-medium text-slate-500">活跃 DAG 批次</span>
              <span className="metric-icon"><Workflow size={17} /></span>
            </div>
            <div className="metric-value"><Ticker value={dagRuns} /></div>
            <div className="mt-1.5 text-xs text-slate-400">PENDING 中的批次</div>
          </Link>
          <div className="metric-card">
            <div className="flex items-start justify-between">
              <span className="text-[13px] font-medium text-stone-500">近 1h 执行成功率</span>
            </div>
            <div className="mt-3.5 flex items-center gap-4">
              <svg viewBox="0 0 72 72" className="h-[68px] w-[68px] shrink-0">
                <circle cx="36" cy="36" r="29" fill="none" stroke="var(--color-accent-soft)" strokeWidth="8" />
                {successRate != null && (
                  <circle cx="36" cy="36" r="29" fill="none" stroke="var(--color-accent)" strokeWidth="8"
                    strokeLinecap="round" strokeDasharray={`${successRate * 182.2} 182.2`}
                    transform="rotate(-90 36 36)" />
                )}
              </svg>
              <div>
                <div className="text-[24px] font-semibold leading-none tracking-tight text-slate-900 tabular-nums">
                  {successRate == null ? '--' : `${(successRate * 100).toFixed(1)}%`}
                </div>
                <div className="mt-1.5 text-[11.5px] leading-relaxed text-stone-400">
                  完成 <span className="font-medium text-slate-600 tabular-nums">{completed1h ?? '--'}</span>
                  · 失败 <span className={`font-medium tabular-nums ${failed1h ? 'text-red-600' : 'text-slate-600'}`}>{failed1h ?? '--'}</span>
                </div>
              </div>
            </div>
            <Link to="/notifications" className="mt-3 flex items-center gap-1 text-[11.5px] font-medium text-accent hover:underline">
              通知订阅与投递历史 <ArrowRight size={11} />
            </Link>
          </div>

          {/* 快捷入口:比孤立指标格更实用,也填充右列视觉密度 */}
          <div className="card px-[18px] py-4">
            <div className="mb-1.5 text-[12px] font-medium text-stone-500">快捷入口</div>
            <div className="flex flex-col">
              {QUICK_LINKS.map((q) => (
                <Link key={q.to} to={q.to}
                  className="group flex items-center gap-2.5 border-b border-stone-100 py-2 text-[13px] text-slate-600 transition-colors last:border-0 hover:text-accent">
                  <q.icon size={14} className="text-stone-400 transition-colors group-hover:text-accent" />
                  <span className="flex-1">{q.label}</span>
                  {q.badge != null && (
                    <span className="rounded-md bg-stone-100 px-1.5 py-0.5 text-[11px] font-medium tabular-nums text-stone-500">{q.badge}</span>
                  )}
                  <ArrowRight size={13} className="text-stone-300 transition-all group-hover:translate-x-0.5 group-hover:text-accent" />
                </Link>
              ))}
            </div>
          </div>
        </div>
      </div>
    </>
  );
}

function fmt(iso?: string | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return isNaN(d.getTime()) ? iso : d.toLocaleString('zh-CN', { hour12: false });
}
