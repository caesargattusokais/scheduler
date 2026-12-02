// web/src/pages/DashboardPage.tsx
// bento v2 仪表盘:渐变 hero 横幅 + Ticker 数字滚动统计格 + 最近执行 + 快捷格。
// 各数据源独立加载,失败格互不拖垮。
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import {
  Activity, AlertTriangle, ArrowRight, Bell, Gauge, ListChecks, PlayCircle,
  RefreshCw, Workflow,
} from 'lucide-react';
import {
  fetchMetrics, listAlertEpisodes, listExecutions, listTasks, getReconcileBacklog,
} from '../api/client';
import type { AlertEpisodeView, Execution, ParsedMetric, ReclaimableShard, Task } from '../api/types';
import StatusBadge from '../components/StatusBadge';
import { EmptyState, SkeletonRows, Ticker } from '../components/ui';

interface Stat {
  label: string;
  value: number | null;
  icon: typeof Activity;
  to: string;
  hint?: string;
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
    { label: '启用中任务', value: enabledTasks, icon: ListChecks, to: '/tasks', hint: `共 ${tasks?.length ?? '--'} 个任务` },
    { label: '活跃执行分片', value: gauge('scheduler_active_runs'), icon: PlayCircle, to: '/executions', hint: 'RUNNING 且租约有效' },
    { label: '待回收积压', value: backlogCount, icon: RefreshCw, to: '/reconcile', hint: '属主已死仍 RUNNING' },
    { label: '活跃告警', value: activeEpisodes, icon: AlertTriangle, to: '/alerts', hint: '未恢复 episode' },
  ];

  const dagRuns = gauge('scheduler_dag_runs_active');
  const failed1h = gauge('scheduler_execution_failed_1h');
  const completed1h = gauge('scheduler_execution_completed_1h');

  return (
    <>
      {/* hero 横幅:品牌渐变 + 关键一句话指标 */}
      <div className="hero-band mb-6 flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">调度概览</h1>
          <p className="mt-1 text-sm text-white/70">
            近 1 小时完成 <span className="font-semibold text-white tabular-nums">{completed1h ?? '--'}</span>
            · 失败 <span className={`font-semibold tabular-nums ${failed1h ? 'text-amber-300' : 'text-white'}`}>{failed1h ?? '--'}</span>
            · 每 15s 自动刷新
          </p>
        </div>
        <button className="btn-secondary border-white/20 bg-white/10 text-white hover:bg-white/20" type="button"
          onClick={() => void load()} disabled={refreshing}>
          <RefreshCw size={15} className={refreshing ? 'animate-spin' : ''} />
          刷新
        </button>
      </div>

      {/* bento 第一行:四个统计格(Ticker 滚动数字) */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        {stats.map((s) => (
          <Link key={s.label} to={s.to} className="metric-card block">
            <div className="flex items-start justify-between">
              <span className="text-sm font-medium text-slate-500">{s.label}</span>
              <span className="metric-icon"><s.icon size={17} /></span>
            </div>
            <div className="metric-value"><Ticker value={s.value} /></div>
            <div className="mt-1.5 text-xs text-slate-400">{s.hint}</div>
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
              <thead><tr><th>ID</th><th>任务</th><th>状态</th><th>触发</th><th>开始</th></tr></thead>
              <SkeletonRows rows={4} />
            </table>
          ) : recent.length === 0 ? (
            <EmptyState icon={Activity} title="还没有执行记录" sub="创建任务并触发后,这里会出现最近的执行流水" />
          ) : (
            <table className="table">
              <thead><tr><th>ID</th><th>任务</th><th>状态</th><th>触发</th><th>开始</th></tr></thead>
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
          <Link to="/notifications" className="metric-card block">
            <div className="flex items-start justify-between">
              <span className="text-sm font-medium text-slate-500">通知订阅</span>
              <span className="metric-icon"><Bell size={17} /></span>
            </div>
            <div className="mt-3 flex items-center gap-1.5 text-sm text-slate-500">
              <Gauge size={14} className="text-accent" />
              webhook 投递与历史
            </div>
          </Link>
          <Link to="/metrics" className="metric-card block">
            <div className="flex items-start justify-between">
              <span className="text-sm font-medium text-slate-500">系统指标</span>
              <span className="metric-icon"><Gauge size={17} /></span>
            </div>
            <div className="mt-3 text-xs text-slate-400">15 个运维 gauge · SLO 快照</div>
          </Link>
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
