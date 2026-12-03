import { useCallback, useEffect, useState } from 'react';
import {
  getExecutionSummary, listExecutions, getExecutionDetail, cancelExecution, listTasks, rerunExecution,
} from '../api/client';
import { useInterval } from '../lib/useInterval';
import { Execution, ExecutionDetail, ExecutionSummary, Task } from '../api/types';
import StatusBadge from '../components/StatusBadge';
import Pager from '../components/Pager';
import { ChevronRight, RotateCw } from 'lucide-react';
import { Drawer, PageHeader, ReadoutCard } from '../components/ui';
import { fmtTime, fmtRelative } from '../lib/format';

const PAGE_SIZE = 10;
const STATUS_FILTERS: [string, string][] = [
  ['', '全部'], ['SUCCESS', '成功'], ['FAILED', '失败'], ['RUNNING', '运行中'], ['DUE', '排队'],
];
/** hero 状态条:灰度打底,成功/失败/运行中给极淡的语义色——不把整页染成红绿灯。 */
const STATE_COLOR: Record<string, string> = {
  SUCCESS: '#8cab97', FAILED: '#c87970', RUNNING: '#7693a8', DUE: '#c9c9bf',
};
const OTHER_COLOR = '#e4e4dc';
const STATE_ZH: Record<string, string> = {
  SUCCESS: '成功', FAILED: '失败', RUNNING: '运行中', DUE: '排队中',
  CANCELED: '已取消', ORPHANED: '孤立', PARTIAL_SUCCESS: '部分成功',
};

const since = (h: number) => new Date(Date.now() - h * 3600000).toISOString().slice(0, 16);
const duration = (a: string | null, b: string | null) => {
  if (!a || !b) return '—';
  const ms = new Date(b).getTime() - new Date(a).getTime();
  if (ms < 0) return '—';
  if (ms < 1000) return `${ms}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.floor(ms / 60000)}m${Math.round((ms % 60000) / 1000)}s`;
};

export default function ExecutionsPage() {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [taskId, setTaskId] = useState('');
  const [status, setStatus] = useState('');
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [advanced, setAdvanced] = useState(false);
  const [rows, setRows] = useState<Execution[]>([]);
  const [total, setTotal] = useState(0);
  const [offset, setOffset] = useState(0);
  const [err, setErr] = useState<string | null>(null);
  const [detail, setDetail] = useState<ExecutionDetail | null>(null);
  const [summary, setSummary] = useState<ExecutionSummary | null>(null);

  const load = useCallback(async () => {
    try {
      const q = {
        taskId: taskId ? Number(taskId) : undefined,
        status: status || undefined,
        from: from ? new Date(from).toISOString() : undefined,
        to: to ? new Date(to).toISOString() : undefined,
        limit: PAGE_SIZE,
        offset,
      };
      const page = await listExecutions(q);
      setRows(page.items);
      setTotal(page.total);
      setErr(null);
    } catch (e) { setErr(String(e)); }
  }, [taskId, status, from, to, offset]);
  useEffect(() => { load(); }, [load]);
  useInterval(load, 5000);

  const loadSummary = useCallback(() => {
    getExecutionSummary().then(setSummary).catch(() => { /* 快照失败不影响列表 */ });
  }, []);
  useEffect(() => { loadSummary(); }, [loadSummary]);
  useInterval(loadSummary, 15000);

  useEffect(() => {
    listTasks({ limit: 100 }).then((p) => setTasks(p.items)).catch(() => {});
  }, []);

  const openDetail = useCallback(async (id: number) => {
    try { setDetail(await getExecutionDetail(id)); setErr(null); }
    catch (e) { setErr(String(e)); }
  }, []);
  const doCancel = useCallback(async (id: number) => {
    try { await cancelExecution(id); setErr(null); await load(); setDetail(null); }
    catch (e) { setErr(String(e)); }
  }, [load]);
  const doRerun = useCallback(async (id: number) => {
    if (!window.confirm('重跑这一轮会复制其参数新建一轮执行(并溯源 rerun_of),确定?')) return;
    try { await rerunExecution(id); setErr(null); setDetail(null); await load(); }
    catch (e) { setErr(String(e)); }
  }, [load]);

  const taskNameById = new Map(tasks.map((t) => [t.id, t.name]));
  const quickRange = (h: number | null) => {
    setFrom(h === null ? '' : since(h));
    setTo(''); setOffset(0);
  };
  const rangeActive = (h: number) => from !== '' && Date.now() - new Date(from).getTime() <= h * 3600000
    && Date.now() - new Date(from).getTime() > (h - 1) * 3600000;
  const reset = () => { setTaskId(''); setStatus(''); setFrom(''); setTo(''); setOffset(0); };

  // hero 统计:状态分布直接来自服务端快照;成功率口径 = SUCCESS / (SUCCESS + FAILED),不含仍在跑的轮次。
  const byStatus = summary?.byStatus ?? {};
  const ok = byStatus.SUCCESS ?? 0;
  const bad = byStatus.FAILED ?? 0;
  const rate = ok + bad > 0 ? Math.round((ok / (ok + bad)) * 100) : null;
  const stateKeys = Object.keys(byStatus);
  const totalState = stateKeys.reduce((s, k) => s + byStatus[k], 0);

  return (
    <div>
      <PageHeader title="执行" sub="每一轮 = 父执行 + 分片;点任意一行看这一轮到底发生了什么"
        actions={
          <div className="flex items-center gap-2">
            <span className="kpi-chip">当前筛选 <b className="font-semibold tabular-nums text-stone-900">{total.toLocaleString()}</b> 轮</span>
            <button className="btn-secondary" onClick={() => { load(); loadSummary(); }} title="刷新">
              <RotateCw size={13} /> 刷新
            </button>
          </div>
        } />

      {err && <div className="mb-4 rounded-[13px] bg-red-50 px-3.5 py-2.5 text-[12.5px] text-red-700">{err}</div>}

      {/* ============ ① hero + 两张读数卡 ============ */}
      <div className="grid grid-cols-1 gap-3.5 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="text-[12.5px] font-medium text-white/55">累计执行轮次</div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
              {(summary?.total ?? 0).toLocaleString()}
            </span>
            <span className="text-[12.5px] text-white/50">轮</span>
            {summary && <span className="ml-auto rounded-full bg-white/[0.10] px-2 py-[2px] text-[11px] text-white/55">快照 · 15s</span>}
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            {stateKeys.map((k) => (
              <span key={k} className="h-full rounded-full" title={`${k} ${byStatus[k].toLocaleString()} 轮`}
                style={{ width: `${(byStatus[k] / Math.max(1, totalState)) * 100}%`, background: STATE_COLOR[k] ?? OTHER_COLOR }} />
            ))}
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-3.5 gap-y-1 text-[10.5px] text-white/45">
            {stateKeys.slice(0, 5).map((k) => (
              <span key={k} className="flex items-center gap-1">
                <i className="h-1.5 w-1.5 rounded-full" style={{ background: STATE_COLOR[k] ?? OTHER_COLOR }} />
                {k} <b className="font-semibold tabular-nums text-white/70">{byStatus[k].toLocaleString()}</b>
              </span>
            ))}
            {stateKeys.length > 5 && <span className="text-white/30">+{stateKeys.length - 5}</span>}
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>近 24h <b className="font-semibold tabular-nums text-white/75">{(summary?.last24h ?? 0).toLocaleString()}</b> 轮</span>
            <span>按父执行表统计</span>
          </div>
        </div>
        <ReadoutCard label="终态成功率" value={rate === null ? '—' : String(rate)} unit="%"
          foot="口径 SUCCESS / (SUCCESS + FAILED),不含在跑轮次" />
        <ReadoutCard label="近 24 小时" value={(summary?.last24h ?? 0).toLocaleString()} unit="轮"
          foot="按 started_at 落入的时间窗统计" tone="muted" />
      </div>

      {/* ============ ② 筛选:状态分段 + 时间快捷,高级条件折叠 ============ */}
      <div className="mt-3.5 flex flex-wrap items-center gap-2.5">
        <select className="input !h-9 w-[168px]" value={taskId} onChange={(e) => { setTaskId(e.target.value); setOffset(0); }}>
          <option value="">全部任务</option>
          {tasks.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
        </select>
        <div className="seg">
          {STATUS_FILTERS.map(([v, label]) => (
            <button key={v} type="button"
              className={`seg-item ${status === v ? 'seg-item-active' : ''}`}
              onClick={() => { setStatus(v); setOffset(0); }}>{label}</button>
          ))}
        </div>
        <div className="flex items-center gap-1">
          <span className="text-[11.5px] text-stone-400">时间</span>
          <button className={`btn-ghost !h-8 ${!from && !to ? '!bg-black/[0.06] !text-stone-900' : ''}`}
            onClick={() => quickRange(null)}>全部</button>
          {[1, 24, 168].map((h) => (
            <button key={h} className={`btn-ghost !h-8 ${rangeActive(h) ? '!bg-black/[0.06] !text-stone-900' : ''}`}
              onClick={() => quickRange(h)}>{h === 1 ? '近 1h' : h === 24 ? '近 24h' : '近 7d'}</button>
          ))}
        </div>
        <button className="btn-ghost ml-auto !h-8" onClick={() => setAdvanced((v) => !v)}>
          {advanced ? '收起精确时间' : '精确时间'}
        </button>
      </div>
      {advanced && (
        <div className="mt-2 flex flex-wrap items-center gap-2.5 rounded-[16px] border border-[color:var(--color-hairline)] bg-white px-3.5 py-2.5">
          <label className="flex items-center gap-2 text-[11.5px] text-stone-500">从
            <input className="input !h-8" type="datetime-local" value={from} onChange={(e) => { setFrom(e.target.value); setOffset(0); }} />
          </label>
          <label className="flex items-center gap-2 text-[11.5px] text-stone-500">到
            <input className="input !h-8" type="datetime-local" value={to} onChange={(e) => { setTo(e.target.value); setOffset(0); }} />
          </label>
          <button className="btn-ghost ml-auto !h-8" onClick={reset}>清除全部筛选</button>
        </div>
      )}

      {/* ============ ③ 执行列表 ============ */}
      <div className="table-wrap mt-3.5">
        <table className="table">
          <thead>
            <tr>
              <th className="num">轮次</th>
              <th>任务</th>
              <th>状态</th>
              <th className="num">分片</th>
              <th className="num">重试</th>
              <th>发起</th>
              <th className="num">耗时</th>
              <th className="w-[1%]" />
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.id} onClick={() => openDetail(r.id)} className="cursor-pointer">
                <td className="num font-medium tabular-nums text-stone-900">#{r.id}</td>
                <td><span className="font-medium text-stone-800">{taskNameById.get(r.taskId) ?? `任务 #${r.taskId}`}</span>
                  <span className="ml-1.5 text-[11px] text-stone-400">#{r.taskId}</span></td>
                <td><StatusBadge status={r.status} /></td>
                <td className="num tabular-nums">{r.shardCount}</td>
                <td className="num tabular-nums">{r.attempt}</td>
                <td className="whitespace-nowrap text-[12px] text-stone-500" title={fmtTime(r.startedAt)}>
                  {fmtRelative(r.startedAt)}
                </td>
                <td className="num font-mono text-[11.5px] text-stone-500">{duration(r.startedAt, r.finishedAt)}</td>
                <td className="text-stone-300"><ChevronRight size={14} /></td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr><td colSpan={8} className="py-12 text-center text-[12.5px] text-stone-400">
                当前筛选下没有执行记录 —— 换个任务或放宽时间窗
              </td></tr>
            )}
          </tbody>
        </table>
      </div>
      <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />

      {/* ============ ④ 详情抽屉:分片表 + 失败日志 + 重跑/取消 ============ */}
      <Drawer open={detail !== null} onClose={() => setDetail(null)}
        title={detail ? `执行 #${detail.id}` : '执行详情'}
        sub={detail ? `${taskNameById.get(detail.taskId) ?? `任务 #${detail.taskId}`} · ${detail.shardCount} 个分片` : undefined}
        width="720px"
        footer={detail && (
          <div className="flex items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <StatusBadge status={detail.status} />
              {detail.rerunOf != null && (
                <button className="text-[11.5px] text-stone-500 underline decoration-dotted"
                  onClick={() => openDetail(detail.rerunOf!)}>重跑自 #{detail.rerunOf}</button>
              )}
            </div>
            <div className="flex items-center gap-2">
              <button className="btn-secondary" onClick={() => setDetail(null)}>关闭</button>
              {['SUCCESS', 'FAILED', 'CANCELED', 'ORPHANED'].includes(detail.status) && (
                <button className="btn-secondary" onClick={() => doRerun(detail.id)}>重跑这轮</button>
              )}
              <button className="btn-danger" onClick={() => doCancel(detail.id)}>取消执行</button>
            </div>
          </div>
        )}>
        {detail && (
          <div className="space-y-3.5">
            <div className="card p-4">
              <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                {[
                  ['发起', fmtTime(rows.find((r) => r.id === detail.id)?.startedAt ?? null)],
                  ['分片', String(detail.shardCount)],
                  ['派生状态', STATE_ZH[detail.status] ?? detail.status],
                  ['溯源', detail.rerunOf != null ? `#${detail.rerunOf}` : '原始轮'],
                ].map(([k, v]) => (
                  <div key={k}>
                    <div className="text-[10.5px] text-stone-400">{k}</div>
                    <div className="mt-1 truncate text-[12.5px] font-medium text-stone-800" title={v}>{v}</div>
                  </div>
                ))}
              </div>
            </div>
            <div className="card overflow-hidden">
              <div className="border-b border-[color:var(--color-hairline)] px-4 py-2.5 text-[12.5px] font-semibold text-stone-900">
                分片明细
              </div>
              <div className="overflow-x-auto">
                <table className="table">
                  <thead>
                    <tr><th className="num">#</th><th>状态</th><th className="num">重试</th><th>执行者</th><th>失败日志</th></tr>
                  </thead>
                  <tbody>
                    {detail.shards.map((s) => (
                      <tr key={s.id}>
                        <td className="num tabular-nums">{s.shardIndex}</td>
                        <td><StatusBadge status={s.status} />{s.deadLetter && <span className="badge badge-red ml-1">死信</span>}</td>
                        <td className="num tabular-nums">{s.attempt}</td>
                        <td className="text-[11.5px] text-stone-500">{s.workerId ?? '—'}</td>
                        <td className="max-w-[240px]">
                          {s.failureDetail
                            ? <code className="block truncate text-[11px] text-red-700" title={s.failureDetail}>{s.failureDetail}</code>
                            : <span className="text-stone-300">—</span>}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        )}
      </Drawer>
    </div>
  );
}
