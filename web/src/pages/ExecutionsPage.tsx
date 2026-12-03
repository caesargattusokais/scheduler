import { useCallback, useEffect, useState } from 'react';
import { listExecutions, getExecutionDetail, cancelExecution, listTasks, rerunExecution } from '../api/client';
import { useInterval } from '../lib/useInterval';
import { Execution, ExecutionDetail, Task } from '../api/types';
import StatusBadge from '../components/StatusBadge';
import Pager from '../components/Pager';
import { RotateCw } from 'lucide-react';
import { PageHeader } from '../components/ui';
import { fmtTime } from '../lib/format';

const PAGE_SIZE = 10;
const STATUSES = ['DUE', 'RUNNING', 'SUCCESS', 'FAILED', 'ORPHANED', 'CANCELED'];

export default function ExecutionsPage() {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [taskId, setTaskId] = useState('');
  const [status, setStatus] = useState('');
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [rows, setRows] = useState<Execution[]>([]);
  const [total, setTotal] = useState(0);
  const [offset, setOffset] = useState(0);
  const [err, setErr] = useState<string | null>(null);
  const [detail, setDetail] = useState<ExecutionDetail | null>(null);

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
    } catch (e) {
      setErr(String(e));
    }
  }, [taskId, status, from, to, offset]);

  useEffect(() => {
    load();
  }, [load]);
  useInterval(load, 5000);

  useEffect(() => {
    listTasks({ limit: 100 })
      .then((p) => setTasks(p.items))
      .catch(() => {});
  }, []);

  const openDetail = useCallback(async (id: number) => {
    try {
      setDetail(await getExecutionDetail(id));
      setErr(null);
    } catch (e) {
      setErr(String(e));
    }
  }, []);
  const doCancel = useCallback(
    async (id: number) => {
      try {
        await cancelExecution(id);
        setErr(null);
        await load();
        setDetail(null);
      } catch (e) {
        setErr(String(e));
      }
    },
    [load]
  );
  /** M6.5 真重跑:引用这一轮(须终态),复制其 args 新建一轮并溯源。源非终态 → 后端 409。 */
  const doRerun = useCallback(
    async (id: number) => {
      if (!window.confirm('重跑这一轮会复制其参数新建一轮执行(并溯源 rerun_of),确定?')) return;
      try {
        await rerunExecution(id);
        setErr(null);
        setDetail(null); // 回到列表看这一轮 + 新增的重跑轮
        await load();
      } catch (e) {
        setErr(String(e));
      }
    },
    [load]
  );
  // 任务名映射(taskId → name),供列表展示名称。tasks 已为筛选下拉加载。
  const taskNameById = new Map(tasks.map((t) => [t.id, t.name]));
  const apply = () => {
    setOffset(0);
  };
  const reset = () => {
    setTaskId(''); setStatus(''); setFrom(''); setTo(''); setOffset(0);
  };

  return (
    <div>
      <PageHeader icon={RotateCw} title="执行" sub="按任务 / 状态 / 时间窗检索执行记录"
        actions={rows.length > 0 ? <span className="text-sm text-slate-500">显示 {offset + 1}–{offset + rows.length}</span> : undefined} />

      {err && <div className="mb-4 rounded-md border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">{err}</div>}

      <div className="toolbar">
        <label className="field">
          <span className="label">任务</span>
          <select className="input" value={taskId} onChange={(e) => { setTaskId(e.target.value); setOffset(0); }}>
            <option value="">全部</option>
            {tasks.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
          </select>
        </label>
        <label className="field">
          <span className="label">状态</span>
          <select className="input" value={status} onChange={(e) => { setStatus(e.target.value); setOffset(0); }}>
            <option value="">全部</option>
            {STATUSES.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
        </label>
        <label className="field">
          <span className="label">从</span>
          <input className="input" type="datetime-local" value={from} onChange={(e) => { setFrom(e.target.value); setOffset(0); }} />
        </label>
        <label className="field">
          <span className="label">到</span>
          <input className="input" type="datetime-local" value={to} onChange={(e) => { setTo(e.target.value); setOffset(0); }} />
        </label>
        <div className="ml-auto flex items-center gap-2">
          <button className="btn-secondary" onClick={reset}>重置</button>
          <button className="btn-primary" onClick={apply}>应用</button>
        </div>
      </div>

      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th className="num">id</th>
              <th>任务</th>
              <th>状态</th>
              <th className="num">分片</th>
              <th className="num">重试</th>
              <th>开始时间</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.id} onClick={() => openDetail(r.id)} className="cursor-pointer">
                <td className="num">{r.id}</td>
                <td>
                  {taskNameById.get(r.taskId)}
                  <span className="ml-1 text-xs text-slate-400">#{r.taskId}</span>
                </td>
                <td><StatusBadge status={r.status} /></td>
                <td className="num">{r.shardCount}</td>
                <td className="num">{r.attempt}</td>
                <td className="whitespace-nowrap text-xs tabular-nums text-slate-500">{fmtTime(r.startedAt)}</td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr><td colSpan={6} className="py-8 text-center text-slate-400">暂无执行记录</td></tr>
            )}
          </tbody>
        </table>
      </div>

      <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />

      {detail && (
        <div className="card mt-5">
          <div className="flex items-center justify-between border-b border-slate-200 px-4 py-3">
            <div className="flex items-center gap-2 text-sm font-semibold text-slate-900">
              执行详情 #{detail.id}
              <StatusBadge status={detail.status} />
              {detail.rerunOf != null && (
                <span className="text-xs font-normal text-slate-500">· 重跑自 <a className="text-blue-600 hover:underline" onClick={() => openDetail(detail.rerunOf!)}>#{detail.rerunOf}</a></span>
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
          <div className="overflow-x-auto">
            <table className="table">
              <thead>
                <tr>
                  <th className="num">shard</th>
                  <th className="num">idx</th>
                  <th>状态</th>
                  <th className="num">attempt</th>
                  <th>workerId</th>
                  <th>死信</th>
                  <th>失败日志</th>
                </tr>
              </thead>
              <tbody>
                {detail.shards.map((s) => (
                  <tr key={s.id}>
                    <td className="num">{s.id}</td>
                    <td className="num">{s.shardIndex}</td>
                    <td><StatusBadge status={s.status} /></td>
                    <td className="num">{s.attempt}</td>
                    <td className="text-xs text-slate-500">{s.workerId ?? '—'}</td>
                    <td>{s.deadLetter ? <span className="badge badge-red">死信</span> : <span className="text-slate-300">—</span>}</td>
                    <td className="text-xs text-red-700">
                      {s.failureDetail ? <span className="break-words font-mono">{s.failureDetail}</span> : <span className="text-slate-300">—</span>}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}