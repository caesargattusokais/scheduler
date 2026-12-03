import { FormEvent, useCallback, useEffect, useMemo, useState } from 'react';
import {
  createTask, deleteTask, listEventRoutes, listHandlerRefs, listTasks, pauseTask, resumeTask, triggerTask, updateTask,
} from '../api/client';
import type { CreateTaskRequest, Task } from '../api/types';
import CronEditor from '../components/CronEditor';
import Pager from '../components/Pager';
import { useInterval } from '../lib/useInterval';
import { LayoutGrid } from 'lucide-react';
import { PageHeader } from '../components/ui';

const PAGE_SIZE = 10;

const EMPTY: CreateTaskRequest = {
  name: '', handlerRef: '', cron: '0 */5 * * * *', shardCount: 1,
  timeoutSeconds: 300, maxRetries: 0, backoffMs: 1000, maxActiveConcurrent: 8,
  timezone: 'UTC',
  successPolicyType: undefined, successPolicyValue: undefined,
  progressTimeoutSeconds: undefined,
};

type TrigType = 'cron' | 'interval' | 'event';

const CRON_DEFAULT = '0 */5 * * * *';

export default function TasksPage() {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [total, setTotal] = useState(0);
  const [name, setName] = useState('');
  const [paused, setPaused] = useState('');
  const [offset, setOffset] = useState(0);
  const [handlerRefs, setHandlerRefs] = useState<string[]>([]);
  const [form, setForm] = useState<CreateTaskRequest>(EMPTY);
  const [editId, setEditId] = useState<number | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [trigType, setTrigType] = useState<TrigType>('cron');
  const [routePick, setRoutePick] = useState(''); // 事件路由下拉的暂存选中值(选中即加入标签并复位)
  const [routeOptions, setRouteOptions] = useState<string[]>([]); // 系统真实出现过的 route key 候选
  const [showForm, setShowForm] = useState(false); // 新建/编辑表单折叠:默认收起,表格优先

  const refresh = useCallback(() => {
    listTasks({
      name: name || undefined,
      paused: paused === '' ? undefined : paused === 'true',
      limit: PAGE_SIZE,
      offset,
    }).then((page) => { setTasks(page.items); setTotal(page.total); })
      .catch((e) => setErr(String(e)));
  }, [name, paused, offset]);
  useEffect(() => { refresh(); }, [refresh]);
  useInterval(refresh, 5000);

  // 后台枚举已注册 handler,并给新建任务一个默认值(编辑保留任务自身 ref)。
  useEffect(() => {
    listHandlerRefs().then((refs) => {
      setHandlerRefs(refs);
      setForm((f) => (f.handlerRef === '' ? { ...f, handlerRef: refs[0] ?? '' } : f));
    }).catch((e) => setErr(String(e)));
  }, []);

  // 事件路由下拉候选 = 系统真实出现过的 route key(去重)。
  useEffect(() => {
    listEventRoutes().then(setRouteOptions).catch(() => { /* 候选拉不到只是默认空,不影响任务表单 */ });
  }, []);

  async function handleSubmit(e: FormEvent) {
    e.preventDefault();
    try {
      if (editId === null) await createTask(form);
      else await updateTask(editId, { ...form, paused: tasks.find((t) => t.id === editId)?.paused });
      setForm(EMPTY); setEditId(null); setErr(null); setShowForm(false); refresh();
    } catch (x) { setErr(String(x)); }
  }
  function beginEdit(t: Task) {
    setEditId(t.id);
    setShowForm(true);
    // 触发时钟三选一:cron 非空 → cron;intervalSeconds 非空 → interval;否则事件触发(eventRoutes 非空)。
    setTrigType(t.cron ? 'cron' : t.intervalSeconds ? 'interval' : 'event');
    setForm({ name: t.name, handlerRef: t.handlerRef, cron: t.cron, shardCount: t.shardCount,
      timeoutSeconds: t.timeoutSeconds, maxRetries: t.maxRetries, backoffMs: t.backoffMs,
      retryableFailurePattern: t.retryableFailurePattern ?? undefined, maxActiveConcurrent: t.maxActiveConcurrent,
      timezone: t.timezone, intervalSeconds: t.intervalSeconds, eventRoutes: t.eventRoutes ?? [],
      successPolicyType: t.successPolicyType ?? undefined, successPolicyValue: t.successPolicyValue ?? undefined,
      progressTimeoutSeconds: t.progressTimeoutSeconds ?? undefined });
  }
  async function act(fn: () => Promise<unknown>) {
    try { await fn(); setErr(null); refresh(); } catch (x) { setErr(String(x)); }
  }
  /** 删除任务(仅无子记录可删):确认后调 DELETE;后端 409(有执行/DAG 引用)会以 err 呈现。 */
  async function doDelete(t: Task) {
    if (!window.confirm(`删除任务「${t.name}」(#${t.id})? 该任务须无执行记录且未被任何 DAG 引用。`)) return;
    try {
      await deleteTask(t.id);
      if (editId === t.id) { setEditId(null); setForm(EMPTY); }
      setErr(null); refresh();
    } catch (x) { setErr(String(x)); }
  }

  const field = (key: keyof CreateTaskRequest, label: string, type = 'text') => (
    <label className="field">
      <span className="label">{label}</span>
      <input className="input" type={type} value={String(form[key] ?? '')}
        onChange={(e) => setForm({ ...form, [key]: type === 'number' ? +e.target.value : e.target.value })} />
    </label>
  );

  // HandlerRef 下拉选项 = 已注册 refs ∪ 当前值(旧任务若引用已注销的 ref,仍保留可提交,不强制改坏)。
  const handlerOptions = useMemo(
    () => [...new Set([...handlerRefs, ...(form.handlerRef ? [form.handlerRef] : [])])],
    [handlerRefs, form.handlerRef],
  );

  return (
    <div>
      <PageHeader icon={LayoutGrid} title="任务" sub="任务定义、手动触发与单任务重跑"
        actions={
          <div className="flex items-center gap-2">
            {total > 0 && <span className="kpi-chip">共 <span className="font-semibold text-slate-900">{total}</span> 个任务</span>}
            <button className="btn-primary" type="button"
              onClick={() => { setShowForm((v) => !v); if (showForm) { setForm(EMPTY); setEditId(null); } }}>
              {showForm ? '收起表单' : '+ 新建任务'}
            </button>
          </div>
        } />

      {err && <div className="mb-4 rounded-md border border-red-200 bg-red-50 px-3 py-2 text-sm text-red-700">{err}</div>}

      <div className="toolbar">
        <label className="field">
          <span className="label">名称</span>
          <input className="input" placeholder="搜索名称…" value={name}
            onChange={(e) => { setName(e.target.value); setOffset(0); }} />
        </label>
        <label className="field">
          <span className="label">状态</span>
          <select className="input" value={paused} onChange={(e) => { setPaused(e.target.value); setOffset(0); }}>
            <option value="">全部</option>
            <option value="true">暂停</option>
            <option value="false">启用</option>
          </select>
        </label>
        {/* 右侧收口:筛选有变动时才给「清空」,否则只显示计数——避免工具栏后半段空荡 */}
        <div className="ml-auto flex items-center gap-2 pb-0.5">
          <span className="text-[12px] text-stone-400">共 <span className="font-medium tabular-nums text-stone-600">{total}</span> 个任务</span>
          {(name !== '' || paused !== '') && (
            <button type="button" className="btn-ghost h-7" onClick={() => { setName(''); setPaused(''); setOffset(0); }}>
              清空筛选
            </button>
          )}
        </div>
      </div>

      {(showForm || editId !== null) && (
      <form onSubmit={handleSubmit} className="card mb-4 p-4 page-fade">
        <h2 className="mb-3 text-[13px] font-semibold text-slate-900">
          {editId === null ? '新建任务' : `编辑任务 #${editId}`}
        </h2>
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
          {field('name', '名称')}
          <label className="field">
            <span className="label">HandlerRef</span>
            <select className="input" value={form.handlerRef || ''}
              onChange={(e) => setForm({ ...form, handlerRef: e.target.value })}>
              {handlerOptions.length === 0 && <option value="">— 无已注册 handler —</option>}
              {handlerOptions.map((ref) => <option key={ref} value={ref}>{ref}</option>)}
            </select>
          </label>
          {field('shardCount', '分片数', 'number')}
          {field('timeoutSeconds', '超时 (s)', 'number')}
          {field('maxRetries', '重试次数', 'number')}
          {field('backoffMs', '退避 (ms)', 'number')}
          {field('maxActiveConcurrent', '最大并发', 'number')}
          {field('progressTimeoutSeconds', '进度预算 (s)', 'number')}
        </div>
        {/* 3c 部分成功策略:类型选择后出现阈值输入;空类型(null)=全部成功才算成功(旧全成/全败语义)。
          RATIO_PERCENT 值∈[1,99]、MIN_SUCCESS≥1、MAX_FAILURES≥0,与后端 checkDefinition 白名单一致。 */}
        <div className="mt-3 grid grid-cols-1 gap-3 sm:grid-cols-4">
          <label className="field">
            <span className="label">成功策略</span>
            <select className="input" value={form.successPolicyType ?? ''}
              onChange={(e) => setForm({
                ...form, successPolicyType: e.target.value || undefined,
                // 切换类型时重置阈值到该类型合法起点(避免留历史越界值被后端 400)。
                successPolicyValue: e.target.value === 'MAX_FAILURES' ? 0
                  : e.target.value === 'MIN_SUCCESS' ? 1
                  : e.target.value === 'RATIO_PERCENT' ? 100 : undefined,
              })}>
              <option value="">全成/全败</option>
              <option value="RATIO_PERCENT">成功占比 %</option>
              <option value="MIN_SUCCESS">至少成功(分片)</option>
              <option value="MAX_FAILURES">最多可失败(分片)</option>
            </select>
          </label>
          {form.successPolicyType && (
            <label className="field">
              <span className="label">阈值</span>
              <input className="input" type="number"
                min={form.successPolicyType === 'MAX_FAILURES' ? 0 : 1}
                max={form.successPolicyType === 'RATIO_PERCENT' ? 99 : undefined}
                value={form.successPolicyValue ?? ''}
                onChange={(e) => setForm({ ...form, successPolicyValue: e.target.value === '' ? undefined : +e.target.value })} />
            </label>
          )}
        </div>
        {/* 3a/3b 触发时钟:任务须恰具其一——cron、间隔秒、或事件路由(非空);时区仅解释 cron(默认 UTC) */}
          <div className="mt-3">
            <div className="mb-2 flex flex-wrap items-center gap-3 text-xs text-slate-600">
              <span className="shrink-0 text-slate-400">触发方式</span>
              <select className="input w-40" value={trigType}
                onChange={(e) => {
                  const v = e.target.value as TrigType;
                  setTrigType(v);
                  setForm((f) => v === 'cron' ? { ...f, cron: f.cron ?? CRON_DEFAULT, intervalSeconds: null, eventRoutes: [] }
                    : v === 'interval' ? { ...f, cron: null, intervalSeconds: f.intervalSeconds ?? 60, eventRoutes: [] }
                    : { ...f, cron: null, intervalSeconds: null, eventRoutes: f.eventRoutes && f.eventRoutes.length ? f.eventRoutes : ['order.created'] });
                }}>
                <option value="cron">Cron</option>
                <option value="interval">间隔 (秒)</option>
                <option value="event">事件</option>
              </select>
              <label className="inline-flex items-center gap-1">
                <span className="text-slate-400">时区</span>
                <input className="input w-40 font-mono" value={form.timezone ?? 'UTC'}
                  onChange={(e) => setForm({ ...form, timezone: e.target.value })} />
              </label>
            </div>
            {trigType === 'interval' ? (
              <label className="field">
                <span className="label">间隔 (秒)</span>
                <input type="number" min={1} className="input" value={form.intervalSeconds ?? ''}
                  onChange={(e) => setForm({ ...form, intervalSeconds: Math.max(1, Number(e.target.value || 0)) })} />
              </label>
            ) : trigType === 'event' ? (
              <label className="field">
                <span className="label">事件路由 (入站事件据此触发、每事件一轮;可多选)</span>
                {form.eventRoutes && form.eventRoutes.length > 0 && (
                  <div className="mb-1.5 flex flex-wrap items-center gap-1.5">
                    {form.eventRoutes.map((r) => (
                      <span key={r} className="inline-flex items-center gap-1 rounded-md bg-accent-soft px-2 py-0.5 font-mono text-[11px] text-accent">
                        {r}
                        <button type="button" className="text-accent/50 hover:text-accent-strong" title={`移除 ${r}`}
                          onClick={() => setForm({ ...form, eventRoutes: form.eventRoutes!.filter((x) => x !== r) })}>✕</button>
                      </span>
                    ))}
                  </div>
                )}
                <select className="input font-mono" value={routePick}
                  onChange={(e) => {
                    const v = e.target.value;
                    setRoutePick(''); // 选中即消费:复位占位,避免同一项无法再次选择
                    if (!v) return;
                    if (v === '__custom__') {
                      const custom = window.prompt('输入自定义 route key:');
                      const trimmed = custom?.trim();
                      if (!trimmed) return;
                      if (!(form.eventRoutes ?? []).includes(trimmed)) {
                        setForm({ ...form, eventRoutes: [...(form.eventRoutes ?? []), trimmed] });
                      }
                      return;
                    }
                    if (!(form.eventRoutes ?? []).includes(v)) {
                      setForm({ ...form, eventRoutes: [...(form.eventRoutes ?? []), v] });
                    }
                  }}>
                  <option value="">+ 添加路由…</option>
                  {routeOptions
                    .filter((s) => !form.eventRoutes?.includes(s))
                    .map((s) => <option key={s} value={s}>{s}</option>)}
                  {form.eventRoutes
                    ?.filter((r) => !routeOptions.includes(r))
                    .map((r) => <option key={r} value={r}>{r}</option>)}
                  <option value="__custom__">✎ 自定义…</option>
                </select>
              </label>
            ) : (
              <CronEditor value={form.cron ?? ''} onChange={(v) => setForm({ ...form, cron: v })} />
            )}
          </div>
        <div className="mt-3 flex items-center gap-2">
          <button type="submit" className="btn-primary">{editId === null ? '创建任务' : '保存修改'}</button>
          <button type="button" className="btn-secondary"
            onClick={() => { setForm(EMPTY); setEditId(null); setShowForm(false); }}>
            {editId !== null ? '取消编辑' : '收起'}
          </button>
        </div>
      </form>
      )}

      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr><th className="num">ID</th><th>名称</th><th>触发</th><th className="num">分片</th><th>状态</th><th>操作</th></tr>
          </thead>
          <tbody>
            {tasks.map((t) => (
              <tr key={t.id}>
                <td className="num">{t.id}</td>
                <td className="font-medium text-slate-900">{t.name}</td>
                <td>{t.intervalSeconds ? <code className="text-xs text-slate-500">每 {t.intervalSeconds}s</code> :
                t.eventRoutes && t.eventRoutes.length ? <code className="text-xs text-slate-500">{t.eventRoutes.join(', ')}</code> :
                <code className="text-xs text-slate-500">{t.cron ?? '-'}</code>}</td>
                <td className="num">{t.shardCount}</td>
                <td>{t.paused ? <span className="badge badge-slate">暂停</span> : <span className="badge badge-green">启用</span>}</td>
                <td className="whitespace-nowrap">
                  <div className="flex items-center gap-0.5">
                    <button className="btn-ghost" onClick={() => act(() => (t.paused ? resumeTask(t.id) : pauseTask(t.id)))}>
                      {t.paused ? '启用' : '暂停'}
                    </button>
                    <button className="btn-ghost" onClick={() => act(() => triggerTask(t.id))}>触发</button>
                    <button className="btn-ghost" onClick={() => beginEdit(t)}>编辑</button>
                    <button className="btn-ghost text-red-600 hover:bg-red-50 hover:text-red-700" onClick={() => doDelete(t)}>删除</button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />
    </div>
  );
}