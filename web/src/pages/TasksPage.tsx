import { FormEvent, useCallback, useEffect, useMemo, useState } from 'react';
import {
  createTask, deleteTask, listEventRoutes, listHandlerRefs, listTasks, pauseTask, resumeTask, triggerTask, updateTask,
} from '../api/client';
import type { CreateTaskRequest, Task } from '../api/types';
import CronEditor from '../components/CronEditor';
import Pager from '../components/Pager';
import { useInterval } from '../lib/useInterval';
import { Pause, PenLine, Play, Plus, Trash2 } from 'lucide-react';
import { Drawer, PageHeader, ReadoutCard } from '../components/ui';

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

/** hero 触发方式堆叠条的灰度阶(mono editorial:不用彩色分类)。 */
const TRIG_SHADES = ['#a8a89e', '#d2d2c8', '#eeeee7'];
const TRIG_LABEL: Record<TrigType, string> = { cron: 'Cron', interval: '间隔', event: '事件' };

/** 卡片上的触发说明:三选一,mono 呈现,不写成一句人话塞满一行。 */
function triggerOf(t: Task): { type: TrigType; text: string } {
  if (t.intervalSeconds) return { type: 'interval', text: `每 ${t.intervalSeconds}s` };
  if (t.eventRoutes?.length) return { type: 'event', text: t.eventRoutes.join(' · ') };
  return { type: 'cron', text: t.cron ?? '—' };
}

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
  const [routePick, setRoutePick] = useState('');
  const [routeOptions, setRouteOptions] = useState<string[]>([]);
  const [showForm, setShowForm] = useState(false);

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

  useEffect(() => {
    listHandlerRefs().then((refs) => {
      setHandlerRefs(refs);
      setForm((f) => (f.handlerRef === '' ? { ...f, handlerRef: refs[0] ?? '' } : f));
    }).catch((e) => setErr(String(e)));
  }, []);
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
    setTrigType(t.cron ? 'cron' : t.intervalSeconds ? 'interval' : 'event');
    setForm({ name: t.name, handlerRef: t.handlerRef, cron: t.cron, shardCount: t.shardCount,
      timeoutSeconds: t.timeoutSeconds, maxRetries: t.maxRetries, backoffMs: t.backoffMs,
      retryableFailurePattern: t.retryableFailurePattern ?? undefined, maxActiveConcurrent: t.maxActiveConcurrent,
      timezone: t.timezone, intervalSeconds: t.intervalSeconds, eventRoutes: t.eventRoutes ?? [],
      successPolicyType: t.successPolicyType ?? undefined, successPolicyValue: t.successPolicyValue ?? undefined,
      progressTimeoutSeconds: t.progressTimeoutSeconds ?? undefined });
  }
  function closeForm() { setShowForm(false); setForm(EMPTY); setEditId(null); }
  function openCreate() {
    setEditId(null); setForm(EMPTY); setTrigType('cron'); setErr(null); setShowForm(true);
  }
  async function act(fn: () => Promise<unknown>) {
    try { await fn(); setErr(null); refresh(); } catch (x) { setErr(String(x)); }
  }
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

  const handlerOptions = useMemo(
    () => [...new Set([...handlerRefs, ...(form.handlerRef ? [form.handlerRef] : [])])],
    [handlerRefs, form.handlerRef],
  );

  // hero 数据:全量以当前页为准会误导,但 listTasks 的 total 是全量;触发分布只能取当前页,
  // 故在卡上明说「本页 10 个」——不把一个页面的样本伪装成全局统计。
  const trigCounts: Record<TrigType, number> = { cron: 0, interval: 0, event: 0 };
  for (const t of tasks) trigCounts[triggerOf(t).type]++;
  const enabled = tasks.filter((t) => !t.paused).length;
  const shards = tasks.reduce((s, t) => s + t.shardCount, 0);

  return (
    <div>
      <PageHeader title="任务" sub="任务定义、手动触发与启停 —— 一个任务一张卡,配置收进右侧抽屉"
        actions={
          <div className="flex items-center gap-2">
            <span className="kpi-chip">共 <b className="font-semibold text-stone-900 tabular-nums">{total}</b> 个任务</span>
            <button className="btn-primary" type="button" onClick={openCreate}>
              <Plus size={14} /> 新建任务
            </button>
          </div>
        } />

      {err && <div className="mb-4 rounded-[13px] bg-red-50 px-3.5 py-2.5 text-[12.5px] text-red-700">{err}</div>}

      {/* ============ ① hero + 两张读数卡 ============ */}
      <div className="grid grid-cols-1 gap-3.5 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="text-[12.5px] font-medium text-white/55">任务定义</div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">{total}</span>
            <span className="text-[12.5px] text-white/50">个任务</span>
            <span className="ml-auto rounded-full bg-white/[0.10] px-2 py-[2px] text-[11px] text-white/55">本页 {tasks.length} 个</span>
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            {(['cron', 'interval', 'event'] as TrigType[]).map((k, i) => (
              <span key={k} className="h-full rounded-full" title={`${TRIG_LABEL[k]} ${trigCounts[k]} 个`}
                style={{ width: `${(trigCounts[k] / Math.max(1, tasks.length)) * 100}%`, background: TRIG_SHADES[i] }} />
            ))}
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 text-[10.5px] text-white/45">
            {(['cron', 'interval', 'event'] as TrigType[]).map((k, i) => (
              <span key={k} className="flex items-center gap-1">
                <i className="h-1.5 w-1.5 rounded-full" style={{ background: TRIG_SHADES[i] }} />
                {TRIG_LABEL[k]} <b className="font-semibold tabular-nums text-white/70">{trigCounts[k]}</b>
              </span>
            ))}
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>启用 <b className="font-semibold tabular-nums text-white/75">{enabled}</b> · 暂停 {tasks.length - enabled}</span>
            <span>本页分片合计 {shards}</span>
          </div>
        </div>
        <ReadoutCard label="本页启用中" value={String(enabled)} unit={`/ ${tasks.length}`}
          foot="启用中的任务才会被触发时钟调度" />
        <ReadoutCard label="本页分片总数" value={String(shards)} unit="片"
          foot="分片数决定单轮扇出与 worker 并发" tone="muted" />
      </div>

      {/* ============ ② 筛选(轻条,不占一整块白卡) ============ */}
      <div className="mt-3.5 flex flex-wrap items-center gap-2.5">
        <input className="input !h-9 w-[210px]" placeholder="搜索任务名称…" value={name}
          onChange={(e) => { setName(e.target.value); setOffset(0); }} />
        <div className="seg">
          {([['', '全部'], ['false', '启用'], ['true', '暂停']] as [string, string][]).map(([v, label]) => (
            <button key={v} type="button"
              className={`seg-item ${paused === v ? 'seg-item-active' : ''}`}
              onClick={() => { setPaused(v); setOffset(0); }}>{label}</button>
          ))}
        </div>
        <span className="ml-auto text-[11.5px] text-stone-400">点卡片下方的按钮直接处置</span>
      </div>

      {/* ============ ③ 任务卡网格 ============ */}
      {tasks.length === 0 ? (
        <div className="card mt-3.5 flex flex-col items-center px-6 py-16 text-center">
          <div className="text-[15px] font-semibold text-stone-900">没有匹配的任务</div>
          <div className="mt-1.5 max-w-[420px] text-[12.5px] leading-relaxed text-stone-500">
            换个关键词,或点右上「新建任务」定义第一个任务。任务须绑定一个已注册的 handler。
          </div>
          <button className="btn-secondary mt-4" onClick={() => { setName(''); setPaused(''); setOffset(0); }}>清空筛选</button>
        </div>
      ) : (
        <div className="mt-3.5 grid grid-cols-1 gap-3.5 md:grid-cols-2 xl:grid-cols-3">
          {tasks.map((t, i) => {
            const trig = triggerOf(t);
            return (
              <div key={t.id} className="card card-hover flex flex-col p-[19px]">
                <div className="flex items-center gap-2 text-[10.5px] font-medium uppercase tracking-[0.1em] text-stone-400">
                  <span className="font-mono">{String(offset + i + 1).padStart(2, '0')}</span>
                  <span className="text-stone-300">/</span>
                  <span>{TRIG_LABEL[trig.type]}</span>
                  <span className={`ml-auto inline-flex items-center gap-1.5 rounded-full px-2 py-[2px] text-[11px] font-medium normal-case tracking-normal ${t.paused ? 'bg-black/[0.05] text-stone-500' : 'bg-emerald-50 text-emerald-700'}`}>
                    <i className={`h-1.5 w-1.5 rounded-full ${t.paused ? 'bg-stone-400' : 'bg-emerald-600'}`} />
                    {t.paused ? '已暂停' : '启用中'}
                  </span>
                </div>

                <div className="mt-3 min-w-0">
                  <div className="truncate text-[16.5px] font-semibold tracking-[-0.02em] text-stone-900" title={t.name}>{t.name}</div>
                  <div className="mt-1 truncate font-mono text-[11px] text-stone-400" title={t.handlerRef}>{t.handlerRef}</div>
                </div>

                <div className="mt-3 rounded-[13px] bg-black/[0.035] px-3 py-2.5" title={trig.text}>
                  <div className="text-[10px] font-medium uppercase tracking-[0.09em] text-stone-400">触发条件</div>
                  <div className="mt-1 truncate font-mono text-[12px] text-stone-700">{trig.text}</div>
                </div>

                <div className="mt-3 grid grid-cols-3 border-t border-[color:var(--color-hairline)] pt-3 text-center">
                  <div><div className="text-[10.5px] text-stone-400">分片</div>
                    <div className="mt-0.5 text-[15px] font-semibold tabular-nums text-stone-800">{t.shardCount}</div></div>
                  <div className="border-x border-[color:var(--color-hairline)]"><div className="text-[10.5px] text-stone-400">重试</div>
                    <div className="mt-0.5 text-[15px] font-semibold tabular-nums text-stone-800">{t.maxRetries}</div></div>
                  <div><div className="text-[10.5px] text-stone-400">超时</div>
                    <div className="mt-0.5 text-[15px] font-semibold tabular-nums text-stone-800">{t.timeoutSeconds}<span className="ml-0.5 text-[10px] font-normal text-stone-400">s</span></div></div>
                </div>

                <div className="mt-auto flex flex-wrap items-center gap-1 border-t border-[color:var(--color-hairline)] pt-2.5">
                  <button className="btn-ghost !h-7" onClick={() => act(() => triggerTask(t.id))} title="手动触发一轮">
                    <Play size={12} /> 触发
                  </button>
                  <button className="btn-ghost !h-7" onClick={() => act(() => (t.paused ? resumeTask(t.id) : pauseTask(t.id)))}>
                    <Pause size={12} /> {t.paused ? '启用' : '暂停'}
                  </button>
                  <button className="btn-ghost !h-7" onClick={() => beginEdit(t)}><PenLine size={12} /> 编辑</button>
                  <button className="btn-ghost ml-auto !h-7 !px-2 !text-red-500 hover:!bg-red-50" onClick={() => doDelete(t)} title="删除任务">
                    <Trash2 size={12} />
                  </button>
                </div>
              </div>
            );
          })}
        </div>
      )}

      <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />

      {/* ============ ④ 新建/编辑抽屉:字段一个不少,只是不再把整页挤成表单 ============ */}
      <Drawer open={showForm} onClose={closeForm}
        title={editId === null ? '新建任务' : `编辑任务 #${editId}`}
        sub="一个任务须恰具一种触发时钟:cron / 间隔 / 事件"
        footer={
          <div className="flex items-center justify-end gap-2">
            <button type="button" className="btn-secondary" onClick={closeForm}>取消</button>
            <button type="submit" form="task-form" className="btn-primary">
              {editId === null ? '创建任务' : '保存修改'}
            </button>
          </div>
        }>
        <form id="task-form" onSubmit={handleSubmit} className="space-y-4">
          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">基本信息</div>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              {field('name', '名称')}
              <label className="field">
                <span className="label">HandlerRef</span>
                <select className="input" value={form.handlerRef || ''}
                  onChange={(e) => setForm({ ...form, handlerRef: e.target.value })}>
                  {handlerOptions.length === 0 && <option value="">— 无已注册 handler —</option>}
                  {handlerOptions.map((ref) => <option key={ref} value={ref}>{ref}</option>)}
                </select>
              </label>
            </div>
          </div>

          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">执行参数</div>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              {field('shardCount', '分片数', 'number')}
              {field('maxRetries', '重试次数', 'number')}
              {field('timeoutSeconds', '超时 (s)', 'number')}
              {field('backoffMs', '退避 (ms)', 'number')}
              {field('maxActiveConcurrent', '最大并发', 'number')}
              {field('progressTimeoutSeconds', '进度预算 (s)', 'number')}
            </div>
          </div>

          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">成功策略</div>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <label className="field">
                <span className="label">类型</span>
                <select className="input" value={form.successPolicyType ?? ''}
                  onChange={(e) => setForm({
                    ...form, successPolicyType: e.target.value || undefined,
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
          </div>

          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">触发时钟</div>
            <div className="flex flex-wrap items-center gap-2">
              <div className="seg">
                {([['cron', 'Cron'], ['interval', '间隔'], ['event', '事件']] as [TrigType, string][]).map(([k, label]) => (
                  <button key={k} type="button"
                    className={`seg-item ${trigType === k ? 'seg-item-active' : ''}`}
                    onClick={() => {
                      setTrigType(k);
                      setForm((f) => k === 'cron' ? { ...f, cron: f.cron ?? CRON_DEFAULT, intervalSeconds: null, eventRoutes: [] }
                        : k === 'interval' ? { ...f, cron: null, intervalSeconds: f.intervalSeconds ?? 60, eventRoutes: [] }
                        : { ...f, cron: null, intervalSeconds: null, eventRoutes: f.eventRoutes?.length ? f.eventRoutes : ['order.created'] });
                    }}>{label}</button>
                ))}
              </div>
              <label className="ml-auto flex items-center gap-1.5 text-[11.5px] text-stone-500">
                时区
                <input className="input !h-8 w-[112px] font-mono" value={form.timezone ?? 'UTC'}
                  onChange={(e) => setForm({ ...form, timezone: e.target.value })} />
              </label>
            </div>
            <div className="mt-3">
              {trigType === 'interval' ? (
                <label className="field">
                  <span className="label">间隔 (秒)</span>
                  <input type="number" min={1} className="input" value={form.intervalSeconds ?? ''}
                    onChange={(e) => setForm({ ...form, intervalSeconds: Math.max(1, Number(e.target.value || 0)) })} />
                </label>
              ) : trigType === 'event' ? (
                <label className="field">
                  <span className="label">事件路由(可多选,每事件一轮)</span>
                  {form.eventRoutes && form.eventRoutes.length > 0 && (
                    <div className="mb-1.5 flex flex-wrap items-center gap-1.5">
                      {form.eventRoutes.map((r) => (
                        <span key={r} className="inline-flex items-center gap-1 rounded-full bg-black/[0.055] px-2 py-0.5 font-mono text-[11px] text-stone-700">
                          {r}
                          <button type="button" className="text-stone-400 hover:text-stone-700"
                            onClick={() => setForm({ ...form, eventRoutes: form.eventRoutes!.filter((x) => x !== r) })}>✕</button>
                        </span>
                      ))}
                    </div>
                  )}
                  <select className="input font-mono" value={routePick}
                    onChange={(e) => {
                      const v = e.target.value;
                      setRoutePick('');
                      if (!v) return;
                      if (v === '__custom__') {
                        const custom = window.prompt('输入自定义 route key:');
                        const trimmed = custom?.trim();
                        if (trimmed && !(form.eventRoutes ?? []).includes(trimmed)) {
                          setForm({ ...form, eventRoutes: [...(form.eventRoutes ?? []), trimmed] });
                        }
                        return;
                      }
                      if (!(form.eventRoutes ?? []).includes(v)) {
                        setForm({ ...form, eventRoutes: [...(form.eventRoutes ?? []), v] });
                      }
                    }}>
                    <option value="">+ 添加路由…</option>
                    {routeOptions.filter((s) => !form.eventRoutes?.includes(s)).map((s) => <option key={s} value={s}>{s}</option>)}
                    {form.eventRoutes?.filter((r) => !routeOptions.includes(r)).map((r) => <option key={r} value={r}>{r}</option>)}
                    <option value="__custom__">✎ 自定义…</option>
                  </select>
                </label>
              ) : (
                <CronEditor value={form.cron ?? ''} onChange={(v) => setForm({ ...form, cron: v })} />
              )}
            </div>
          </div>
        </form>
      </Drawer>
    </div>
  );
}
