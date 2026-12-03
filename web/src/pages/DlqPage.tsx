// web/src/pages/DlqPage.tsx —— 运营·死信队列:**处置台**,不是流水表。
//
// 死信的真实形态是"成百上千条同根因的分片",所以页面的第一件事不是列全量,而是回答三个问题:
//   ① 谁在吐(byTask 堆叠条) ② 同一根因占多少(byReason 归一化聚合) ③ 最早一条积压多久(oldestAt)
// 然后才给处置动作:单条重放 / 勾选批量重放(后端 CAS + 上限 200)/ 每任务自动重放上限。
//
// 版式(mono editorial / Corbel 语汇):
//  ① 黑色 hero:待处置总量 + 按任务堆叠条 + 根因/任务数量脚注
//  ② 三张读数卡:影响任务 / 最早积压 / 根因种类
//  ③ 左根因分诊(灰度条)+ 右自动重放治理(行内编辑)
//  ④ 全宽分片表:勾选批量重放,失败原因可展开看原始日志
// 刻意不做"一键清空":同一根因没修时批量重放只是把分片再刷一轮失败。
import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Check, CheckCircle2, ChevronDown, ChevronRight, Info, Loader2, RefreshCw, RotateCw, X,
} from 'lucide-react';
import {
  getDlq, getDlqSummary, getTaskDlqReplays, listTasks,
  requeueDlqBatch, requeueShard, setTaskDlqReplays,
} from '../api/client';
import { DlqRow, DlqSummary, Task } from '../api/types';
import { useInterval } from '../lib/useInterval';
import { fmtRelative, fmtTime } from '../lib/format';
import { PageHeader, SkeletonRows } from '../components/ui';
import Pager from '../components/Pager';

const PAGE_SIZE = 20;
/** 与后端 DLQ_BULK_MAX 对齐:单次批量重排硬上限。 */
const BULK_MAX = 200;

/** 按任务堆叠条 / 图例用的灰度阶梯:单色系里靠明度区分任务,不用彩色。 */
const TASK_SHADES = ['#ffffff', '#d9d9d0', '#bcbcb1', '#9d9d92', '#7e7e74', '#61615a', '#46463f'];

/** 持续时长:12s / 8m / 3h12m / 2d4h。 */
function span(from: string | null | undefined, to: number = Date.now()): string {
  if (!from) return '—';
  const a = new Date(from).getTime();
  if (Number.isNaN(a)) return '—';
  const s = Math.max(0, Math.round((to - a) / 1000));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  if (h < 24) return m % 60 ? `${h}h${m % 60}m` : `${h}h`;
  const d = Math.floor(h / 24);
  return h % 24 ? `${d}d${h % 24}h` : `${d}d`;
}

const truncate = (s: string, n: number) => (s.length > n ? `${s.slice(0, n)}…` : s);

export default function DlqPage() {
  const [rows, setRows] = useState<DlqRow[]>([]);
  const [total, setTotal] = useState(0);
  const [summary, setSummary] = useState<DlqSummary | null>(null);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [taskId, setTaskId] = useState('');
  const [offset, setOffset] = useState(0);
  const [err, setErr] = useState<string | null>(null);
  /** 处置结果提示(重放了几条/跳过几条)。与 err 分开:这不是故障,是一次操作的收尾说明。 */
  const [notice, setNotice] = useState<string | null>(null);
  /** 勾选的行 id:批量重放的唯一依据 —— 处置范围必须与屏幕上看到的一致。 */
  const [selected, setSelected] = useState<Set<number>>(new Set());
  /** 正在单条重放的 id;'bulk' 表示批量进行中。 */
  const [busy, setBusy] = useState<number | 'bulk' | null>(null);
  /** 展开查看原始失败日志的行 id。 */
  const [expanded, setExpanded] = useState<number | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [loaded, setLoaded] = useState(false);
  /** 最近一次成功读数时间:页头写「检测于」,让人知道这不是静态快照。 */
  const [checkedAt, setCheckedAt] = useState<Date | null>(null);

  const load = useCallback(async () => {
    try {
      const [page, sum] = await Promise.all([
        getDlq({ taskId: taskId === '' ? undefined : Number(taskId), limit: PAGE_SIZE, offset }),
        getDlqSummary(),
      ]);
      setRows(page.items);
      setTotal(page.total);
      setSummary(sum);
      // 重放/翻页后行会变:把选中集合收缩到仍在当前页的 id,避免批量按钮带着幽灵 id 提交。
      const live = new Set(page.items.map((r) => r.id));
      setSelected((prev) => new Set([...prev].filter((id) => live.has(id))));
      setCheckedAt(new Date());
      setErr(null);
    } catch (e) {
      setErr(String(e));
    } finally {
      setLoaded(true);
    }
  }, [taskId, offset]);

  useEffect(() => { void load(); }, [load]);
  useInterval(() => { void load(); }, 5000);

  useEffect(() => {
    listTasks({ limit: 100 }).then((p) => setTasks(p.items)).catch(() => { /* 治理卡降级为空 */ });
  }, []);

  const reload = async () => {
    setRefreshing(true);
    await load();
    setRefreshing(false);
  };

  const doRequeue = async (id: number) => {
    setBusy(id);
    setNotice(null);
    try {
      await requeueShard(id);
      setNotice('已重放 1 条,分片回到 DUE 队列 —— 根因未修的话它会很快再回到这里');
      await load();
    } catch (e) {
      setErr(String(e));
    } finally {
      setBusy(null);
    }
  };

  const doBulk = async () => {
    const ids = [...selected].slice(0, BULK_MAX);
    if (ids.length === 0) return;
    setBusy('bulk');
    setNotice(null);
    try {
      const r = await requeueDlqBatch(ids);
      setNotice(`已重放 ${r.requeued} 条${r.skipped > 0 ? `,${r.skipped} 条已被处置或不在死信态` : ''} —— 根因未修的会很快再回到这里`);
      setSelected(new Set());
      await load();
    } catch (e) {
      setErr(String(e));
    } finally {
      setBusy(null);
    }
  };

  const pageIds = useMemo(() => rows.map((r) => r.id), [rows]);
  const allSelected = pageIds.length > 0 && pageIds.every((id) => selected.has(id));
  const toggle = (id: number) => setSelected((prev) => {
    const next = new Set(prev);
    if (next.has(id)) next.delete(id); else next.add(id);
    return next;
  });
  const toggleAll = () => setSelected(allSelected ? new Set() : new Set(pageIds));

  /** 任务名 → 死信数(治理卡里显示"这个任务积了多少",数据来自全量快照而非当前页)。 */
  const perTask = useMemo(() => {
    const m = new Map<number, number>();
    for (const t of summary?.byTask ?? []) m.set(t.taskId, t.count);
    return m;
  }, [summary]);

  const totalCount = summary?.total ?? total;
  const reasonMax = Math.max(1, ...(summary?.byReason ?? []).map((r) => r.count));
  const empty = loaded && total === 0;

  return (
    <>
      <PageHeader
        title="死信队列"
        sub="重试耗尽并被标记死信的分片 —— 先看根因,再决定重放(回到队列)还是留它自生自灭"
        actions={
          <>
            <span className="kpi-chip">
              <i className="kpi-dot animate-pulse bg-positive" />
              自动刷新 5s
            </span>
            <button className="btn-secondary" type="button" onClick={() => void reload()} disabled={refreshing}>
              <RefreshCw size={13} className={refreshing ? 'animate-spin' : ''} />
              刷新
            </button>
          </>
        }
      />

      {err && (
        <div className="mb-3.5 flex items-center gap-2 rounded-[14px] border border-red-200 bg-white px-4 py-2.5 text-[12.5px] text-red-700">
          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-red-500" />
          <span className="min-w-0 flex-1">{err}</span>
          <button type="button" className="shrink-0 text-red-300 hover:text-red-700" onClick={() => setErr(null)} aria-label="关闭提示">
            <X size={13} />
          </button>
        </div>
      )}

      {notice && (
        <div className="mb-3.5 flex items-center gap-2 rounded-[14px] border border-[color:var(--color-hairline)] bg-white px-4 py-2.5 text-[12.5px] text-stone-700">
          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-positive" />
          <span className="min-w-0 flex-1">{notice}</span>
          <button type="button" className="shrink-0 text-stone-300 hover:text-stone-700" onClick={() => setNotice(null)} aria-label="关闭提示">
            <X size={13} />
          </button>
        </div>
      )}

      {/* ============ ① hero + 两张读数卡 ============ */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            待处置死信 <Info size={11} className="text-white/25" />
          </div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
              {totalCount.toLocaleString()}
            </span>
            <span className="text-[12.5px] text-white/50">条分片</span>
            {totalCount > 0 && (
              <span className="ml-auto rounded-full bg-white/[0.10] px-2 py-[2px] text-[11px] font-medium text-white/60">
                {Math.ceil(totalCount / PAGE_SIZE)} 页
              </span>
            )}
          </div>

          {/* 按任务堆叠条:一眼看出死信是"一个任务在吐"还是"满地开花" */}
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            {(summary?.byTask ?? []).map((t, i) => (
              <span key={t.taskId} className="h-full rounded-full"
                style={{ width: `${(t.count / Math.max(1, totalCount)) * 100}%`, background: TASK_SHADES[i % TASK_SHADES.length] }}
                title={`${t.taskName ?? `任务 #${t.taskId}`} · ${t.count} 条`} />
            ))}
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-3.5 gap-y-1 text-[10.5px] text-white/45">
            {(summary?.byTask ?? []).slice(0, 4).map((t, i) => (
              <span key={t.taskId} className="flex min-w-0 items-center gap-1">
                <i className="h-1.5 w-1.5 shrink-0 rounded-full" style={{ background: TASK_SHADES[i % TASK_SHADES.length] }} />
                <span className="max-w-[120px] truncate">{t.taskName ?? `任务 #${t.taskId}`}</span>
                <b className="font-semibold tabular-nums text-white/70">{t.count}</b>
              </span>
            ))}
            {(summary?.byTask.length ?? 0) > 4 && (
              <span className="text-white/35">+{(summary?.byTask.length ?? 0) - 4} 个任务</span>
            )}
          </div>

          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>
              {summary?.oldestAt
                ? <>最早一条积压 <b className="font-semibold text-white/75">{span(summary.oldestAt)}</b>
                  <span className="mx-1.5 text-white/20">·</span>{fmtTime(summary.oldestAt)}</>
                : '队列为空,没有积压'}
            </span>
            <span>{checkedAt ? `检测于 ${checkedAt.toLocaleTimeString('zh-CN', { hour12: false })}` : '等待首次检测'}</span>
          </div>
        </div>

        <ReadoutCard label="影响任务" value={String(summary?.byTask.length ?? 0)} unit={`/ ${tasks.length} 个`}
          foot={summary?.byTask.length ? '有死信的任务数' : '暂无任务吐死信'} />
        <ReadoutCard label="根因种类" value={String(summary?.byReason.length ?? 0)} unit="类"
          foot={summary?.byReason.length ? '同一原因的分片会被折叠成一行' : '无可聚合根因'}
          tone="muted" />
      </div>

      {/* ============ ② 根因分诊(全宽两列):同因分片摊平,一眼看清"到底几个问题" ============ */}
      <div className="card mt-3.5 p-[22px]">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
              根因分诊
              <span className="text-[11.5px] font-normal text-stone-400">{summary?.byReason.length ?? 0} 类</span>
              <Info size={11} className="text-stone-300" />
            </div>
            <div className="mt-1 text-[12px] text-stone-500">
              失败日志里的数字(分片号 / 执行 id / 耗时)已折叠成 #,同一原因才会聚成一行 —— 这几行就是全部待修的东西
            </div>
          </div>
          <span className="text-[10.5px] text-stone-400">按条数降序 · 最多 8 类</span>
        </div>

        {(summary?.byReason.length ?? 0) === 0 ? (
          <div className="mt-4 flex items-center gap-2 rounded-[14px] bg-black/[0.03] px-3.5 py-3 text-[12px] text-stone-500">
            <Info size={13} className="shrink-0 text-stone-400" />
            暂无失败日志可聚合 —— 死信分片缺少 FAILED outcome 记录时不会出现在这里。
          </div>
        ) : (
          <div className="mt-3.5 grid grid-cols-1 gap-x-8 lg:grid-cols-2">
            {summary!.byReason.map((r, i) => {
              const pct = Math.round((r.count / Math.max(1, summary!.total)) * 100);
              return (
                <div key={r.reason} className="flex items-center gap-3 border-t border-[color:var(--color-hairline)] py-[11px]">
                  <span className="w-5 shrink-0 font-mono text-[10.5px] text-stone-300">
                    {String(i + 1).padStart(2, '0')}
                  </span>
                  <div className="min-w-0 flex-1">
                    <div className="truncate font-mono text-[11.5px] text-stone-700" title={r.reason}>{r.reason}</div>
                    <div className="mt-1.5 h-[3px] w-full overflow-hidden rounded-full bg-black/[0.055]">
                      <div className="h-full rounded-full bg-stone-800" style={{ width: `${(r.count / reasonMax) * 100}%` }} />
                    </div>
                  </div>
                  <div className="w-[58px] shrink-0 text-right">
                    <div className="text-[15px] font-semibold leading-none tracking-[-0.02em] tabular-nums text-stone-900">{r.count}</div>
                    <div className="mt-1 text-[10.5px] tabular-nums text-stone-400">{pct}%</div>
                  </div>
                </div>
              );
            })}
          </div>
        )}

        {/* 处置纪律钉在卡底:这里是最容易被"批量重放"诱惑的地方 */}
        <div className="mt-3.5 flex items-start gap-2 rounded-[13px] bg-black/[0.03] px-3.5 py-2.5 text-[11.5px] leading-relaxed text-stone-500">
          <Info size={13} className="mt-[1px] shrink-0 text-stone-400" />
          <span>
            同一根因没修掉时,重放只是让分片再失败一轮 —— 先修 handler / 依赖,
            再在下方表格勾选 <b className="font-medium text-stone-700">最多 {BULK_MAX} 条</b> 批量重放。
          </span>
        </div>
      </div>

      {/* ============ ③ 自动重放上限(紧凑控制条):每任务一枚 chip,改过才露出保存 ============ */}
      <AutoReplayPanel tasks={tasks} perTask={perTask} />

      {/* ============ ④ 分片表(处置) ============ */}
      <div className="card mt-3.5 overflow-hidden">
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[color:var(--color-hairline)] px-5 py-3.5">
          <div className="flex items-baseline gap-2">
            <span className="text-[13px] font-semibold text-stone-900">待处置分片</span>
            <span className="rounded-full bg-black/[0.055] px-1.5 text-[10.5px] font-semibold tabular-nums text-stone-600">
              {total.toLocaleString()}
            </span>
            <span className="text-[11.5px] text-stone-400">按入队顺序由旧到新</span>
          </div>
          <div className="flex items-center gap-2">
            <select className="input h-8 w-[168px] py-0 text-[12.5px]" value={taskId}
              onChange={(e) => { setTaskId(e.target.value); setOffset(0); setSelected(new Set()); }}>
              <option value="">全部任务</option>
              {tasks.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
            </select>
          </div>
        </div>

        {/* 勾选后浮出的批量处置条:把"选中 → 重放"的因果关系摆在按钮旁边,而不是藏在表格底部 */}
        {selected.size > 0 && (
          <div className="flex flex-wrap items-center gap-3 border-b border-[color:var(--color-hairline)] bg-[color:var(--color-accent-soft)] px-5 py-2.5">
            <span className="text-[12.5px] font-medium text-stone-800">
              已选 <b className="tabular-nums">{selected.size}</b> 条
            </span>
            <span className="text-[11.5px] text-stone-500">
              重放后这些分片回到 DUE,由 worker 重新认领执行
            </span>
            <div className="ml-auto flex items-center gap-2">
              <button type="button" className="btn-ghost h-8" onClick={() => setSelected(new Set())}>取消选择</button>
              <button type="button" className="btn-primary h-8 px-3.5 text-[12.5px]"
                disabled={busy !== null || selected.size > BULK_MAX}
                onClick={() => void doBulk()}>
                {busy === 'bulk' ? <Loader2 size={13} className="animate-spin" /> : <RotateCw size={13} />}
                重放选中
              </button>
            </div>
          </div>
        )}

        {empty ? (
          <div className="flex flex-col items-center justify-center px-6 py-16 text-center">
            <span className="flex h-12 w-12 items-center justify-center rounded-full bg-emerald-50 text-emerald-600">
              <CheckCircle2 size={22} />
            </span>
            <div className="mt-4 text-[15px] font-semibold tracking-[-0.01em] text-stone-900">
              {taskId === '' ? '死信队列是空的' : '该任务没有死信'}
            </div>
            <div className="mt-1.5 max-w-[420px] text-[12.5px] leading-relaxed text-stone-500">
              {taskId === ''
                ? '重试耗尽并被标记死信的分片会出现在这里。启用了「自动重放上限」的任务,分片会先自动回队,超限后才永久留在死信。'
                : '切换筛选或清空筛选,回到全部任务看看其他任务的死信。'}
            </div>
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="table">
              <thead>
                <tr>
                  <th className="w-9">
                    <input type="checkbox" aria-label="全选本页" checked={allSelected} onChange={toggleAll}
                      className="h-3.5 w-3.5 cursor-pointer align-middle" />
                  </th>
                  <th className="num w-12">idx</th>
                  <th>任务 · handler</th>
                  <th className="num w-14">重试</th>
                  <th className="w-[104px]">入死信</th>
                  <th>失败原因</th>
                  <th className="w-[92px] text-right">操作</th>
                </tr>
              </thead>
              {!loaded ? <SkeletonRows rows={6} cols={7} /> : (
                <tbody>
                  {rows.map((s) => {
                    const open = expanded === s.id;
                    return [
                      <tr key={s.id}>
                        <td>
                          <input type="checkbox" aria-label={`选择分片 ${s.id}`} checked={selected.has(s.id)}
                            onChange={() => toggle(s.id)} className="h-3.5 w-3.5 cursor-pointer align-middle" />
                        </td>
                        <td className="num text-stone-400">{s.shardIndex}</td>
                        <td>
                          <div className="font-medium text-stone-800">{s.taskName ?? `任务 #${s.executionId}`}</div>
                          <div className="mt-0.5 text-[11px] text-stone-400">
                            {s.handlerRef ?? '—'}
                            <span className="mx-1 text-stone-300">·</span>
                            exec #{s.executionId}
                          </div>
                        </td>
                        <td className="num text-stone-600">{s.attempt}</td>
                        <td className="whitespace-nowrap text-[11.5px] text-stone-500" title={s.finishedAt ?? undefined}>
                          {fmtRelative(s.finishedAt)}
                        </td>
                        <td>
                          {s.failureDetail ? (
                            <button type="button" onClick={() => setExpanded(open ? null : s.id)}
                              className="group flex w-full items-center gap-1.5 text-left">
                              <span className="shrink-0 text-stone-300 group-hover:text-stone-500">
                                {open ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
                              </span>
                              <span className="min-w-0 flex-1 truncate font-mono text-[11.5px] text-stone-700"
                                title={s.failureDetail}>
                                {truncate(s.failureDetail, 78)}
                              </span>
                            </button>
                          ) : (
                            <span className="pl-[18px] text-[11.5px] text-stone-300">无失败详情</span>
                          )}
                        </td>
                        <td className="text-right">
                          <button type="button" disabled={busy !== null} onClick={() => void doRequeue(s.id)}
                            className="inline-flex h-7 items-center gap-1 rounded-full px-2.5 text-[11.5px] font-medium text-stone-700 transition-colors hover:bg-black/[0.05] hover:text-stone-900 disabled:opacity-45">
                            {busy === s.id ? <Loader2 size={11} className="animate-spin" /> : <RotateCw size={11} />}
                            重放
                          </button>
                        </td>
                      </tr>,
                      open && (
                        <tr key={`${s.id}-detail`}>
                          <td colSpan={7} className="bg-black/[0.015] px-5 py-3.5">
                            <div className="flex items-center gap-2 text-[10.5px] font-medium uppercase tracking-[0.09em] text-stone-400">
                              失败原文
                              <span className="text-stone-300">·</span>
                              <span className="normal-case tracking-normal">shard #{s.id} / attempt {s.attempt}</span>
                            </div>
                            <pre className="mt-2 max-h-[220px] overflow-auto whitespace-pre-wrap break-words rounded-[12px] bg-[color:var(--color-ink)] px-3.5 py-3 font-mono text-[11.5px] leading-relaxed text-white/80">
{s.failureDetail}
                            </pre>
                            <div className="mt-2 flex flex-wrap gap-x-5 gap-y-1 text-[11px] text-stone-500">
                              <span>入死信 <b className="font-medium text-stone-700">{fmtTime(s.finishedAt)}</b></span>
                              <span>执行者 <b className="font-medium text-stone-700">{s.workerId ?? '—'}</b></span>
                              <span>分片数据 <b className="font-medium text-stone-700">{s.shardData ?? '—'}</b></span>
                            </div>
                          </td>
                        </tr>
                      ),
                    ];
                  })}
                </tbody>
              )}
            </table>
          </div>
        )}

        {total > 0 && (
          <div className="px-4 py-3">
            <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={(o) => { setOffset(o); setExpanded(null); }} />
          </div>
        )}
      </div>
    </>
  );
}

/* ============================ 子组件(纯展示) ============================ */

/** 读数卡:label + 巨数字 + 脚注。第一张白底、第二张浅灰,制造底色节奏,避免四张同款。 */
function ReadoutCard({ label, value, unit, foot, tone = 'white' }: {
  label: string; value: string; unit?: string; foot: string; tone?: 'white' | 'muted';
}) {
  return (
    <div className={`${tone === 'muted' ? 'card-muted' : 'card'} flex min-h-[158px] flex-col p-[18px]`}>
      <div className="text-[12.5px] font-medium text-stone-500">{label}</div>
      <div className="mt-2.5 flex items-baseline gap-1.5">
        <span className="text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-stone-900">{value}</span>
        {unit && <span className="text-[11.5px] font-medium text-stone-400">{unit}</span>}
      </div>
      <div className="card-foot mt-auto truncate text-[11px] text-stone-400" title={foot}>{foot}</div>
    </div>
  );
}

/**
 * 自动重放治理:每任务 dlq_max_replays(0 = 不自动重放,超限分片永久弃)。
 * 行内编辑,只有值真的改了才露出「保存」—— 七个任务摆七个常驻按钮是纯噪音。
 */
function AutoReplayPanel({ tasks, perTask }: { tasks: Task[]; perTask: Map<number, number> }) {
  const [caps, setCaps] = useState<Record<number, string>>({});
  const [saved, setSaved] = useState<Record<number, string>>({});
  const [busyId, setBusyId] = useState<number | null>(null);
  const [msg, setMsg] = useState<string | null>(null);

  useEffect(() => {
    if (tasks.length === 0) return;
    Promise.all(tasks.map((t) =>
      getTaskDlqReplays(t.id).then((v) => [t.id, String(v)] as const).catch(() => null)))
      .then((pairs) => {
        const next: Record<number, string> = {};
        for (const p of pairs) if (p) next[p[0]] = p[1];
        setCaps(next);
        setSaved(next);
      }).catch(() => { /* 读不到就保持空输入,保存时会给出错误 */ });
  }, [tasks]);

  const save = async (id: number) => {
    const raw = (caps[id] ?? '').trim();
    if (!/^\d+$/.test(raw)) { setMsg('自动重放上限须为不小于 0 的整数'); return; }
    setBusyId(id);
    try {
      const v = await setTaskDlqReplays(id, Number(raw));
      const s = String(v);
      setCaps((p) => ({ ...p, [id]: s }));
      setSaved((p) => ({ ...p, [id]: s }));
      setMsg(null);
    } catch (e) {
      setMsg(String(e));
    } finally {
      setBusyId(null);
    }
  };

  return (
    <div className="card mt-3.5 px-[22px] py-[18px]">
      <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
        <div className="flex items-baseline gap-2">
          <span className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
            自动重放上限
            <Info size={11} className="text-stone-300" />
          </span>
          <span className="text-[11.5px] text-stone-500">
            每任务 · <b className="font-medium text-stone-700">0 = 不自动重放</b>,超限分片永久弃
          </span>
        </div>
        <span className="text-[10.5px] text-stone-400">leader 逐拍驱动 · 手动重放同样计入额度</span>
      </div>

      {msg && <div className="mt-2 rounded-[10px] bg-red-50 px-2.5 py-1.5 text-[11.5px] text-red-700">{msg}</div>}

      {tasks.length === 0 ? (
        <div className="mt-3 rounded-[12px] bg-black/[0.03] px-3 py-2.5 text-[11.5px] text-stone-400">暂无任务</div>
      ) : (
        <div className="mt-3 flex flex-wrap gap-2">
          {tasks.map((t) => {
            const dirty = caps[t.id] !== undefined && caps[t.id] !== saved[t.id];
            const n = perTask.get(t.id) ?? 0;
            return (
              <div key={t.id}
                className="inline-flex items-center gap-1.5 rounded-full border border-[color:var(--color-hairline)] bg-white py-1 pl-3 pr-1.5 transition-colors hover:border-stone-300">
                <span className="max-w-[136px] truncate text-[12.5px] text-stone-700" title={t.name}>{t.name}</span>
                {n > 0 && (
                  <span className="shrink-0 rounded-full bg-red-50 px-1.5 text-[10.5px] font-semibold tabular-nums text-red-600"
                    title={`当前 ${n} 条死信`}>
                    {n}
                  </span>
                )}
                <input type="number" min={0} value={caps[t.id] ?? ''} placeholder="…"
                  aria-label={`${t.name} 自动重放上限`}
                  onChange={(e) => setCaps((p) => ({ ...p, [t.id]: e.target.value }))}
                  className="h-7 w-[44px] rounded-full border-0 bg-black/[0.045] px-1 text-center text-[12px] tabular-nums text-stone-800 outline-none transition-colors focus:bg-white focus:ring-2 focus:ring-black/10" />
                {dirty ? (
                  <button type="button" disabled={busyId === t.id} onClick={() => void save(t.id)}
                    className="flex h-7 min-w-[38px] items-center justify-center rounded-full bg-[color:var(--color-ink)] px-2 text-[11px] font-medium text-white disabled:opacity-50">
                    {busyId === t.id ? <Loader2 size={10} className="animate-spin" /> : '保存'}
                  </button>
                ) : (
                  // 未改动位:用一枚淡勾说明"已是库里的值",同时占住保存按钮的宽度,免得整排 chip 左右跳。
                  <span className="flex h-7 w-[38px] shrink-0 items-center justify-center text-stone-300" title="已保存">
                    <Check size={12} />
                  </span>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
