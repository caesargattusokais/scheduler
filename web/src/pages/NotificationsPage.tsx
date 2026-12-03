// web/src/pages/NotificationsPage.tsx —— 通知出站闭环:webhook 订阅(ADMIN 写)+ 投递历史(读)。
// v5 mono editorial:统计 hero + 订阅卡网格 + 精简事件流 + 详情抽屉,替代 8 列窄表。
import { useCallback, useEffect, useState } from 'react';
import { fmtTime, fmtRelative } from '../lib/format';
import MultiSelect from '../components/MultiSelect';
import Pager from '../components/Pager';
import { ArrowUpRight, Bell, Check, Plus, Radio, RefreshCw, Send, Trash2 } from 'lucide-react';
import { Drawer, PageHeader, ReadoutCard } from '../components/ui';
import {
  createWebhook, deleteWebhook, listDags, listNotifications, listTasks, listWebhooks, updateWebhook,
} from '../api/client';
import { Dag, OutboundNotification, OutboundWebhook, Page, Task } from '../api/types';

const KIND_TEXT: Record<string, string> = {
  'execution.completed': '执行完成',
  'execution.failed': '执行失败',
  'execution.timeout': '执行超时',
  'execution.dead_letter': '落入死信',
};
const KINDS_OPTIONS = Object.keys(KIND_TEXT).map((k) => ({ id: k, name: `${KIND_TEXT[k]} (${k})` }));
const TERMINAL_TEXT: Record<string, string> = { SUCCESS: '成功', FAILED: '失败', TIMEOUT: '超时', DEAD_LETTER: '死信' };
const STATUS_TEXT: Record<string, string> = { SENT: '已送达', PENDING: '待投递', FAILED: '投递失败' };
const STATUS_CHIP: Record<string, string> = {
  SENT: 'bg-emerald-50 text-emerald-700',
  PENDING: 'bg-stone-100 text-stone-500',
  FAILED: 'bg-red-50 text-red-700',
};
const STATUS_BAR: Record<string, string> = {
  SENT: 'bg-emerald-400', PENDING: 'bg-white/25', FAILED: 'bg-red-400',
};
const SCOPE_TEXT: Record<string, string> = { ALL: '全部任务', INCLUDE: '白名单', EXCLUDE: '黑名单' };

/** 幂等解析通知 payload(payload JSON 文本 → 对象;解析失败返回 null)。 */
function parsePayload(s: string | null): Record<string, unknown> | null {
  if (!s) return null;
  try { return JSON.parse(s) as Record<string, unknown>; } catch { return null; }
}
/** 投递信封 JSON 缩进美化(抽屉里展示);原始文本则原样返回。 */
function prettyBody(s: string): string {
  try { return JSON.stringify(JSON.parse(s), null, 2); } catch { return s; }
}
/** 深色代码块:抽屉里放完整 JSON / 原始错误。 */
function CodeBlock({ label, text }: { label: string; text: string }) {
  return (
    <div>
      <div className="mb-1.5 text-[11.5px] font-medium text-stone-500">{label}</div>
      <pre className="max-h-[260px] overflow-auto rounded-[13px] bg-[#1b1b19] p-3.5 font-mono text-[11.5px] leading-[1.65] text-stone-300 whitespace-pre-wrap break-all">
        {text}
      </pre>
    </div>
  );
}
function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="min-w-0">
      <div className="mb-1.5 text-[11px] text-stone-400">{label}</div>
      <div className="truncate text-[12.5px] font-medium text-stone-800" title={typeof children === 'string' ? children : undefined}>{children}</div>
    </div>
  );
}

export default function NotificationsPage() {
  const [hooks, setHooks] = useState<OutboundWebhook[]>([]);
  const [notifs, setNotifs] = useState<Page<OutboundNotification>>({ items: [], total: 0, offset: 0, limit: 20 });
  const [counts, setCounts] = useState<Record<string, number>>({ SENT: 0, PENDING: 0, FAILED: 0 });
  const [statusFilter, setStatusFilter] = useState('');
  const [err, setErr] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [detail, setDetail] = useState<OutboundNotification | null>(null);
  const [formOpen, setFormOpen] = useState(false);
  const [busy, setBusy] = useState(false);

  // 订阅编辑表单
  const [id, setId] = useState<number | null>(null);
  const [url, setUrl] = useState('');
  const [kinds, setKinds] = useState<string[]>([]);
  const [maxAttempts, setMaxAttempts] = useState(5);
  const [scopeMode, setScopeMode] = useState<'ALL' | 'INCLUDE' | 'EXCLUDE'>('ALL');
  const [selTasks, setSelTasks] = useState<number[]>([]);
  const [selDags, setSelDags] = useState<number[]>([]);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [dags, setDags] = useState<Dag[]>([]);

  const loadHooks = useCallback(async () => {
    try { setHooks(await listWebhooks()); setErr(null); }
    catch (e) { setErr(String(e)); }
  }, []);
  const loadNotifs = useCallback(async (offset = 0, limit = 20) => {
    try {
      setNotifs(await listNotifications({ status: statusFilter, limit, offset }));
      setErr(null);
    } catch (e) { setErr(String(e)); }
  }, [statusFilter]);

  useEffect(() => {
    loadHooks();
    listTasks({ limit: 500 }).then((p) => setTasks(p.items)).catch(() => {});
    listDags({ limit: 500 }).then((p) => setDags(p.items)).catch(() => {});
    // 三个状态各取 1 行只为拿 total,一次把送达率算准;不随列表筛选重查。
    Promise.all(['SENT', 'PENDING', 'FAILED'].map(async (s) => {
      try { return [s, (await listNotifications({ status: s, limit: 1, offset: 0 })).total] as const; }
      catch { return [s, 0] as const; }
    })).then((pairs) => setCounts(Object.fromEntries(pairs)));
    /* eslint-disable-next-line react-hooks/exhaustive-deps */
  }, []);
  useEffect(() => { loadNotifs(0, 20); /* eslint-disable-next-line react-hooks/exhaustive-deps */ }, [statusFilter]);

  const resetForm = () => {
    setId(null); setUrl(''); setKinds([]); setMaxAttempts(5);
    setScopeMode('ALL'); setSelTasks([]); setSelDags([]); setFormOpen(false);
  };
  const beginCreate = () => { resetForm(); setFormOpen(true); };
  const beginEdit = (h: OutboundWebhook) => {
    setId(h.id); setUrl(h.url); setKinds(h.kinds); setMaxAttempts(h.maxAttempts);
    setScopeMode(h.scopeMode); setSelTasks(h.selectedTaskIds); setSelDags(h.selectedDagIds);
    setFormOpen(true);
  };
  const submit = async () => {
    if (!url.trim()) { setErr('订阅 URL 必填'); return; }
    if (scopeMode === 'INCLUDE' && selTasks.length === 0 && selDags.length === 0) {
      setErr('白名单至少选择一个任务或工作流'); return;
    }
    const body = {
      url: url.trim(),
      ...(kinds.length > 0 ? { kinds } : {}),
      maxAttempts,
      ...(scopeMode !== 'ALL' ? { scopeMode } : {}),
      ...(selTasks.length > 0 ? { selectedTaskIds: selTasks } : {}),
      ...(selDags.length > 0 ? { selectedDagIds: selDags } : {}),
    };
    setBusy(true);
    try {
      if (id == null) await createWebhook(body);
      else await updateWebhook(id, body);
      setNotice(id == null ? '订阅已创建 —— 下一拍起按所订阅的事件投递' : '订阅已更新');
      setErr(null); resetForm(); await loadHooks();
    } catch (e) { setErr(String(e)); }
    finally { setBusy(false); }
  };
  const toggle = async (h: OutboundWebhook) => {
    try {
      await updateWebhook(h.id, {
        url: h.url, secret: h.secret ?? undefined, kinds: h.kinds,
        enabled: !h.enabled, maxAttempts: h.maxAttempts, backoffMs: h.backoffMs,
        scopeMode: h.scopeMode, selectedTaskIds: h.selectedTaskIds, selectedDagIds: h.selectedDagIds,
      });
      setNotice(h.enabled ? `已停用 ${h.url}` : `已启用 ${h.url}`);
      await loadHooks();
    } catch (e) { setErr(String(e)); }
  };
  const remove = async (h: OutboundWebhook) => {
    if (!window.confirm(`删除订阅 ${h.url}? 已投递历史会保留`)) return;
    try { await deleteWebhook(h.id); setNotice('订阅已删除,投递历史保留'); await loadHooks(); }
    catch (e) { setErr(String(e)); }
  };

  const total = counts.SENT + counts.PENDING + counts.FAILED;
  const sentRate = total > 0 ? Math.round((counts.SENT / total) * 1000) / 10 : 0;
  const enabledHooks = hooks.filter((h) => h.enabled).length;
  const segs = ['SENT', 'PENDING', 'FAILED'].filter((s) => counts[s] > 0);

  return (
    <div>
      <PageHeader title="通知" sub="Webhook 订阅与出站投递 —— 谁在收、发了多少、哪里失败"
        actions={<button className="btn-ghost" onClick={() => { loadHooks(); loadNotifs(notifs.offset, notifs.limit); }}>
          <RefreshCw size={13} /> 刷新
        </button>} />

      {notice && <div className="mb-3.5 flex items-center gap-2 rounded-[12px] bg-emerald-50 px-3.5 py-2 text-[12.5px] text-emerald-700">
        <Check size={13} /> {notice}
      </div>}
      {err && <div className="mb-3.5 rounded-[12px] bg-red-50 px-3.5 py-2 text-[12.5px] text-red-700">{err}</div>}

      {/* ① hero + 两张读数卡 */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            累计投递 <Radio size={11} className="text-white/25" />
          </div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
              {total.toLocaleString()}
            </span>
            <span className="text-[12.5px] text-white/50">条出站事件</span>
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            {segs.map((s) => (
              <span key={s} className={`h-full rounded-full ${STATUS_BAR[s]}`}
                style={{ width: `${(counts[s] / Math.max(1, total)) * 100}%` }}
                title={`${STATUS_TEXT[s]} ${counts[s].toLocaleString()} 条`} />
            ))}
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 text-[10.5px] text-white/45">
            {segs.map((s) => (
              <span key={s} className="flex items-center gap-1.5">
                <i className={`h-1.5 w-1.5 rounded-full ${STATUS_BAR[s]}`} />
                {STATUS_TEXT[s]} <b className="font-semibold tabular-nums text-white/70">{counts[s].toLocaleString()}</b>
              </span>
            ))}
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>没有启用的订阅时,事件只落 outbox 不投递</span>
            <span>每拍读库 · 退避重试</span>
          </div>
        </div>
        <ReadoutCard label="送达率" value={total > 0 ? `${sentRate}%` : '—'} unit={total > 0 ? `SENT / ${total.toLocaleString()}` : ''}
          foot={counts.FAILED > 0 ? `${counts.FAILED.toLocaleString()} 条投递失败,点开可看错误` : '暂无投递失败'} />
        <ReadoutCard label="启用订阅" value={String(enabledHooks)} unit={`/ ${hooks.length} 个`} tone="muted"
          foot={enabledHooks === 0 ? '当前无任何端点在接收通知' : 'HMAC-SHA256 签名投递'} />
      </div>

      {/* ② 订阅 */}
      <div className="mt-3.5 card px-[22px] py-[18px]">
        <div className="flex items-start justify-between gap-3">
          <div>
            <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
              出站订阅 <span className="text-[11.5px] font-normal text-stone-400">{hooks.length} 个</span>
            </div>
            <div className="mt-1 text-[12px] text-stone-500">
              事件落库后由 leader 出队投递;订阅决定「发给谁、发哪些事件、发哪些任务」
            </div>
          </div>
          <button className="btn-primary !h-8 shrink-0" onClick={beginCreate}><Plus size={13} /> 新建订阅</button>
        </div>

        {hooks.length === 0 ? (
          <button onClick={beginCreate}
            className="mt-3.5 flex w-full flex-col items-center rounded-[14px] border border-dashed border-[color:var(--color-hairline)] bg-black/[0.015] px-4 py-8 transition-colors hover:border-stone-300 hover:bg-black/[0.035]">
            <span className="flex h-10 w-10 items-center justify-center rounded-full bg-muted-surface text-stone-400"><Send size={17} /></span>
            <span className="mt-2.5 text-[13px] font-medium text-stone-700">还没有订阅端点</span>
            <span className="mt-1 text-[11.5px] text-stone-400">登记一个 webhook URL,执行完成/失败/超时/死信事件才会外发</span>
          </button>
        ) : (
          <div className="mt-3.5 grid grid-cols-1 gap-2.5 md:grid-cols-2 xl:grid-cols-3">
            {hooks.map((h) => (
              <div key={h.id} className={`rounded-[14px] border p-3.5 ${h.enabled ? 'border-[color:var(--color-hairline)] bg-white' : 'border-dashed border-[color:var(--color-hairline)] bg-black/[0.02]'}`}>
                <div className="flex items-start gap-2">
                  <span className={`mt-[5px] h-1.5 w-1.5 shrink-0 rounded-full ${h.enabled ? 'bg-emerald-500' : 'bg-stone-300'}`} />
                  <span className="min-w-0 flex-1 break-all font-mono text-[12px] leading-[1.5] text-stone-800" title={h.url}>{h.url}</span>
                  <span className={`shrink-0 rounded-full px-1.5 py-[1px] text-[10.5px] font-medium ${h.enabled ? 'bg-emerald-50 text-emerald-700' : 'bg-stone-100 text-stone-500'}`}>
                    {h.enabled ? '启用' : '停用'}
                  </span>
                </div>
                <div className="mt-2.5 flex flex-wrap gap-1">
                  {h.kinds.length === 0
                    ? <span className="rounded-full bg-muted-surface px-1.5 py-[2px] text-[10.5px] text-stone-500">全部事件</span>
                    : h.kinds.map((k) => <span key={k} className="rounded-full bg-muted-surface px-1.5 py-[2px] text-[10.5px] text-stone-600">{KIND_TEXT[k] ?? k}</span>)}
                </div>
                <div className="mt-2.5 text-[11px] text-stone-400">
                  {SCOPE_TEXT[h.scopeMode]}{h.scopeMode !== 'ALL' && ` · ${h.selectedTaskIds.length + h.selectedDagIds.length} 项`}
                  <span className="mx-1.5 text-stone-300">·</span>最多 {h.maxAttempts} 次 / {h.backoffMs}ms 退避
                </div>
                <div className="mt-3 flex items-center gap-1 border-t border-[color:var(--color-hairline)] pt-2.5">
                  <button className="btn-ghost !h-7" onClick={() => toggle(h)}>{h.enabled ? '停用' : '启用'}</button>
                  <button className="btn-ghost !h-7" onClick={() => beginEdit(h)}>编辑</button>
                  <button className="btn-ghost !h-7 !text-red-500 hover:!bg-red-50" onClick={() => remove(h)} title="删除订阅(历史保留)">
                    <Trash2 size={12} />
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>

      {/* ③ 投递历史 */}
      <div className="mt-3.5 card px-[22px] py-[18px]">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
              投递历史 <span className="text-[11.5px] font-normal text-stone-400">{notifs.total.toLocaleString()} 条</span>
            </div>
            <div className="mt-1 text-[12px] text-stone-500">点任意一行查看完整 HTTP 信封、payload 与失败原因</div>
          </div>
          <div className="flex items-center gap-1">
            {[['', '全部'], ['SENT', '已送达'], ['FAILED', '失败'], ['PENDING', '待投递']].map(([v, label]) => (
              <button key={v} onClick={() => setStatusFilter(v)}
                className={`rounded-full px-2.5 py-[4px] text-[11.5px] transition-colors ${statusFilter === v
                  ? 'bg-[color:var(--color-ink)] text-white' : 'bg-muted-surface text-stone-500 hover:text-stone-800'}`}>
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="mt-3 table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th className="w-[132px]">时间</th>
                <th className="w-[104px]">事件</th>
                <th>目标 · 结果</th>
                <th className="w-[170px]">投递给</th>
                <th className="w-[104px]">状态</th>
                <th className="w-[26px]" />
              </tr>
            </thead>
            <tbody>
              {notifs.items.map((n) => {
                const p = parsePayload(n.payload);
                const terminal = typeof p?.terminal === 'string' ? p.terminal as string : null;
                const failed = typeof p?.failedShards === 'number' ? p.failedShards as number : null;
                const totalShards = typeof p?.shardCount === 'number' ? p.shardCount as number : null;
                const target = n.taskName ? `${n.taskName} 执行 #${n.targetId}` : n.targetType && n.targetId != null ? `${n.targetType} #${n.targetId}` : '—';
                return (
                  <tr key={n.id} className="cursor-pointer" onClick={() => setDetail(n)}>
                    <td className="whitespace-nowrap text-[11.5px] text-stone-500" title={fmtTime(n.createdAt)}>
                      {fmtRelative(n.createdAt)}
                    </td>
                    <td><span className="rounded-full bg-muted-surface px-1.5 py-[2px] text-[10.5px] font-medium text-stone-600">
                      {KIND_TEXT[n.kind] ?? n.kind}
                    </span></td>
                    <td className="min-w-0">
                      <div className="truncate text-[12.5px] font-medium text-stone-800">{target}</div>
                      {terminal != null && <div className="mt-0.5 truncate text-[11px] text-stone-400">
                        {TERMINAL_TEXT[terminal] ?? terminal}{failed != null && totalShards != null && failed > 0 && ` · 失败 ${failed}/${totalShards}`}
                      </div>}
                    </td>
                    <td className="max-w-[170px] truncate font-mono text-[11px] text-stone-400" title={n.deliveredTo.join('、')}>
                      {n.deliveredTo.length > 0 ? n.deliveredTo.join('、') : '无订阅'}
                    </td>
                    <td>
                      <span className={`rounded-full px-2 py-[2px] text-[10.5px] font-medium ${STATUS_CHIP[n.status] ?? ''}`}>
                        {STATUS_TEXT[n.status] ?? n.status}{n.attempts > 1 && ` · ${n.attempts}次`}
                      </span>
                    </td>
                    <td className="text-stone-300"><ArrowUpRight size={13} /></td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {notifs.items.length === 0 && <div className="py-12 text-center text-[12.5px] text-stone-400">
            该状态下暂无投递记录 —— 事件经 outbox 由 leader 逐拍投递
          </div>}
        </div>
        <Pager total={notifs.total} offset={notifs.offset} limit={notifs.limit} onPage={(o) => loadNotifs(o, notifs.limit)} />
      </div>

      {/* 投递详情抽屉 */}
      <Drawer open={detail !== null} onClose={() => setDetail(null)} width="680px"
        title={detail ? `#${detail.id} · ${KIND_TEXT[detail.kind] ?? detail.kind}` : ''}
        sub={detail ? `${fmtTime(detail.createdAt)} · ${STATUS_TEXT[detail.status] ?? detail.status} · ${detail.attempts} 次尝试` : undefined}>
        {detail && <div className="space-y-5">
          <div className="grid grid-cols-2 gap-x-5 gap-y-3 rounded-[14px] bg-black/[0.025] p-3.5">
            <Field label="目标">{detail.taskName ? `${detail.taskName} · 执行 #${detail.targetId}` : `${detail.targetType ?? '—'} #${detail.targetId ?? '—'}`}</Field>
            <Field label="投递状态">{STATUS_TEXT[detail.status] ?? detail.status}</Field>
            <Field label="投递给">{detail.deliveredTo.length > 0 ? detail.deliveredTo.join('、') : '无订阅'}</Field>
            <Field label="投递完成">{detail.sentAt ? fmtTime(detail.sentAt) : '—'}</Field>
          </div>
          {parsePayload(detail.payload) && <CodeBlock label="事件 payload" text={prettyBody(detail.payload!)} />}
          {detail.resultPayload && <CodeBlock label="结果 payload" text={prettyBody(detail.resultPayload)} />}
          {detail.deliveredBody
            ? <CodeBlock label="HTTP 信封(HMAC-SHA256 签名即此字节)" text={prettyBody(detail.deliveredBody)} />
            : <div className="rounded-[13px] bg-muted-surface px-3.5 py-3 text-[11.5px] text-stone-500">
                尚未投递 —— 没有生成 HTTP 信封
              </div>}
          {detail.lastError && <div>
            <div className="mb-1.5 text-[11.5px] font-medium text-red-600">最后一次错误</div>
            <pre className="overflow-auto rounded-[13px] bg-red-50 p-3.5 font-mono text-[11.5px] leading-relaxed text-red-700 whitespace-pre-wrap break-all">{detail.lastError}</pre>
          </div>}
        </div>}
      </Drawer>

      {/* 订阅编辑抽屉 */}
      <Drawer open={formOpen} onClose={resetForm} width="620px"
        title={id == null ? '新建 webhook 订阅' : `编辑订阅 #${id}`}
        sub="登记端点后,命中订阅条件的执行事件会由 leader 逐拍投递"
        footer={<div className="flex items-center justify-end gap-2">
          <button className="btn-ghost" onClick={resetForm}>取消</button>
          <button className="btn-primary" onClick={() => void submit()} disabled={busy || !url.trim()}>
            {busy ? '保存中…' : id == null ? '创建订阅' : '保存修改'}
          </button>
        </div>}>
        <div className="space-y-6">
          <div>
            <div className="section-label">投递目标</div>
            <label className="field mt-2.5">
              <span className="label">URL(必填)</span>
              <input className="input font-mono" placeholder="https://hooks.example.com/x" value={url}
                onChange={(e) => setUrl(e.target.value)} />
            </label>
          </div>
          <div>
            <div className="section-label">订阅事件</div>
            <div className="mt-2.5"><MultiSelect label="Kinds(不选 = 订阅全部)"
              options={KINDS_OPTIONS} selected={kinds} onChange={setKinds} empty="订阅全部事件" /></div>
            <label className="field mt-3" style={{ maxWidth: 160 }}>
              <span className="label">最大尝试次数</span>
              <input className="input" type="number" min={1} value={maxAttempts}
                onChange={(e) => setMaxAttempts(Number(e.target.value))} />
            </label>
          </div>
          <div>
            <div className="section-label">任务范围</div>
            <div className="mt-2.5 grid grid-cols-3 gap-2">
              {(['ALL', 'INCLUDE', 'EXCLUDE'] as const).map((m) => (
                <button key={m} onClick={() => setScopeMode(m)}
                  className={`rounded-[12px] border px-3 py-2.5 text-left transition-colors ${scopeMode === m
                    ? 'border-[color:var(--color-ink)] bg-black/[0.025]' : 'border-[color:var(--color-hairline)] hover:border-stone-300'}`}>
                  <div className="text-[12px] font-medium text-stone-800">{SCOPE_TEXT[m]}</div>
                  <div className="mt-0.5 text-[10.5px] text-stone-400">
                    {m === 'ALL' ? '所有任务与工作流' : m === 'INCLUDE' ? '仅选中的' : '排除选中的'}
                  </div>
                </button>
              ))}
            </div>
            {scopeMode !== 'ALL' && <div className="mt-3 grid grid-cols-2 gap-3">
              <MultiSelect label={scopeMode === 'INCLUDE' ? '白名单任务' : '黑名单任务'}
                options={tasks.map((t) => ({ id: t.id, name: t.name }))}
                selected={selTasks} onChange={setSelTasks} empty="暂无可选任务" />
              <MultiSelect label={scopeMode === 'INCLUDE' ? '白名单工作流' : '黑名单工作流'}
                options={dags.map((d) => ({ id: d.id, name: d.name }))}
                selected={selDags} onChange={setSelDags} empty="暂无可选工作流" />
            </div>}
          </div>
        </div>
      </Drawer>
    </div>
  );
}
