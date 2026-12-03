// web/src/pages/AuditPage.tsx —— append-only 操作审计 + 取证链校验。
// v5 mono editorial:黑 hero 放取证链状态,筛选折叠,审计流改成时间线 + 详情抽屉。
import { useCallback, useEffect, useState } from 'react';
import { fmtTime } from '../lib/format';
import { archiveAudits, getAuditIntegrity, listAuditActions, listAudits } from '../api/client';
import { useInterval } from '../lib/useInterval';
import { AuditEntry, AuditIntegrity } from '../api/types';
import Pager from '../components/Pager';
import { Check, ChevronDown, Download, Filter, Link2, ScrollText, ShieldCheck, Trash2, X } from 'lucide-react';
import { Drawer, PageHeader, ReadoutCard } from '../components/ui';

const PAGE_SIZE = 20;
// 目标类型是稳定枚举(TargetType);动作列表随数据变化,从 GET /audits/actions 拉取。
const TARGET_TYPES = ['task', 'execution', 'shard', 'dag', 'dag_run', 'alert', 'none'];

const metaSummary = (m: string | null) => {
  if (!m) return '—';
  try {
    const o = JSON.parse(m);
    const keys = Object.keys(o);
    return keys.length === 0 ? '{}' : keys.map((k) => `${k}=${JSON.stringify(o[k])}`).join(' · ');
  } catch { return m; }
};
const ESC = (v: unknown) => v === null || v === undefined ? '∅' : JSON.stringify(v);
const diffCount = (d: string | null) => {
  if (!d) return 0;
  try { return Object.keys(JSON.parse(d) as Record<string, unknown>).length; } catch { return 0; }
};
const diffSummary = (d: string | null) => {
  if (!d) return '—';
  try {
    const o = JSON.parse(d) as Record<string, [unknown, unknown]>;
    const keys = Object.keys(o);
    return keys.length === 0 ? '—' : keys.map((k) => `${k}: ${ESC(o[k][0])} → ${ESC(o[k][1])}`).join(' · ');
  } catch { return d; }
};
const prettyJson = (s: string | null) => {
  if (!s) return '—';
  try { return JSON.stringify(JSON.parse(s), null, 2); } catch { return s; }
};
function JsonBlock({ label, text, tone = 'ink' }: { label: string; text: string; tone?: 'ink' | 'muted' }) {
  return (
    <div>
      <div className="mb-1.5 text-[11.5px] font-medium text-stone-500">{label}</div>
      <pre className={`max-h-[300px] overflow-auto rounded-[13px] p-3.5 font-mono text-[11.5px] leading-[1.65] whitespace-pre-wrap break-all ${tone === 'ink' ? 'bg-[#1b1b19] text-stone-300' : 'bg-muted-surface text-stone-600'}`}>
        {text}
      </pre>
    </div>
  );
}

export default function AuditPage() {
  const [rows, setRows] = useState<AuditEntry[]>([]);
  const [total, setTotal] = useState(0);
  const [integrity, setIntegrity] = useState<AuditIntegrity | null>(null);
  const [actions, setActions] = useState<string[]>([]);
  const [showFilters, setShowFilters] = useState(false);
  const [detail, setDetail] = useState<AuditEntry | null>(null);
  const [archiveOpen, setArchiveOpen] = useState(false);
  const [archiveOlderThan, setArchiveOlderThan] = useState('');
  const [archiveMsg, setArchiveMsg] = useState<string | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [operator, setOperator] = useState('');
  const [action, setAction] = useState('');
  const [targetType, setTargetType] = useState('');
  const [targetId, setTargetId] = useState('');
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [hasDiff, setHasDiff] = useState(false);
  const [diffField, setDiffField] = useState('');
  const [beforeField, setBeforeField] = useState('');
  const [metaField, setMetaField] = useState('');
  const [offset, setOffset] = useState(0);

  const filters = useCallback(() => {
    const nid = Number(targetId);
    const f: { operator?: string; action?: string; targetType?: string; targetId?: number;
      from?: string; to?: string; hasDiff?: boolean; diffField?: string; beforeField?: string; metaField?: string } = {};
    if (operator !== '') f.operator = operator;
    if (action !== '') f.action = action;
    if (targetType !== '') f.targetType = targetType;
    if (targetId !== '' && !Number.isNaN(nid)) f.targetId = nid;
    if (from !== '') f.from = new Date(from).toISOString();
    if (to !== '') f.to = new Date(to).toISOString();
    if (hasDiff) f.hasDiff = true;
    if (diffField !== '') f.diffField = diffField;
    if (beforeField !== '') f.beforeField = beforeField;
    if (metaField !== '') f.metaField = metaField;
    return f;
  }, [operator, action, targetType, targetId, from, to, hasDiff, diffField, beforeField, metaField]);

  const load = useCallback(async () => {
    try {
      const page = await listAudits({ ...filters(), limit: PAGE_SIZE, offset });
      setRows(page.items); setTotal(page.total); setErr(null);
    } catch (e) { setErr(String(e)); }
  }, [filters, offset]);

  const checkIntegrity = async () => {
    try { setIntegrity(await getAuditIntegrity()); setErr(null); }
    catch (e) { setErr(String(e)); }
  };
  useEffect(() => { load(); checkIntegrity(); }, [load]); // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { listAuditActions().then(setActions).catch(() => setActions([])); }, []);
  useInterval(load, 5000);

  const exportHref = useCallback(() => {
    const q = new URLSearchParams();
    for (const [k, v] of Object.entries(filters())) q.set(k, String(v));
    const s = q.toString();
    return `/api/v1/audits/export${s ? `?${s}` : ''}`;
  }, [filters]);

  const doArchive = async () => {
    if (!archiveOlderThan) return;
    try {
      const r = await archiveAudits(new Date(archiveOlderThan).toISOString(), 1000);
      setArchiveMsg(`已归档 ${r.archived} 条(< ${r.olderThan})`);
      setNotice(`已归档 ${r.archived} 条审计记录,取证链已重补`);
      setErr(null); setArchiveOpen(false); setOffset(0);
      await load(); await checkIntegrity();
    } catch (e) { setErr(String(e)); }
  };

  const activeFilters = Object.entries(filters());
  const resetFilters = () => {
    setOperator(''); setAction(''); setTargetType(''); setTargetId(''); setFrom(''); setTo('');
    setHasDiff(false); setDiffField(''); setBeforeField(''); setMetaField(''); setOffset(0);
  };
  const chainPct = integrity && integrity.totalRecords > 0
    ? Math.round((integrity.chainedRecords / integrity.totalRecords) * 100) : 0;

  return (
    <div>
      <PageHeader title="审计" sub="append-only 操作记录 · 取证链校验 · 每 5 秒自动刷新"
        actions={<>
          <button className="btn-ghost" onClick={() => checkIntegrity()} title="重新校验哈希链">
            <ShieldCheck size={13} /> 校验
          </button>
          <a className="btn-ghost" download="audits.csv" href={exportHref()}><Download size={13} /> 导出</a>
          <button className="btn-ghost" onClick={() => setArchiveOpen(true)}><Trash2 size={13} /> 归档</button>
        </>} />

      {notice && <div className="mb-3.5 flex items-center gap-2 rounded-[12px] bg-emerald-50 px-3.5 py-2 text-[12.5px] text-emerald-700">
        <Check size={13} /> {notice}
      </div>}
      {err && <div className="mb-3.5 rounded-[12px] bg-red-50 px-3.5 py-2 text-[12.5px] text-red-700">{err}</div>}

      {/* ① hero + 两张读数卡 */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            取证链 <Link2 size={11} className="text-white/25" />
          </div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
              {integrity ? integrity.totalRecords.toLocaleString() : '—'}
            </span>
            <span className="text-[12.5px] text-white/50">条链式记录</span>
            {integrity && <span className={`ml-auto rounded-full px-2 py-[2px] text-[11px] font-medium ${integrity.verified
              ? 'bg-white/[0.10] text-emerald-300' : 'bg-red-500/20 text-red-300'}`}>
              {integrity.verified ? '链完整' : '已篡改'}
            </span>}
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            <span className={`h-full rounded-full ${integrity?.verified ? 'bg-emerald-400' : 'bg-red-400'}`}
              style={{ width: `${chainPct}%` }} />
          </div>
          <div className="mt-2.5 text-[10.5px] text-white/45">
            {integrity?.verified
              ? `${integrity.chainedRecords.toLocaleString()} / ${integrity.totalRecords.toLocaleString()} 行已入链 · SHA-256 前后哈希相扣`
              : integrity?.firstTamperedId != null
                ? `首个异常行 #${integrity.firstTamperedId} —— 该行之后无法自证未被改动`
                : '校验中…'}
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>只记录操作者主动动作,系统状态迁移不入账</span>
            <span>5s 自动刷新</span>
          </div>
        </div>
        <ReadoutCard label="当前结果" value={total.toLocaleString()} unit="条"
          foot={activeFilters.length > 0 ? `已启用 ${activeFilters.length} 项筛选` : '未加筛选 · 全量记录'} />
        <ReadoutCard label="动作种类" value={String(actions.length)} unit="种" tone="muted"
          foot={actions.length > 0 ? '选项随数据自动出现' : '暂无动作记录'} />
      </div>

      {/* ② 筛选条:默认收起,活动条件以 chip 显示 */}
      <div className="mt-3.5 card px-[22px] py-[14px]">
        <div className="flex flex-wrap items-center gap-2">
          <button className="btn-ghost !h-8" onClick={() => setShowFilters((v) => !v)}>
            <Filter size={13} /> 筛选
            {activeFilters.length > 0 && <span className="ml-0.5 rounded-full bg-[color:var(--color-ink)] px-1.5 text-[10px] font-semibold text-white">{activeFilters.length}</span>}
            <ChevronDown size={12} className={`transition-transform ${showFilters ? 'rotate-180' : ''}`} />
          </button>
          {activeFilters.length === 0
            ? <span className="text-[12px] text-stone-400">按操作者 / 动作 / 目标 / 时间 / 字段变更筛选,结果实时更新</span>
            : activeFilters.map(([k, v]) => (
              <button key={k} onClick={() => {
                setOffset(0);
                const clear: Record<string, () => void> = {
                  operator: () => setOperator(''), action: () => setAction(''), targetType: () => setTargetType(''),
                  targetId: () => setTargetId(''), from: () => setFrom(''), to: () => setTo(''),
                  hasDiff: () => setHasDiff(false), diffField: () => setDiffField(''),
                  beforeField: () => setBeforeField(''), metaField: () => setMetaField(''),
                };
                clear[k]?.();
              }} className="flex items-center gap-1 rounded-full bg-muted-surface px-2.5 py-[4px] text-[11.5px] text-stone-600 hover:text-stone-900"
                title="点击移除该条件">
                <span className="text-stone-400">{k}</span> {String(v)} <X size={10} className="text-stone-400" />
              </button>
            ))}
          {activeFilters.length > 0 && <button className="ml-auto text-[11.5px] text-stone-400 underline-offset-2 hover:text-stone-700 hover:underline" onClick={resetFilters}>清空全部</button>}
        </div>

        {showFilters && <div className="mt-3.5 grid grid-cols-2 gap-x-3 gap-y-2.5 border-t border-[color:var(--color-hairline)] pt-3.5 md:grid-cols-3 xl:grid-cols-5">
          <label className="field"><span className="label">操作者</span>
            <input className="input" placeholder="子串匹配" value={operator}
              onChange={(e) => { setOperator(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">动作</span>
            <select className="input" value={action} onChange={(e) => { setAction(e.target.value); setOffset(0); }}>
              <option value="">全部</option>{actions.map((a) => <option key={a} value={a}>{a}</option>)}
            </select></label>
          <label className="field"><span className="label">目标类型</span>
            <select className="input" value={targetType} onChange={(e) => { setTargetType(e.target.value); setOffset(0); }}>
              <option value="">全部</option>{TARGET_TYPES.map((t) => <option key={t} value={t}>{t}</option>)}
            </select></label>
          <label className="field"><span className="label">目标 ID</span>
            <input className="input" inputMode="numeric" placeholder="资源主键" value={targetId}
              onChange={(e) => { setTargetId(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">开始</span>
            <input className="input" type="datetime-local" value={from}
              onChange={(e) => { setFrom(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">结束</span>
            <input className="input" type="datetime-local" value={to}
              onChange={(e) => { setTo(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">有变更</span>
            <select className="input" value={hasDiff ? 'yes' : ''} onChange={(e) => { setHasDiff(e.target.value === 'yes'); setOffset(0); }}>
              <option value="">全部</option><option value="yes">仅有 diff</option>
            </select></label>
          <label className="field"><span className="label">变更字段</span>
            <input className="input" placeholder="如 cron" value={diffField}
              onChange={(e) => { setDiffField(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">快照字段</span>
            <input className="input" placeholder="如 shardCount" value={beforeField}
              onChange={(e) => { setBeforeField(e.target.value); setOffset(0); }} /></label>
          <label className="field"><span className="label">meta 字段</span>
            <input className="input" placeholder="如 name" value={metaField}
              onChange={(e) => { setMetaField(e.target.value); setOffset(0); }} /></label>
        </div>}
      </div>

      {/* ③ 审计时间线 */}
      <div className="mt-3.5 card px-[22px] py-[18px]">
        <div className="flex items-center justify-between gap-3">
          <div>
            <div className="text-[13px] font-semibold text-stone-900">操作时间线</div>
            <div className="mt-1 text-[12px] text-stone-500">点任意一条查看变更前后快照与 meta 原文</div>
          </div>
          <span className="text-[11px] tabular-nums text-stone-400">第 {Math.floor(offset / PAGE_SIZE) + 1} / {Math.max(1, Math.ceil(total / PAGE_SIZE))} 页</span>
        </div>

        {rows.length === 0 ? (
          <div className="py-14 text-center text-[12.5px] text-stone-400">没有符合条件的审计记录</div>
        ) : (
          <div className="mt-3.5">
            {rows.map((r, i) => {
              const nd = diffCount(r.diff);
              const t = fmtTime(r.occurredAt);
              return (
                <div key={r.id} className="group flex gap-3.5">
                  {/* 左:时间轴 */}
                  <div className="relative w-[92px] shrink-0 pt-[13px]">
                    {i < rows.length - 1 && <span className="absolute left-[3px] top-[26px] h-[calc(100%-12px)] w-px bg-[color:var(--color-hairline)]" />}
                    <span className="absolute left-0 top-[17px] h-[7px] w-[7px] rounded-full border-2 border-white bg-stone-300 ring-1 ring-[color:var(--color-hairline)] group-hover:bg-[color:var(--color-ink)]" />
                    <div className="pl-[16px] font-mono text-[11px] leading-none text-stone-500">{t.slice(6)}</div>
                    <div className="mt-1 pl-[16px] font-mono text-[10px] leading-none text-stone-300">{t.slice(0, 5)}</div>
                  </div>
                  {/* 右:事件卡 */}
                  <button key={r.id} onClick={() => setDetail(r)}
                    className="mb-1.5 min-w-0 flex-1 rounded-[13px] border border-transparent px-3 py-2.5 text-left transition-colors hover:border-[color:var(--color-hairline)] hover:bg-black/[0.02]">
                    <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                      <span className="font-mono text-[12.5px] font-semibold text-stone-800">{r.operator}</span>
                      <span className="text-[11px] text-stone-300">→</span>
                      <span className="rounded-full bg-muted-surface px-2 py-[2px] font-mono text-[11px] font-medium text-stone-700">{r.action}</span>
                      <span className="font-mono text-[11px] text-stone-400">{r.targetType}:{r.targetId}</span>
                      {nd > 0 && <span className="rounded-full bg-black/[0.05] px-1.5 py-[1px] text-[10px] font-medium text-stone-500">变更 {nd} 字段</span>}
                    </div>
                    <div className="mt-1.5 truncate font-mono text-[11px] text-stone-400" title={metaSummary(r.meta)}>{metaSummary(r.meta)}</div>
                  </button>
                </div>
              );
            })}
          </div>
        )}
        <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />
      </div>

      {/* 审计详情抽屉 */}
      <Drawer open={detail !== null} onClose={() => setDetail(null)} width="680px"
        title={detail ? detail.action : ''}
        sub={detail ? `${fmtTime(detail.occurredAt)} · ${detail.operator} · ${detail.targetType}:${detail.targetId}` : undefined}>
        {detail && <div className="space-y-5">
          {diffCount(detail.diff) > 0 && <>
            <JsonBlock label={`字段变更(${diffCount(detail.diff)})`} text={prettyJson(detail.diff)} />
            <div className="rounded-[12px] bg-emerald-50 px-3.5 py-2.5 font-mono text-[11.5px] leading-relaxed text-emerald-800">
              {diffSummary(detail.diff)}
            </div>
          </>}
          {detail.before && <JsonBlock label="操作前快照" text={prettyJson(detail.before)} />}
          <JsonBlock label="meta" text={prettyJson(detail.meta)} tone="muted" />
          <div className="grid grid-cols-2 gap-3 rounded-[13px] bg-black/[0.025] p-3.5 text-[11.5px]">
            <div><div className="text-stone-400">记录 ID</div><div className="mt-0.5 font-mono text-stone-700">#{detail.id}</div></div>
            <div><div className="text-stone-400">事件来源</div><div className="mt-0.5 font-mono text-stone-700">{detail.source ?? '—'}</div></div>
          </div>
        </div>}
      </Drawer>

      {/* 归档抽屉 */}
      <Drawer open={archiveOpen} onClose={() => setArchiveOpen(false)} width="520px"
        title="归档审计记录" sub="ADMIN 操作:早于该时点的记录移入归档表并即时重补取证链"
        footer={<div className="flex items-center justify-end gap-2">
          <button className="btn-ghost" onClick={() => setArchiveOpen(false)}>取消</button>
          <button className="btn-primary" onClick={() => void doArchive()} disabled={!archiveOlderThan}>归档</button>
        </div>}>
        <div className="space-y-4">
          <label className="field">
            <span className="label">归档早于</span>
            <input className="input" type="datetime-local" value={archiveOlderThan}
              onChange={(e) => setArchiveOlderThan(e.target.value)} />
          </label>
          <div className="rounded-[13px] bg-amber-50 px-3.5 py-3 text-[11.5px] leading-relaxed text-amber-800">
            归档是不可逆的运维动作,每批最多 1000 条。归档行从主表移出,取证链会即时重补以保持完整;界面上的总数随之下降。
          </div>
          {archiveMsg && <div className="text-[11.5px] text-emerald-700">{archiveMsg}</div>}
        </div>
      </Drawer>
    </div>
  );
}
