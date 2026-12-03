import { FormEvent, useCallback, useEffect, useState } from 'react';
import { fmtTime, fmtRelative } from '../lib/format';
import { listEventRoutes, listEvents, postEvent } from '../api/client';
import { InboundEvent } from '../api/types';
import Pager from '../components/Pager';
import { useInterval } from '../lib/useInterval';
import { ArrowRight, Mail, Send } from 'lucide-react';
import { PageHeader, ReadoutCard } from '../components/ui';

const PAGE_SIZE = 10;

/** 3b 事件触发器控制面:提交入站事件(落 PENDING 待 leader 事件引擎分派)+ 观察每条事件的路由分派状态。 */
export default function EventsPage() {
  const [events, setEvents] = useState<InboundEvent[]>([]);
  const [total, setTotal] = useState(0);
  const [offset, setOffset] = useState(0);
  const [routeKey, setRouteKey] = useState('order.created');
  const [dedupeKey, setDedupeKey] = useState('');
  const [payload, setPayload] = useState('{}');
  const [err, setErr] = useState<string | null>(null);
  const [ok, setOk] = useState<string | null>(null);
  const [routes, setRoutes] = useState<string[]>([]);

  const refresh = useCallback(() => {
    listEvents({ limit: PAGE_SIZE, offset }).then((page) => {
      setEvents(page.items); setTotal(page.total);
    }).catch((e) => setErr(String(e)));
  }, [offset]);
  useEffect(() => { refresh(); }, [refresh]);
  useInterval(refresh, 5000);
  useEffect(() => {
    listEventRoutes().then((rs) => setRoutes(rs.slice(0, 8))).catch(() => {});
  }, []);

  async function handleSubmit(e: FormEvent) {
    e.preventDefault();
    setErr(null); setOk(null);
    let payloadObj: unknown = {};
    try { payloadObj = payload.trim() ? JSON.parse(payload) : {}; }
    catch { setErr('payload 不是合法 JSON'); return; }
    if (!dedupeKey.trim()) { setErr('dedupeKey 必填(防重放)'); return; }
    try {
      const evt = await postEvent({ routeKey: routeKey.trim(), payload: payloadObj, dedupeKey: dedupeKey.trim() });
      setOk(`已入站事件 #${evt.id}(${evt.status});分派由 leader 事件引擎异步完成。`);
      setDedupeKey('');
      refresh();
    } catch (x) { setErr(String(x)); }
  }

  const dispatched = events.filter((e) => e.status === 'DISPATCHED').length;
  const pending = events.length - dispatched;
  const last = events[0];

  return (
    <div>
      <PageHeader title="事件" sub="提交入站事件 → 匹配订阅该 route_key 的任务 → 每个事件触发一轮执行"
        actions={<span className="kpi-chip">累计 <b className="font-semibold tabular-nums text-stone-900">{total.toLocaleString()}</b> 条</span>} />

      {err && <div className="mb-4 rounded-[13px] bg-red-50 px-3.5 py-2.5 text-[12.5px] text-red-700">{err}</div>}
      {ok && <div className="mb-4 rounded-[13px] bg-emerald-50 px-3.5 py-2.5 text-[12.5px] text-emerald-700">{ok}</div>}

      {/* ============ ① hero + 两张读数卡 ============ */}
      <div className="grid grid-cols-1 gap-3.5 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="text-[12.5px] font-medium text-white/55">事件流水</div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">{total.toLocaleString()}</span>
            <span className="text-[12.5px] text-white/50">条事件</span>
            <span className="ml-auto rounded-full bg-white/[0.10] px-2 py-[2px] text-[11px] text-white/55">本页 {events.length} 条</span>
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            <span className="h-full rounded-full bg-[#8cab97]" style={{ width: `${(dispatched / Math.max(1, events.length)) * 100}%` }}
              title={`本页已分派 ${dispatched} 条`} />
            <span className="h-full flex-1 rounded-full bg-[#d6d6cc]" title={`本页待分派 ${pending} 条`} />
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 text-[10.5px] text-white/45">
            <span className="flex items-center gap-1"><i className="h-1.5 w-1.5 rounded-full bg-[#8cab97]" />本页已分派 <b className="font-semibold tabular-nums text-white/70">{dispatched}</b></span>
            <span className="flex items-center gap-1"><i className="h-1.5 w-1.5 rounded-full bg-[#d6d6cc]" />待分派 <b className="font-semibold tabular-nums text-white/70">{pending}</b></span>
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>最新一条 {last ? fmtRelative(last.createdAt) : '—'}</span>
            <span>每 5s 刷新</span>
          </div>
        </div>
        <ReadoutCard label="本页已分派" value={String(dispatched)} unit={`/ ${events.length}`}
          foot="已匹配订阅任务并创建执行" />
        <ReadoutCard label="待分派" value={String(pending)} unit="条"
          foot="落库后由 leader 事件引擎异步处理" tone="muted" />
      </div>

      {/* ============ ② 提交表单 + 路由说明 ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 xl:grid-cols-[1.55fr_1fr]">
        <form onSubmit={handleSubmit} className="card p-[20px]">
          <div className="flex items-start justify-between gap-3">
            <div>
              <div className="text-[13px] font-semibold text-stone-900">提交事件</div>
              <div className="mt-1 text-[11.5px] text-stone-500">dedupeKey 相同的事件只会被受理一次</div>
            </div>
            <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-black/[0.045] text-stone-500">
              <Send size={14} />
            </span>
          </div>

          <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2">
            <label className="field">
              <span className="label">RouteKey</span>
              <input className="input font-mono" value={routeKey} onChange={(e) => setRouteKey(e.target.value)}
                placeholder="order.created" />
            </label>
            <label className="field">
              <span className="label">DedupeKey(须唯一)</span>
              <input className="input font-mono" value={dedupeKey} onChange={(e) => setDedupeKey(e.target.value)}
                placeholder="evt-uuid" />
            </label>
            <label className="field sm:col-span-2">
              <span className="label">Payload(JSON)</span>
              <textarea className="input !h-[74px] resize-none !py-2 font-mono !text-[12px]" value={payload}
                onChange={(e) => setPayload(e.target.value)} placeholder='{"oid":7}' />
            </label>
          </div>

          <div className="mt-3 flex flex-wrap items-center gap-1.5">
            <span className="mr-1 text-[10.5px] uppercase tracking-[0.08em] text-stone-400">常用路由</span>
            {(routes.length ? routes : ['order.created', 'order.update', 'ops']).map((r) => (
              <button key={r} type="button"
                className={`rounded-full border px-2.5 py-[3px] font-mono text-[11px] transition-colors ${routeKey === r ? 'border-[color:var(--color-ink)] bg-[color:var(--color-ink)] text-white' : 'border-[color:var(--color-hairline)] bg-white text-stone-500 hover:border-stone-300 hover:text-stone-900'}`}
                onClick={() => setRouteKey(r)}>{r}</button>
            ))}
          </div>

          <div className="mt-4 flex items-center justify-between border-t border-[color:var(--color-hairline)] pt-3">
            <span className="text-[11px] text-stone-400">提交后先落 PENDING,不阻塞当前页面</span>
            <button type="submit" className="btn-primary"><Send size={13} /> 提交事件</button>
          </div>
        </form>

        <div className="card card-muted flex flex-col p-[20px]">
          <div className="text-[13px] font-semibold text-stone-900">事件是怎么变成执行的</div>
          <div className="mt-4 space-y-0">
            {[
              ['01', '写入', '事件带 routeKey + dedupeKey 落库,重复 key 直接忽略。'],
              ['02', '匹配', 'leader 每拍扫描 PENDING,找出订阅该 route_key 且未暂停的任务。'],
              ['03', '分派', '每个匹配任务生成一轮执行,事件标记为 DISPATCHED 并记录关联 id。'],
            ].map(([n, t, d], i) => (
              <div key={n} className="relative flex gap-3 pb-4 last:pb-0">
                {i < 2 && <span className="absolute left-[11px] top-[25px] h-[calc(100%-18px)] w-px bg-black/10" />}
                <span className="z-10 flex h-[23px] w-[23px] shrink-0 items-center justify-center rounded-full border border-black/10 bg-white font-mono text-[10px] font-semibold text-stone-600">{n}</span>
                <div className="min-w-0 pt-0.5">
                  <div className="text-[12.5px] font-semibold text-stone-800">{t}</div>
                  <div className="mt-1 text-[11.5px] leading-relaxed text-stone-500">{d}</div>
                </div>
              </div>
            ))}
          </div>
          <div className="card-foot mt-auto text-[11px] text-stone-400">
            <span>订阅配置在「任务」页的事件触发器里</span>
            <ArrowRight size={12} />
          </div>
        </div>
      </div>

      {/* ============ ③ 事件流时间线 ============ */}
      <div className="card mt-3.5 p-[20px]">
        <div className="flex items-center justify-between">
          <div className="text-[13px] font-semibold text-stone-900">事件流</div>
          <span className="text-[11px] text-stone-400">共 {total.toLocaleString()} 条 · 每 5s 刷新</span>
        </div>
        {events.length === 0 ? (
          <div className="flex flex-col items-center px-6 py-14 text-center">
            <span className="flex h-11 w-11 items-center justify-center rounded-full bg-black/[0.04] text-stone-400"><Mail size={19} /></span>
            <div className="mt-3 text-[14px] font-semibold text-stone-800">还没有事件</div>
            <div className="mt-1.5 max-w-[380px] text-[12px] leading-relaxed text-stone-500">
              在上方提交一条带 dedupeKey 的事件;只有订阅了该 routeKey 的任务会被触发。
            </div>
          </div>
        ) : (
          <div className="mt-4">
            {events.map((e, i) => (
              <div key={e.id} className="relative flex gap-3.5 pb-4 last:pb-0">
                {i < events.length - 1 && <span className="absolute left-[5px] top-[16px] h-[calc(100%-10px)] w-px bg-[color:var(--color-hairline)]" />}
                <span className={`z-10 mt-[5px] h-[11px] w-[11px] shrink-0 rounded-full border-2 border-white ${e.status === 'DISPATCHED' ? 'bg-emerald-600' : 'bg-stone-400'}`}
                  style={{ boxShadow: '0 0 0 1px var(--color-hairline)' }} />
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-mono text-[12.5px] font-medium text-stone-900">{e.routeKey}</span>
                    <span className={`badge ${e.status === 'DISPATCHED' ? 'badge-green' : 'badge-slate'}`}>
                      {e.status === 'DISPATCHED' ? '已分派' : '待分派'}
                    </span>
                    <span className="ml-auto text-[11px] tabular-nums text-stone-400" title={fmtTime(e.createdAt)}>
                      #{e.id} · {fmtRelative(e.createdAt)}
                    </span>
                  </div>
                  <div className="mt-1.5 flex flex-wrap items-center gap-x-5 gap-y-1 text-[11.5px] text-stone-500">
                    <span className="min-w-0 truncate"><span className="text-stone-400">payload </span>
                      <code className="font-mono text-stone-600">{e.payload ?? '—'}</code></span>
                    <span><span className="text-stone-400">任务 </span>{e.taskId != null ? `#${e.taskId}` : '—'}</span>
                    <span><span className="text-stone-400">执行 </span>{e.executionId != null ? `#${e.executionId}` : '—'}</span>
                  </div>
                </div>
              </div>
            ))}
          </div>
        )}
        <Pager total={total} offset={offset} limit={PAGE_SIZE} onPage={setOffset} />
      </div>
    </div>
  );
}
