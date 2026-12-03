// web/src/pages/AlertsPage.tsx —— 治理·告警/健康 landing:渲染后端 AlertEngine 迁移出的 episode
// (status='OPEN' 活动分诊 + status='RESOLVED' 历史页签)。前端不做阈值/gauge 聚合,只读只渲染。
//
// 版式(mono editorial / Corbel 语汇):
//  ① 黑色 hero 卡:运行状态一句话 + 严重度堆叠条 + 分档图例(整页视觉锚点)
//  ② 三张分档卡:严重 / 高 / 中 的存量
//  ③ 告警卡双列网格:左侧 severity 竖条 + 当前值大数字 + 已持续时长 + 下钻
//  ④ 历史页签保留表格,补「持续时长」列 —— 复盘时这才是关键量。
import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { ArrowUpRight, CheckCircle2, Clock, Info, Loader2, RefreshCw, UserCheck, X } from 'lucide-react';
import Pager from '../components/Pager';
import { ackAlert, listAlertEpisodes, listAlertHistory, me, unackAlert } from '../api/client';
import { AlertEpisodeView, Page } from '../api/types';
import { useInterval } from '../lib/useInterval';
import { fmtTime } from '../lib/format';
import { PageHeader } from '../components/ui';

/** 规则 id → 人话标题(镜像 NotificationsPage KIND_LABELS;未知回落原文)。 */
const RULE_LABELS: Record<string, string> = {
  'audit-tamper': '审计取证链',
  'dlq-depth': 'DLQ 积压',
  'delivery-failed': '通知投递失败',
  'failure-rate': '执行失败率',
  'p95-latency': '父延迟偏高',
  'worker-offline': 'worker 全部离线',
  'task-failure-rate': '任务失败聚集',
  'dag-run-failed': 'DAG 批次失败',
  'stuck-alive': '运行卡死',
  'reconcile-backlog': '对账积压',
};

/** 规则 id → 下钻所属页。 */
const RULE_DRILLDOWN: Record<string, string> = {
  'audit-tamper': '/audits',
  'dlq-depth': '/dlq',
  'delivery-failed': '/notifications',
  'failure-rate': '/metrics',
  'p95-latency': '/metrics',
  'worker-offline': '/metrics',
  'task-failure-rate': '/tasks',
  'dag-run-failed': '/dags',
  'stuck-alive': '/stuck',
  'reconcile-backlog': '/reconcile',
};

type Sev = AlertEpisodeView['severity'];

/** 三档严重度外观:语义色只用于「点 / 竖条 / 文字」,不做整块彩色底。 */
const SEV: Record<Sev, { label: string; dot: string; text: string; bar: string; hint: string }> = {
  critical: { label: '严重', dot: 'bg-red-500', text: 'text-red-600', bar: '#c0392b', hint: '需立即介入' },
  high: { label: '高', dot: 'bg-orange-500', text: 'text-orange-600', bar: '#d97a06', hint: '尽快处理' },
  medium: { label: '中', dot: 'bg-amber-500', text: 'text-amber-600', bar: '#d4a211', hint: '关注趋势' },
};
const SEV_ORDER: Sev[] = ['critical', 'high', 'medium'];
const RANK: Record<Sev, number> = { critical: 0, high: 1, medium: 2 };

const targetText = (e: AlertEpisodeView) => e.targetName ?? '全局';
const ruleText = (e: AlertEpisodeView) => RULE_LABELS[e.rule] ?? e.rule;
const drilldown = (e: AlertEpisodeView) => RULE_DRILLDOWN[e.rule] ?? '/alerts';

/**
 * 持续时长:from → to(缺 to 则到现在),输出 12s / 8m / 3h12m / 2d4h。
 * 活动卡每 5s 轮询重渲染,所以「已持续」会自己往前走。
 */
function duration(from: string | null | undefined, to?: string | null | undefined): string {
  if (!from) return '—';
  const a = new Date(from).getTime();
  const b = to ? new Date(to).getTime() : Date.now();
  if (Number.isNaN(a) || Number.isNaN(b)) return '—';
  const s = Math.max(0, Math.round((b - a) / 1000));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  if (h < 24) return m % 60 ? `${h}h${m % 60}m` : `${h}h`;
  const d = Math.floor(h / 24);
  return h % 24 ? `${d}d${h % 24}h` : `${d}d`;
}

const HISTORY_LIMIT = 20;

export default function AlertsPage() {
  const [active, setActive] = useState<AlertEpisodeView[]>([]);
  const [history, setHistory] = useState<Page<AlertEpisodeView>>({ items: [], total: 0, offset: 0, limit: HISTORY_LIMIT });
  const [activeErr, setActiveErr] = useState<string | null>(null);
  const [historyErr, setHistoryErr] = useState<string | null>(null);
  const [checkedAt, setCheckedAt] = useState<Date | null>(null);
  const [activeTab, setActiveTab] = useState<'active' | 'history'>('active');
  const [refreshing, setRefreshing] = useState(false);
  /** 当前操作者名:认清领卡上的「我认领 / alice 认领」到底是不是自己点的那一下。 */
  const [myName, setMyName] = useState<string | null>(null);
  /** 正在提交的 episode id:只禁用那一张卡的按钮,不冻结整页。 */
  const [busyId, setBusyId] = useState<number | null>(null);
  /** 认领类操作的失败提示(409「已被 bob 认领」等)。与 activeErr/historyErr 分开:
   *  前者是"你这次点击没成功",后者是"数据读不到",语义不同,样式也不同。 */
  const [opErr, setOpErr] = useState<string | null>(null);

  /** 加载活动 episode(status='OPEN')。失败置 activeErr(仅降级提示,不清空已渲染列表)。 */
  const loadActive = async () => {
    try {
      setActive(await listAlertEpisodes());
      setActiveErr(null);
    } catch (e) {
      setActiveErr(`读取活动告警失败:${String(e)}`);
    }
    setCheckedAt(new Date());
  };

  /** 加载已解决历史分页。 */
  const loadHistory = async (offset = 0, limit = HISTORY_LIMIT) => {
    try {
      setHistory(await listAlertHistory({ limit, offset }));
      setHistoryErr(null);
    } catch (e) {
      setHistoryErr(`读取告警历史失败:${String(e)}`);
    }
  };

  const reload = async () => {
    setRefreshing(true);
    await Promise.all([loadActive(), loadHistory(history.offset, history.limit)]);
    setRefreshing(false);
  };

  useEffect(() => {
    void loadActive();
    void loadHistory(0, HISTORY_LIMIT);
    void me().then((r) => setMyName(r.operator?.name ?? null)).catch(() => { /* 未登录由 AuthGate 拦,这里静默 */ });
    /* eslint-disable-next-line react-hooks/exhaustive-deps */
  }, []);
  useInterval(() => { void loadActive(); }, 5000);

  /** 认领 / 接手 / 解除:就地替换那一行,不整表重载(避免列表跳动)。
   *  失败(如已被他人认领)→ 顶部琥珀条显示后端原话,并重新拉一次真实状态,
   *  因为这种 409 通常意味着「别人刚好也在处理」,页面上的数据已经过时了。 */
  const act = async (ep: AlertEpisodeView, kind: 'ack' | 'takeover' | 'unack') => {
    setBusyId(ep.id);
    setOpErr(null);
    try {
      const updated = kind === 'unack' ? await unackAlert(ep.id) : await ackAlert(ep.id, kind === 'takeover');
      setActive((prev) => prev.map((x) => (x.id === updated.id ? updated : x)));
    } catch (err) {
      setOpErr((err as Error).message ?? String(err));
      void loadActive();
    } finally {
      setBusyId(null);
    }
  };

  /** 分档计数(active 全量,不受排序影响)。 */
  const counts = useMemo(() => {
    const c: Record<Sev, number> = { critical: 0, high: 0, medium: 0 };
    for (const e of active) c[e.severity] += 1;
    return c;
  }, [active]);

  /** 前端再排一次:critical → high → medium(后端已排序,但下钻回来的顺序不做假设)。 */
  const sorted = useMemo(
    () => [...active].sort((a, b) => RANK[a.severity] - RANK[b.severity]),
    [active],
  );

  /** 分诊关键切分:没人认领的排在前面(真需要人动手),已认领的折到下面「处理中」。 */
  const unacked = useMemo(() => sorted.filter((e) => !e.ackedBy), [sorted]);
  const acked = useMemo(() => sorted.filter((e) => !!e.ackedBy), [sorted]);

  const healthy = active.length === 0 && !activeErr;

  return (
    <>
      <PageHeader
        title="告警"
        sub="治理 · 健康 —— AlertEngine 推出的告警 episode,按严重度分诊,逐条可下钻"
        actions={
          <>
            <div className="seg">
              <button className={`seg-item${activeTab === 'active' ? ' seg-item-active' : ''}`}
                onClick={() => setActiveTab('active')}>
                待处理 <span className="tabular-nums">{active.length}</span>
              </button>
              <button className={`seg-item${activeTab === 'history' ? ' seg-item-active' : ''}`}
                onClick={() => setActiveTab('history')}>历史</button>
            </div>
            <button className="btn-secondary" type="button" onClick={() => void reload()} disabled={refreshing}>
              <RefreshCw size={13} className={refreshing ? 'animate-spin' : ''} />
              刷新
            </button>
          </>
        }
      />

      {(activeErr || historyErr) && (
        <div className="mb-3.5 flex items-center gap-2 rounded-[14px] border border-red-200 bg-white px-4 py-2.5 text-[12.5px] text-red-700">
          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-red-500" />
          {activeErr ?? historyErr}
        </div>
      )}

      {/* 认领类操作失败(多半是 409:别人刚认领了同一条)。琥珀而非红色 —— 这不是系统故障,
          是一次"你来晚了一步"的协作冲突,并且已经自动重新拉取了真实状态。 */}
      {opErr && (
        <div className="mb-3.5 flex items-center gap-2 rounded-[14px] border border-amber-200 bg-white px-4 py-2.5 text-[12.5px] text-amber-800">
          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-amber-500" />
          <span className="min-w-0 flex-1">{opErr}</span>
          <button type="button" className="shrink-0 text-amber-500 hover:text-amber-800"
            onClick={() => setOpErr(null)} aria-label="关闭提示">
            <X size={13} />
          </button>
        </div>
      )}

      {activeTab === 'active' ? (
        <>
          {/* ============ 顶部:黑色 hero(状态 + 堆叠条) + 三张分档卡 ============ */}
          <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-[2fr_1fr_1fr_1fr]">
            <div className="card-ink flex min-h-[152px] flex-col p-[22px]">
              <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
                运行状态 <Info size={11} className="text-white/25" />
              </div>
              <div className="mt-2.5 flex items-baseline gap-2.5">
                {healthy ? (
                  <>
                    <span className="text-[32px] font-semibold leading-none tracking-[-0.04em] text-white">全绿</span>
                    <span className="text-[12.5px] text-white/45">无待处理告警</span>
                  </>
                ) : (
                  <>
                    <span className="text-[32px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">
                      {active.length}
                    </span>
                    <span className="text-[12.5px] text-white/50">项待处理</span>
                  </>
                )}
              </div>

              {/* 严重度堆叠条:一眼看出"坏的构成" */}
              <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
                {SEV_ORDER.map((k) => counts[k] > 0 && (
                  <span key={k} className="h-full rounded-full"
                    style={{ background: SEV[k].bar, width: `${(counts[k] / Math.max(1, active.length)) * 100}%` }} />
                ))}
              </div>
              <div className="mt-2.5 flex items-center gap-3.5 text-[10.5px] text-white/45">
                {SEV_ORDER.map((k) => (
                  <span key={k} className="flex items-center gap-1">
                    <i className="h-1.5 w-1.5 rounded-full" style={{ background: SEV[k].bar }} />
                    {SEV[k].label} <b className="font-semibold tabular-nums text-white/70">{counts[k]}</b>
                  </span>
                ))}
              </div>

              <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
                <span>
                  待认领 <b className="font-semibold tabular-nums text-white/75">{unacked.length}</b>
                  <span className="mx-1.5 text-white/20">·</span>
                  处理中 <b className="font-semibold tabular-nums text-white/75">{acked.length}</b>
                </span>
                <span>{checkedAt ? `检测于 ${checkedAt.toLocaleTimeString('zh-CN', { hour12: false })}` : '等待首次检测'}</span>
              </div>
            </div>

            {SEV_ORDER.map((k, i) => {
              const zero = counts[k] === 0;
              return (
                <div key={k} className={`${i === 0 ? 'card' : 'card-muted'} flex min-h-[152px] flex-col p-[18px]`}>
                  <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-stone-500">
                    {/* 0 项时不亮红点:那会让"没有严重告警"读起来像"有严重告警" */}
                    <i className={`h-2 w-2 rounded-full ${zero ? 'bg-stone-300' : SEV[k].dot}`} />
                    {SEV[k].label}
                  </div>
                  <div className="mt-2.5 flex items-baseline gap-1.5">
                    <span className={`text-[30px] font-semibold leading-none tracking-[-0.04em] tabular-nums ${
                      zero ? 'text-stone-300' : 'text-stone-900'}`}>
                      {counts[k]}
                    </span>
                    <span className="text-[11.5px] font-medium text-stone-400">项</span>
                  </div>
                  <div className="card-foot mt-auto text-[11px] text-stone-400">
                    {zero ? '无此类告警' : SEV[k].hint}
                  </div>
                </div>
              );
            })}
          </div>

          {/* ============ 分诊卡片(双列) ============ */}
          {active.length === 0 ? (
            <div className="card mt-3.5 flex flex-col items-center justify-center px-6 py-16 text-center">
              <span className="flex h-12 w-12 items-center justify-center rounded-full bg-emerald-50 text-emerald-600">
                <CheckCircle2 size={22} />
              </span>
              <div className="mt-4 text-[15px] font-semibold tracking-[-0.01em] text-stone-900">
                {activeErr ? '活动告警读取失败' : '运行健康 · 全绿'}
              </div>
              <div className="mt-1.5 max-w-[400px] text-[12.5px] leading-relaxed text-stone-500">
                {activeErr
                  ? '上方红色提示为具体原因;修好后这里会自动恢复。'
                  : '各信号源后端检查正常。告警触发后会在这里按严重度分诊,并给出持续时长。'}
              </div>
              <Link to="/metrics" className="btn-secondary mt-5">
                查看指标 <ArrowUpRight size={13} />
              </Link>
            </div>
          ) : (
            /* 按协作状态分组:待认领 = 真需要人动手;处理中 = 已有人接手,视觉上后退 */
            <div className="mt-3.5 space-y-5">
              {unacked.length > 0 && (
                <AlertGroup
                  title="待认领"
                  count={unacked.length}
                  hint="先认领再排查 —— 避免两个人重复啃同一件事"
                  items={unacked}
                  myName={myName}
                  busyId={busyId}
                  onAct={act}
                />
              )}
              {acked.length > 0 && (
                <AlertGroup
                  title="处理中"
                  count={acked.length}
                  hint="已认领 —— 信号回落时引擎会自动归档,无需手动关闭"
                  items={acked}
                  myName={myName}
                  busyId={busyId}
                  onAct={act}
                />
              )}
            </div>
          )}

          {/* ============ 监控规则目录:引擎到底在盯哪些信号 ============ */}
          <RuleCatalog active={active} />
        </>
      ) : (
        /* ============ 历史页签 ============ */
        <div className="card overflow-hidden">
          <div className="flex items-center justify-between border-b border-[color:var(--color-hairline)] px-5 py-3.5">
            <div className="text-[13px] font-semibold text-stone-900">
              已解决历史
              <span className="ml-1.5 text-[11.5px] font-normal text-stone-400">{history.total} 条</span>
            </div>
            <span className="text-[11px] text-stone-400">告警恢复后在此沉淀</span>
          </div>

          {history.items.length === 0 ? (
            <div className="flex flex-col items-center justify-center px-6 py-14 text-center">
              <span className="flex h-11 w-11 items-center justify-center rounded-full bg-black/[0.04] text-stone-400">
                <Clock size={20} />
              </span>
              <div className="mt-3.5 text-[13px] font-medium text-stone-700">
                {historyErr ? '告警历史读取失败' : '暂无已解决告警'}
              </div>
              <div className="mt-1 text-[12px] text-stone-400">告警值回落后会从活动列表移入这里</div>
            </div>
          ) : (
            <div className="px-1 pb-1">
              <table className="table">
                <thead>
                  <tr>
                    <th>规则</th>
                    <th>严重度</th>
                    <th>目标</th>
                    <th className="num">起始值 → 解决值</th>
                    <th className="num">持续</th>
                    <th>时间窗</th>
                    <th className="text-right">操作</th>
                  </tr>
                </thead>
                <tbody>
                  {history.items.map((e) => {
                    const s = SEV[e.severity];
                    return (
                      <tr key={e.id}>
                        <td>
                          <div className="font-medium text-stone-800">{ruleText(e)}</div>
                          <div className="font-mono text-[10.5px] text-stone-400">{e.rule}</div>
                        </td>
                        <td>
                          <span className={`flex items-center gap-1.5 text-[11.5px] font-medium ${s.text}`}>
                            <i className={`h-1.5 w-1.5 rounded-full ${s.dot}`} />
                            {s.label}
                          </span>
                        </td>
                        <td className="text-stone-700">{targetText(e)}</td>
                        <td className="num whitespace-nowrap tabular-nums text-stone-600">
                          {e.openedValue ?? e.value}
                          <span className="mx-1 text-stone-300">→</span>
                          {e.resolvedValue ?? '—'}
                        </td>
                        <td className="num whitespace-nowrap font-medium tabular-nums text-stone-700">
                          {duration(e.openedAt, e.resolvedAt)}
                        </td>
                        <td className="whitespace-nowrap text-[11px] text-stone-400">
                          {fmtTime(e.openedAt)}
                          <span className="mx-1 text-stone-300">→</span>
                          {fmtTime(e.resolvedAt)}
                        </td>
                        <td className="text-right">
                          <Link to={drilldown(e)} className="inline-flex items-center gap-0.5 text-[12px] font-medium text-stone-700 hover:text-black">
                            查看来源 <ArrowUpRight size={11} />
                          </Link>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}

          <div className="px-4 pb-3">
            <Pager total={history.total} offset={history.offset} limit={history.limit}
              onPage={(o) => loadHistory(o, history.limit)} />
          </div>
        </div>
      )}
    </>
  );
}

/* ============================ 子组件(纯展示) ============================ */

/** 规则目录:顺序 = 声明顺序。即使无告警也把「引擎在盯什么」摊开,不留白板。 */
const RULE_CATALOG = Object.entries(RULE_LABELS).map(([id, label]) => ({ id, label }));

/**
 * 监控规则目录:AlertEngine 逐拍评估的规则清单。
 * 触发中的规则用其最高严重度的颜色点亮并标出实例数 —— 一张「眼球地图」。
 * 注:目录是前端镜像表;后端新增规则会先出现在告警卡里,补表后才进目录。
 */
function RuleCatalog({ active }: { active: AlertEpisodeView[] }) {
  const hit = useMemo(() => {
    const m = new Map<string, { sev: Sev; n: number }>();
    for (const e of active) {
      const cur = m.get(e.rule);
      if (!cur) m.set(e.rule, { sev: e.severity, n: 1 });
      else m.set(e.rule, { sev: RANK[e.severity] < RANK[cur.sev] ? e.severity : cur.sev, n: cur.n + 1 });
    }
    return m;
  }, [active]);

  return (
    <div className="card mt-3.5 p-[22px]">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <div className="flex items-center gap-1.5 text-[13px] font-semibold text-stone-900">
            监控规则
            <span className="text-[11.5px] font-normal text-stone-400">{RULE_CATALOG.length} 条</span>
            <Info size={11} className="text-stone-300" />
          </div>
          <div className="mt-1 text-[12px] text-stone-500">AlertEngine 逐拍评估的完整规则目录 · 点亮 = 当前正在告警</div>
        </div>
        <div className="flex items-center gap-3 text-[10.5px] text-stone-400">
          {SEV_ORDER.map((k) => (
            <span key={k} className="flex items-center gap-1">
              <i className="h-1.5 w-1.5 rounded-full" style={{ background: SEV[k].bar }} />
              {SEV[k].label}
            </span>
          ))}
          <span className="flex items-center gap-1">
            <i className="h-1.5 w-1.5 rounded-full bg-stone-300" />正常
          </span>
        </div>
      </div>

      <div className="mt-4 grid grid-cols-1 gap-x-6 sm:grid-cols-2 xl:grid-cols-5">
        {RULE_CATALOG.map((r) => {
          const h = hit.get(r.id);
          const col = h ? SEV[h.sev].bar : '#d6d4ca';
          return (
            <div key={r.id} className="flex items-center gap-2 border-t border-[color:var(--color-hairline)] py-[9px]">
              <i className="h-1.5 w-1.5 shrink-0 rounded-full" style={{ background: col }} />
              <span className={`min-w-0 flex-1 truncate text-[12.5px] ${h ? 'font-medium text-stone-900' : 'text-stone-500'}`}
                title={r.id}>
                {r.label}
              </span>
              {h && (
                <span className="shrink-0 rounded-full px-1.5 text-[10.5px] font-semibold tabular-nums"
                  style={{ color: col, background: `${col}18` }}>
                  {h.n}
                </span>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );
}

/** 一组按协作状态分区的告警卡(待认领 / 处理中)。 */
function AlertGroup({ title, count, hint, items, myName, busyId, onAct }: {
  title: string;
  count: number;
  hint: string;
  items: AlertEpisodeView[];
  myName: string | null;
  busyId: number | null;
  onAct: (e: AlertEpisodeView, kind: 'ack' | 'takeover' | 'unack') => void;
}) {
  return (
    <section>
      <div className="mb-2.5 flex flex-wrap items-baseline gap-2 px-1">
        <span className="text-[12.5px] font-semibold text-stone-800">{title}</span>
        <span className="rounded-full bg-black/[0.055] px-1.5 text-[10.5px] font-semibold tabular-nums text-stone-600">
          {count}
        </span>
        <span className="text-[11.5px] text-stone-400">{hint}</span>
      </div>
      <div className="grid grid-cols-1 gap-3.5 lg:grid-cols-2">
        {items.map((e) => (
          <AlertCard key={e.id} e={e} myName={myName} busy={busyId === e.id} onAct={onAct} />
        ))}
      </div>
    </section>
  );
}

/**
 * 单条活动告警。
 *
 * 操作流程(主人指的正是这里):
 *   ① 认领 —— 把「我来处理」写进 DB(acked_by),同事立刻看到这条有人接了,不会重复排查;
 *   ② 去排查 —— 跳到真正的信号页面做修复(DLQ 重放 / 任务恢复 / 对账触发…);
 *   ③ 解除 —— 放弃或误点时可退,处理完但信号还没回落也不用手动关(引擎自己会归档)。
 *
 * 刻意不提供「标记解决」:episode 状态由 AlertEngine 独占推进,人工置 RESOLVED 会在下一拍
 * 被引擎当成"该 key 无活跃行"而重开一条新告警 —— 假关闭 + 历史断成两截,比不处理更糟。
 */
function AlertCard({ e, myName, busy, onAct }: {
  e: AlertEpisodeView;
  myName: string | null;
  busy: boolean;
  onAct: (e: AlertEpisodeView, kind: 'ack' | 'takeover' | 'unack') => void;
}) {
  const s = SEV[e.severity];
  const holder = e.ackedBy ?? null;
  const mine = holder != null && myName != null && holder === myName;
  const smallBtn =
    'inline-flex h-7 items-center gap-1 rounded-full px-2.5 text-[11.5px] font-medium transition-colors duration-150 disabled:cursor-not-allowed disabled:opacity-45';

  return (
    <div className="card relative overflow-hidden p-[18px] pl-[21px]">
      {/* severity 竖条:已认领的转灰 —— 处理中的告警在视觉上后退,注意力留给待认领的 */}
      <span className="absolute inset-y-0 left-0 w-[3px]" style={{ background: holder ? '#d6d4ca' : s.bar }} />

      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className={`truncate text-[14.5px] font-semibold tracking-[-0.01em] ${holder ? 'text-stone-700' : 'text-stone-900'}`}>
            {ruleText(e)}
          </div>
          <div className="mt-1 flex min-w-0 items-center gap-1.5">
            <span className="truncate font-mono text-[11px] text-stone-400">{e.rule}</span>
            {holder && (
              <span className="inline-flex shrink-0 items-center gap-1 rounded-full bg-black/[0.055] px-1.5 py-[1px] text-[10.5px] font-medium text-stone-600">
                <UserCheck size={10} />
                {mine ? '我认领' : `${holder} 认领`}
                <span className="text-stone-300">·</span>
                <span className="tabular-nums">{duration(e.ackedAt)}</span>
              </span>
            )}
          </div>
        </div>
        <span className={`flex shrink-0 items-center gap-1.5 text-[11.5px] font-semibold ${s.text}`}>
          <i className={`h-1.5 w-1.5 rounded-full ${s.dot}`} />
          {s.label}
        </span>
      </div>

      <div className="mt-4 flex items-end justify-between gap-4">
        <div className="min-w-0">
          <div className="text-[10.5px] font-medium uppercase tracking-[0.09em] text-stone-400">当前值</div>
          <div className="mt-1.5 truncate text-[24px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-stone-900">
            {e.value}
          </div>
        </div>
        <div className="min-w-0 text-right">
          <div className="text-[10.5px] font-medium uppercase tracking-[0.09em] text-stone-400">目标</div>
          <div className="mt-1.5 truncate text-[13px] font-medium text-stone-700" title={targetText(e)}>
            {targetText(e)}
          </div>
        </div>
      </div>

      <div className="card-foot mt-4 text-[11px] text-stone-400">
        <span className="flex min-w-0 items-center gap-1.5">
          <Clock size={11} className="shrink-0" />
          <span className="truncate">
            {e.openedAt ? <>始于 {fmtTime(e.openedAt)} · 已持续 <b className="font-semibold text-stone-600">{duration(e.openedAt)}</b></> : '触发时间未知'}
          </span>
        </span>
        <div className="flex shrink-0 items-center gap-1">
          {holder == null && (
            <button type="button" disabled={busy} onClick={() => onAct(e, 'ack')}
              className={`${smallBtn} bg-[color:var(--color-ink)] text-white hover:bg-black`}>
              {busy ? <Loader2 size={11} className="animate-spin" /> : <UserCheck size={11} />}
              认领
            </button>
          )}
          {mine && (
            <button type="button" disabled={busy} onClick={() => onAct(e, 'unack')}
              className={`${smallBtn} text-stone-500 hover:bg-black/[0.05] hover:text-stone-900`}>
              {busy && <Loader2 size={11} className="animate-spin" />}
              解除
            </button>
          )}
          {holder != null && !mine && (
            <button type="button" disabled={busy} onClick={() => onAct(e, 'takeover')}
              className={`${smallBtn} border border-stone-200 bg-white text-stone-700 hover:border-stone-300 hover:bg-stone-50`}>
              {busy && <Loader2 size={11} className="animate-spin" />}
              接手
            </button>
          )}
          <Link to={drilldown(e)}
            className={`${smallBtn} text-stone-800 hover:bg-black/[0.05]`}>
            去排查 <ArrowUpRight size={11} />
          </Link>
        </div>
      </div>
    </div>
  );
}
