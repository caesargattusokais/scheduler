// web/src/pages/SettingsPage.tsx —— 运行时热键(ADMIN 写,DB 热读,下一拍生效)。
// v5 mono editorial:hero 放全局暂停开关,其余热键按语义分组卡,说明收进展开行。
import { useCallback, useEffect, useState } from 'react';
import { fmtTime } from '../lib/format';
import { listRuntimeConfig, setRuntimeConfig } from '../api/client';
import { RuntimeConfigEntry } from '../api/types';
import { Check, ChevronRight, Clock3, Loader2, Pause, Play, Settings2 } from 'lucide-react';
import { PageHeader, ReadoutCard } from '../components/ui';

/** 各热键的用途说明(展示层;契约与默认值在 server RuntimeConfigKeys)。改动均热生效。 */
const KEY_DESC: Record<string, string> = {
  'loop.scan-delay-ms':
    '扫描入队循环(ScanLoop)的调度间隔(毫秒)。每隔这么久扫一次待调度任务,把到期的分片从 DUE 推进到可认领,交给 worker 执行。'
    + '调小→任务更及时入队,但扫库更频繁、DB 压力更高;调大→省开销,但入队延迟变大(批量任务可能在下次扫描才被看到)。每次扫描开始才读取一次,改后下一拍生效,无需重启。',
  'reconcile.delay-ms':
    '对账循环(ReconcileLoop)的间隔(毫秒)。周期校正执行状态:处理超时、回收疑似失联 worker 的在途分片(活性/租约机制)、'
    + '补发执行完成/失败/超时的事件与通知等。调小→状态纠偏更及时,但对账更频繁;默认 15s 权衡及时性与开销。仅 leader 节点执行;改后下一拍生效。',
  'dag.delay-ms':
    'DAG 派生循环(DagLoop)的间隔(毫秒)。周期扫仍在活跃的运行(run),按依赖关系把就绪的下游节点派生为新的执行。'
    + '仅上游 SUCCESS(非 FAILED/超时)才派生下游;调小→工作流推进更快;默认 5s。改后下一拍生效。',
  'event.scan-delay-ms':
    '事件入站扫描循环(EventLoop)的间隔(毫秒)。轮询待处理的入站事件(InboundEvent),命中事件规则后触发对应任务。'
    + '调小→事件响应更及时;默认 5s。改后下一拍生效。',
  'notifications.dispatch-delay-ms':
    '通知投递循环(NotificationLoop)的间隔(毫秒)。从 outbox 出队通知并投递 webhook(带 HMAC 签名、重试退避与幂等去重)。'
    + '默认 1s 较密;通知量大时可调大降频,避免打满 webhook 投递端点。仅 leader 执行;改后下一拍生效。',
  'dlq.replay-delay-ms':
    'DLQ 自动重放循环(DlqReplayLoop)的间隔(毫秒)。周期扫描被判为待重放/超上限的死信分片,重新入队再试一次。'
    + '默认 1s。若生产开了 DLQ 重放,用它控制重放节奏;调大可给下游恢复留时间。改后下一拍生效。',
  'audit.retention.delay-ms':
    '审计归档循环(AuditRetentionLoop)的间隔(毫秒)。周期执行归档扫描,把满足保留条件的审计记录搬到归档表。'
    + '默认 1 小时跑一次。仅 leader 执行;改后下一拍生效。',
  'audit.retention.days':
    '审计归档阈值(天)。0=不归档(默认);大于 0 时,归档 N 天前创建的审计到 app_audit_archive,并对取证链做「即删即重补链」'
    + '保证链完整性不断。低优先热键:可调可启;归档动作本身也会回写一条审计。设为很大值等价于近乎永不归档。',
  'worker.capacity':
    '每个 worker 进程并发认领/执行的在途分片数上限(worker 侧每拍热读)。增→立即补排执行线程提升并行;减→CAS 收窄并发,'
    + '多余执行线程让位但不重建线程池。有效范围钳制在 [1, max-capacity] 之间,其中 max-capacity 是重启级 @Value(默认 32)。'
    + '多 worker 分摊时此键决定单进程并行度;设 0 已不再允许(需用 suspend)暂停认领。改后 worker 下一拍生效。',
  'worker.shutdown-grace-sec':
    'worker 优雅停机时等待在途分片执行完(排空)的上限(秒,worker 侧每拍热读)。停机流程:停新认领→等 inflight 归零'
    + '(最多等这么久)→ 把 last_seen 置极早 deregister,让在途分片立即被其它 worker 认领 → 停心跳。'
    + '若 grace 到时仍在途未执行完,记警告并继续退出,剩余在途交给 server 活性机制(默认 30s 回收窗口)兜底二次认领。'
    + '对滚动发布:这是「给在途执行让渡时间」的预算,按最长单个 handler 时长设。',
  suspend:
    '全局暂停开关(所有 server 循环 + worker 认领环热读)。置 true:各 server 循环跳过执行、worker 停止新认领,但心跳照常、'
    + '已在途执行不受扰——用于运维期整体停顿/排空。清 false 后下一调度拍自动恢复。注意它不丢在途,只延迟新工作;'
    + '停拍的循环仍用约 5s 心跳兜底排拍,避免暂停期间忙轮询。',
  // 以下 14 项与 RuntimeConfigKeys.DEFAULTS / AlertEngine.collectSignals 一一对应,
  // 默认值与阈值语义以源码为准(例如 failure-rate 默认 0.05 而非 0.2,样本量下限为 3)。
  'alert.delay-ms': 'AlertLoop 每拍调 AlertEngine.evaluateOnce() 的间隔(毫秒),默认 15000。调小更灵敏但每拍都要扫全量信号。',
  'alert.open-samples': 'PENDING → OPEN 所需的连续 active 样本数,默认 3,源码钳制在 [1,10000]。防止一次抖动就抬级。',
  'alert.recover-samples': 'OPEN → RESOLVED 所需的连续 inactive 样本数,默认 3,同样钳制在 [1,10000]。防止一次好转就销警。',
  'alert.history-keep-days': '已 RESOLVED episode 的保留天数,默认 7;每拍 evaluateOnce 开头剪掉更早的历史,0 = 不剪。',
  'alert.audit-tamper': '取证链校验告警开关(flag,默认 1,critical)。integrity.verified=false 即触发,展示 已入链数/总数。',
  'alert.dlq-depth': '死信分片数阈值(high,默认 1,≥ 阈值触发)。置 0 关闭该信号;DLQ 页的待处置总量即此观测值。',
  'alert.delivery-failed': 'FAILED 状态的出站投递数阈值(high,默认 1,≥ 阈值触发)。置 0 关闭;对应通知页的投递失败数。',
  'alert.failure-rate': '全局失败率阈值(medium,默认 0.05)。按 Σ坏/Σ吞吐计算,且总样本数 < 3 不出信号,避免小样本误报。',
  'alert.p95-latency-ms': '父执行 P95 耗时阈值(毫秒,medium,默认 5000,> 阈值触发)。置 0 关闭。',
  'alert.worker-offline': 'worker 全部下线告警开关(flag,默认 1,medium)。最近 30s 无存活 worker 即触发。',
  'alert.task-failure-rate': '单任务失败率阈值(high,默认 0.2)。按任务维度计算,吞吐 < 3 的任务跳过;置 0 关闭。',
  'alert.dag-run-failed': '单个工作流近 1 小时失败 run 数阈值(high,默认 1,≥ 阈值触发)。置 0 关闭。',
  'alert.stuck-alive': '属主仍 ALIVE 但超运行预算的 RUNNING 分片数阈值(medium,默认 1,≥ 阈值触发)。置 0 关闭。',
  'alert.reconcile-backlog': '待回收 RUNNING 分片数阈值(high,默认 3,≥ 阈值触发),反映对账循环是否滞后。置 0 关闭。',
};

/** 分组:按 key 前缀归类,未知键落到「其他热键」而不是消失。 */
const GROUPS: { title: string; sub: string; match: (k: string) => boolean }[] = [
  { title: '调度循环', sub: '各后台循环的扫描间隔。调小更及时,调大省 DB', match: (k) => !k.startsWith('alert.') && !k.startsWith('worker.') && !k.startsWith('audit.retention.') && k !== 'suspend' },
  { title: '审计归档', sub: '归档节奏与保留阈值,0 = 不归档', match: (k) => k.startsWith('audit.retention.') },
  { title: 'Worker 执行', sub: '单进程并发度与优雅停机预算', match: (k) => k.startsWith('worker.') },
  { title: '告警阈值', sub: '引擎灵敏度与各类告警开关', match: (k) => k.startsWith('alert.') },
];

export default function SettingsPage() {
  const [items, setItems] = useState<RuntimeConfigEntry[]>([]);
  const [err, setErr] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [busyKey, setBusyKey] = useState<string | null>(null);

  const load = useCallback(async () => {
    try { setItems(await listRuntimeConfig()); setErr(null); }
    catch (e) { setErr(String(e)); }
  }, []);
  useEffect(() => { load(); }, [load]);

  const save = async (item: RuntimeConfigEntry, value: string) => {
    if (!value.trim()) return;
    setBusyKey(item.key);
    try {
      await setRuntimeConfig(item.key, value.trim());
      setNotice(`已更新 ${item.key} —— 下一拍生效`); setErr(null);
      await load();
    } catch (e) { setErr(String(e)); }
    finally { setBusyKey(null); }
  };

  const suspend = items.find((i) => i.key === 'suspend');
  const suspended = suspend?.value === 'true';
  const dbItems = items.filter((i) => i.source === 'db');
  const lastChanged = [...items].filter((i) => i.updatedAt).sort((a, b) => (b.updatedAt! > a.updatedAt! ? 1 : -1))[0];

  return (
    <div>
      <PageHeader title="运行时设置" sub="DB 热键 · 下一调度拍生效,无需重启 · ADMIN 可写,写入记审计"
        actions={<span className={`rounded-full px-2.5 py-[4px] text-[11.5px] font-medium ${suspended
          ? 'bg-red-50 text-red-700' : 'bg-emerald-50 text-emerald-700'}`}>
          {suspended ? '全局已暂停' : '调度运行中'}
        </span>} />

      {notice && <div className="mb-3.5 flex items-center gap-2 rounded-[12px] bg-emerald-50 px-3.5 py-2 text-[12.5px] text-emerald-700">
        <Check size={13} /> {notice}
      </div>}
      {err && <div className="mb-3.5 rounded-[12px] bg-red-50 px-3.5 py-2 text-[12.5px] text-red-700">{err}</div>}

      {/* ① hero:全局暂停开关 + 两张读数卡 */}
      <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="flex items-center gap-1.5 text-[12.5px] font-medium text-white/55">
            运行时热键 <Settings2 size={11} className="text-white/25" />
          </div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">{items.length}</span>
            <span className="text-[12.5px] text-white/50">项 · {dbItems.length} 项被 DB 覆盖</span>
          </div>
          <div className="mt-4 flex flex-wrap items-center gap-2.5">
            {suspend && <button onClick={() => void save(suspend, suspended ? 'false' : 'true')} disabled={busyKey === 'suspend'}
              className={`inline-flex h-[34px] items-center gap-1.5 rounded-full px-3.5 text-[12px] font-medium transition-colors disabled:opacity-50 ${suspended
                ? 'bg-emerald-400 text-stone-900 hover:bg-emerald-300' : 'bg-white/[0.12] text-white hover:bg-white/[0.2]'}`}>
              {busyKey === 'suspend' ? <Loader2 size={13} className="animate-spin" />
                : suspended ? <Play size={13} /> : <Pause size={13} />}
              {suspended ? '恢复所有调度' : '暂停所有调度'}
            </button>}
            <span className="text-[11px] text-white/45">
              {suspended ? '新认领已停,在途执行不受影响' : '暂停只停新工作,不丢在途执行'}
            </span>
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>改动由 worker / leader 每拍热读</span>
            <span>写入记审计</span>
          </div>
        </div>
        <ReadoutCard label="DB 覆盖" value={String(dbItems.length)} unit={`/ ${items.length} 项`}
          foot={dbItems.length === 0 ? '全部使用代码默认值' : '其余项仍为代码默认值'} />
        <ReadoutCard label="最近变更" value={lastChanged?.updatedAt ? fmtTime(lastChanged.updatedAt).slice(5) : '—'}
          unit={lastChanged ? lastChanged.updatedBy ?? '' : ''} tone="muted"
          foot={lastChanged ? `${lastChanged.key} · ${fmtTime(lastChanged.updatedAt)}` : '尚无热键被改动'} />
      </div>

      {/* ② 语义分组 */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 2xl:grid-cols-2">
        {GROUPS.map((g) => {
          const group = items.filter((i) => g.match(i.key));
          if (group.length === 0) return null;
          return <div key={g.title} className="card p-[18px]">
            <div className="flex items-baseline justify-between gap-3">
              <div className="text-[13px] font-semibold text-stone-900">{g.title}
                <span className="ml-1.5 text-[11.5px] font-normal text-stone-400">{group.length} 项</span>
              </div>
              <span className="text-[10.5px] text-stone-400">{g.sub}</span>
            </div>
            <div className="mt-2">
              {group.map((item) => <KeyRow key={item.key} item={item} busy={busyKey === item.key} onSave={save} />)}
            </div>
          </div>;
        })}
      </div>
    </div>
  );
}

function KeyRow({ item, busy, onSave }: {
  item: RuntimeConfigEntry;
  busy: boolean;
  onSave: (item: RuntimeConfigEntry, value: string) => void;
}) {
  const [editing, setEditing] = useState(false);
  const [value, setValue] = useState(item.value);
  const [expanded, setExpanded] = useState(false);
  const isSuspend = item.key === 'suspend';
  const desc = KEY_DESC[item.key];

  return (
    <div className="border-t border-[color:var(--color-hairline)] py-2.5 first:border-t-0">
      <div className="flex flex-wrap items-start gap-x-3 gap-y-2">
        <button onClick={() => setExpanded((v) => !v)} className="mt-[3px] shrink-0 text-stone-300 hover:text-stone-600" title={desc ? '展开说明' : '无说明'}>
          <ChevronRight size={12} className={`transition-transform ${expanded ? 'rotate-90' : ''}`} />
        </button>
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
            <span className="font-mono text-[12px] font-medium text-stone-800">{item.key}</span>
            <span className={`rounded-full px-1.5 py-[1px] text-[10px] font-medium ${item.source === 'db'
              ? 'bg-black/[0.06] text-stone-600' : 'bg-muted-surface text-stone-400'}`}>
              {item.source === 'db' ? 'DB 覆盖' : '默认'}
            </span>
          </div>
          <div className="mt-1 flex items-center gap-1.5 text-[10.5px] text-stone-400">
            {item.updatedBy && <span>{item.updatedBy} 改于 {fmtTime(item.updatedAt)}</span>}
            {!item.updatedBy && <span><Clock3 size={10} className="mr-0.5 inline" />未改动</span>}
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {editing && !isSuspend
            ? <input className="input !h-8 w-[110px] text-right font-mono" value={value} autoFocus
                onChange={(e) => setValue(e.target.value)}
                onKeyDown={(e) => { if (e.key === 'Enter') { onSave(item, value); setEditing(false); } if (e.key === 'Escape') setEditing(false); }} />
            : <span className={`min-w-[88px] text-right font-mono text-[13px] font-semibold tabular-nums ${isSuspend
                ? item.value === 'true' ? 'text-red-600' : 'text-emerald-700'
                : 'text-stone-900'}`}>
                {isSuspend ? item.value === 'true' ? '已暂停' : '运行中' : item.value}
              </span>}
          {editing ? (
            <>
              <button className="btn-ghost !h-7" onClick={() => setEditing(false)}>取消</button>
              <button className="btn-primary !h-7 !px-2.5" disabled={busy} onClick={() => { onSave(item, value); setEditing(false); }}>保存</button>
            </>
          ) : (
            <button className="btn-ghost !h-7" onClick={() => { setValue(item.value); setEditing(true); }}>改</button>
          )}
        </div>
      </div>
      {expanded && desc && <div className="ml-[22px] mt-2 rounded-[11px] bg-black/[0.025] px-3 py-2.5 text-[11.5px] leading-[1.7] text-stone-500">
        {desc}
      </div>}
    </div>
  );
}
