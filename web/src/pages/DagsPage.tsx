import { useEffect, useMemo, useState } from 'react';
import { fmtTime } from '../lib/format';
import {
  cancelRun, createDag, getDag, getRunDetail, listDagRuns, listDags, listTasks, pauseDag, resumeDag,
  rerunNode, triggerDag, updateDag,
} from '../api/client';
import type { CreateDagRequest, Dag, DagDetail, DagRun, NodeDetail, RunDetail, Task } from '../api/types';
import { useInterval } from '../lib/useInterval';
import Pager from '../components/Pager';
import { Plus } from 'lucide-react';
import { Drawer, PageHeader, ReadoutCard } from '../components/ui';

const TERMINAL = new Set(['SUCCESS', 'FAILED', 'CANCELED', 'SKIPPED']);
const RUNS_PAGE = 10;
const WF_PAGE = 10;

const ZH_STATUS: Record<string, string> = {
  PENDING: '等待上游', DUE: '排队中', RUNNING: '运行中', SUCCESS: '成功',
  FAILED: '失败', CANCELED: '已取消', SKIPPED: '被跳过', PARTIAL_SUCCESS: '部分成功',
};
const ZH_TRIGGER: Record<string, string> = { manual: '手动触发', scheduled: '定时调度' };
const trig = (r: string | null | undefined) =>
  (r?.startsWith('dag:') ? `依赖上游批次 #${r.slice(4)}` : ZH_TRIGGER[r ?? ''] ?? r ?? '');
const fmt = (iso: string | null) => fmtTime(iso);

const STAT_COLOR: Record<string, string> = {
  PENDING: 'badge-amber', DUE: 'badge-amber', RUNNING: 'badge-blue',
  SUCCESS: 'badge-green', FAILED: 'badge-red', CANCELED: 'badge-slate', SKIPPED: 'badge-slate',
};
/** hero 状态条:灰度为主,成功/失败给极淡语义色。 */
const HERO_COLOR: Record<string, string> = {
  SUCCESS: '#8cab97', FAILED: '#c87970', RUNNING: '#7693a8', PENDING: '#d6d6cc',
};

function Chip({ status }: { status: string }) {
  return <span className={`badge ${STAT_COLOR[status] ?? 'badge-slate'}`}>{ZH_STATUS[status] ?? status}</span>;
}

/** 依赖图分层:重复松弛 depth[to] = max(depth[to], depth[from]+1),得到每一层可并行的节点。 */
function layered(nodes: NodeDetail[], edges: [string, string][]): NodeDetail[][] {
  const depth = new Map<string, number>();
  for (const n of nodes) depth.set(n.node.nodeKey, 0);
  for (let k = 0; k < nodes.length; k++) {
    let changed = false;
    for (const [from, to] of edges) {
      const a = depth.get(from), b = depth.get(to);
      if (a != null && b != null && b < a + 1) { depth.set(to, a + 1); changed = true; }
    }
    if (!changed) break;
  }
  const max = Math.max(0, ...depth.values());
  const out: NodeDetail[][] = Array.from({ length: max + 1 }, () => []);
  for (const n of nodes) out[depth.get(n.node.nodeKey) ?? 0].push(n);
  return out.filter((l) => l.length);
}

export default function DagsPage() {
  const [err, setErr] = useState<string | null>(null);
  const [dags, setDags] = useState<Dag[]>([]);
  const [tasks, setTasks] = useState<Task[]>([]);
  const [dagDetail, setDagDetail] = useState<DagDetail | null>(null);
  const [selected, setSelected] = useState<number | null>(null);
  const [runs, setRuns] = useState<DagRun[]>([]);
  const [runsTotal, setRunsTotal] = useState(0);
  const [runsOffset, setRunsOffset] = useState(0);
  const [wfTotal, setWfTotal] = useState(0);
  const [wfOffset, setWfOffset] = useState(0);
  const [detail, setDetail] = useState<RunDetail | null>(null);
  const [wInfo, setWInfo] = useState<Record<number, { steps: number; last?: { id: number; status: string } }>>({});

  // 编辑器状态(Drawer)
  const [builder, setBuilder] = useState(false);
  const [bName, setBName] = useState('');
  const [bDesc, setBDesc] = useState('');
  const [bCron, setBCron] = useState('0 */5 * * * *');
  const [bTrig, setBTrig] = useState<'cron' | 'dep'>('cron');
  const [bDep, setBDep] = useState(0);
  const [bSteps, setBSteps] = useState<{ nodeKey: string; taskId: number | null; maxRetries: number; backoffMs: number; runIf: string }[]>([]);
  const [bDeps, setBDeps] = useState<number[][]>([]);
  const [bErr, setBErr] = useState<string | null>(null);
  const [bBusy, setBBusy] = useState(false);
  const [bEditId, setBEditId] = useState<number | null>(null);

  const taskById = useMemo(() => new Map(tasks.map((t) => [t.id, t])), [tasks]);
  const selectedDag = dags.find((d) => d.id === selected);

  const openBuilder = () => {
    setBEditId(null); setBName(''); setBDesc(''); setBCron('0 */5 * * * *'); setBTrig('cron'); setBDep(0); setBErr(null); setBBusy(false);
    setBSteps([{ nodeKey: 'step1', taskId: null, maxRetries: 0, backoffMs: 5000, runIf: 'all_success' }, { nodeKey: 'step2', taskId: null, maxRetries: 0, backoffMs: 5000, runIf: 'all_success' }]);
    setBDeps([[], [0]]);
    setBuilder(true);
  };
  const openEdit = async (d: Dag) => {
    setBEditId(d.id); setBName(d.name); setBDesc(d.description ?? '');
    setBTrig(d.dependsOnDagId != null ? 'dep' : 'cron');
    setBDep(d.dependsOnDagId ?? 0);
    setBCron(d.cron ?? '0 */5 * * * *');
    setBErr(null); setBBusy(false);
    try {
      const dg = await getDag(d.id);
      const idx = new Map<number, number>();
      dg.nodes.forEach((n, i) => idx.set(n.id, i));
      const steps = dg.nodes.map((n) => ({
        nodeKey: n.nodeKey, taskId: n.taskId,
        maxRetries: n.nodeMaxRetries, backoffMs: n.nodeBackoffMs, runIf: n.runIf,
      }));
      const deps: number[][] = steps.map(() => []);
      for (const e of dg.edges) {
        const to = idx.get(e.toNodeId); const from = idx.get(e.fromNodeId);
        if (to != null && from != null && from < to) deps[to].push(from);
      }
      setBSteps(steps); setBDeps(deps);
    } catch (e) { setErr(String(e)); }
    setBuilder(true);
  };
  const keyOf = (i: number) => bSteps[i].nodeKey.trim() || `step${i + 1}`;

  const addStep = () => {
    setBSteps((p) => [...p, { nodeKey: `step${p.length + 1}`, taskId: null, maxRetries: 0, backoffMs: 5000, runIf: 'all_success' }]);
    setBDeps((p) => [...p, []]);
  };
  const removeStep = (i: number) => {
    setBSteps((p) => p.filter((_, x) => x !== i));
    setBDeps((p) => {
      const next: number[][] = [];
      for (let k = 0; k < p.length; k++) {
        if (k === i) continue;
        const mk = k > i ? k - 1 : k;
        next[mk] = (p[k] ?? []).filter((u) => u !== i).map((u) => (u > i ? u - 1 : u)).filter((u) => u < mk);
      }
      return next;
    });
  };
  const toggleDep = (i: number, j: number) => {
    setBDeps((p) => (p[i] ?? []).includes(j)
      ? p.map((arr, k) => (k === i ? arr.filter((u) => u !== j) : arr))
      : p.map((arr, k) => (k === i ? [...arr, j].filter((u) => u < i) : arr)));
  };
  const onSaveDag = async () => {
    setBErr(null); setBBusy(true);
    try {
      if (!bName.trim()) throw new Error('请填写工作流名称');
      const depMode = bTrig === 'dep';
      if (!depMode && !bCron.trim()) throw new Error('请填写 cron 调度');
      if (depMode && !bDep) throw new Error('请选择要依赖的上游工作流');
      if (bSteps.length === 0) throw new Error('至少需要一个步骤');
      if (bSteps.some((s) => s.taskId == null)) throw new Error('每个步骤都要选一个任务');
      const nodes = bSteps.map((s, i) => ({ nodeKey: s.nodeKey.trim() || `step${i + 1}`, taskId: s.taskId!, sortOrder: i + 1, nodeMaxRetries: s.maxRetries, nodeBackoffMs: s.backoffMs, runIf: s.runIf }));
      if (new Set(nodes.map((n) => n.nodeKey)).size !== nodes.length) throw new Error('步骤名重复,请改名');
      const edges = [];
      for (let i = 0; i < bSteps.length; i++) for (const j of bDeps[i] ?? []) edges.push({ from: keyOf(j), to: keyOf(i) });
      const req: CreateDagRequest = depMode
        ? { name: bName.trim(), description: bDesc.trim() || null, cron: null, dependsOnDagId: bDep, nodes, edges }
        : { name: bName.trim(), description: bDesc.trim() || null, cron: bCron.trim(), nodes, edges };
      const created = bEditId != null ? await updateDag(bEditId, req) : await createDag(req);
      setBEditId(null); setBuilder(false); setWfOffset(0);
      await loadDags(0);
      setSelected(created.id);
    } catch (e) { setBErr(String(e instanceof Error ? e.message : e)); }
    finally { setBBusy(false); }
  };

  const loadDags = (offset: number) => listDags({ limit: WF_PAGE, offset }).then((p) => {
    setDags(p.items); setWfTotal(p.total);
    setSelected((cur) => cur ?? (p.items[0]?.id ?? null));
  }).catch((e: unknown) => setErr(String(e)));
  const toggleDagPause = (d: Dag) =>
    (d.paused ? resumeDag(d.id) : pauseDag(d.id)).then(() => loadDags(wfOffset)).catch((e: unknown) => setErr(String(e)));
  const loadRuns = (dagId: number, offset: number) =>
    listDagRuns({ dagId, limit: RUNS_PAGE, offset }).then((p) => { setRuns(p.items); setRunsTotal(p.total); })
      .catch((e: unknown) => setErr(String(e)));
  const loadDetail = (runId: number) => getRunDetail(runId).then(setDetail).catch((e: unknown) => setErr(String(e)));

  useEffect(() => { loadDags(wfOffset); listTasks({ limit: 100 }).then((p) => setTasks(p.items)).catch(() => {}); }, []);
  useEffect(() => {
    if (selected == null) return;
    getDag(selected).then(setDagDetail).catch((e: unknown) => setErr(String(e)));
  }, [selected]);
  useEffect(() => { if (selected != null) loadRuns(selected, runsOffset); }, [selected, runsOffset]);
  useInterval(() => loadDags(wfOffset), 5000);
  useInterval(() => { if (selected != null) loadRuns(selected, runsOffset); }, 5000);
  useInterval(() => { const runId = detail?.run?.id; if (runId != null) loadDetail(runId); }, 5000);

  const dagIdSet = useMemo(() => dags.map((d) => d.id).sort((a, b) => a - b).join(','), [dags]);
  useInterval(() => {
    for (const id of dags.map((d) => d.id)) {
      listDagRuns({ dagId: id, limit: 1 }).then((page) => {
        const last = page.items[0];
        if (last) setWInfo((p) => ({ ...p, [id]: { ...p[id], last: { id: last.id, status: last.status } } }));
      }).catch(() => {});
    }
  }, 10000);
  useEffect(() => {
    if (!dagIdSet) return;
    let alive = true;
    setWInfo((p) => { const clear = { ...p }; for (const d of dags) delete clear[d.id]; return clear; });
    for (const d of dags) {
      getDag(d.id).then((dg) => { if (alive) setWInfo((p) => ({ ...p, [d.id]: { ...p[d.id], steps: dg.nodes.length } })); }).catch(() => {});
      listDagRuns({ dagId: d.id, limit: 1 }).then((page) => {
        if (!alive) return;
        const last = page.items[0];
        setWInfo((p) => ({ ...p, [d.id]: { ...p[d.id], ...(last ? { last: { id: last.id, status: last.status } } : {}) } }));
      }).catch(() => {});
    }
    return () => { alive = false; };
  }, [dagIdSet]);

  async function onRerun(nodeId: number) {
    const runId = detail?.run?.id;
    if (runId == null) return;
    try { await rerunNode(runId, nodeId); await loadDetail(runId); } catch (e) { setErr(String(e)); }
  }
  async function onCancel() {
    const runId = detail?.run?.id;
    if (runId == null || selected == null) return;
    try { setDetail(await cancelRun(runId)); await loadRuns(selected, runsOffset); } catch (e) { setErr(String(e)); }
  }
  async function onTrigger() {
    if (selected == null) return;
    try {
      const run = await triggerDag(selected);
      await loadRuns(selected, runsOffset);
      await loadDetail(run.id);
    } catch (e) { setErr(String(e)); }
  }

  const nodeKeyById = useMemo(() => {
    const m = new Map<number, string>();
    for (const n of dagDetail?.nodes ?? []) m.set(n.id, n.nodeKey);
    return m;
  }, [dagDetail]);
  const edgePairs = useMemo(
    () => (dagDetail?.edges ?? []).map((e) => [nodeKeyById.get(e.fromNodeId), nodeKeyById.get(e.toNodeId)] as [string, string])
      .filter((e): e is [string, string] => Boolean(e[0] && e[1])),
    [dagDetail, nodeKeyById],
  );
  const layers = useMemo(() => layered(detail?.nodes ?? [], edgePairs), [detail, edgePairs]);

  // hero 口径:总数/启用数来自分页列表,步骤合计来自 wInfo;批次状态取本页可见的最近批次。
  const live = dags.filter((d) => d.enabled && !d.paused).length;
  const steps = dags.reduce((s, d) => s + (wInfo[d.id]?.steps ?? 0), 0);
  const recent: Record<string, number> = {};
  for (const d of dags) {
    const s = wInfo[d.id]?.last?.status;
    if (s) recent[s] = (recent[s] ?? 0) + 1;
  }

  return (
    <div>
      <PageHeader title="工作流 (DAG)" sub="一个批次 = 一次运行;节点按依赖分层,上游成功后才轮到下游"
        actions={
          <div className="flex items-center gap-2">
            <button className="btn-primary" disabled={selected == null} onClick={onTrigger}>手动触发一次</button>
            <button className="btn-secondary" onClick={openBuilder}><Plus size={13} /> 新建工作流</button>
          </div>
        } />

      {err && <div className="mb-4 rounded-[13px] bg-red-50 px-3.5 py-2.5 text-[12.5px] text-red-700">{err}</div>}

      {/* ============ ① hero + 两张读数卡 ============ */}
      <div className="grid grid-cols-1 gap-3.5 xl:grid-cols-[2fr_1fr_1fr]">
        <div className="card-ink flex min-h-[158px] flex-col p-[22px]">
          <div className="text-[12.5px] font-medium text-white/55">工作流定义</div>
          <div className="mt-2.5 flex items-baseline gap-2.5">
            <span className="text-[34px] font-semibold leading-none tracking-[-0.04em] tabular-nums text-white">{wfTotal}</span>
            <span className="text-[12.5px] text-white/50">条工作流</span>
            <span className="ml-auto rounded-full bg-white/[0.10] px-2 py-[2px] text-[11px] text-white/55">本页 {dags.length} 条</span>
          </div>
          <div className="mt-4 flex h-[7px] w-full gap-[3px] overflow-hidden rounded-full bg-white/[0.13]">
            <span className="h-full rounded-full bg-[#8cab97]" style={{ width: `${(live / Math.max(1, dags.length)) * 100}%` }} title={`启用 ${live} 条`} />
            <span className="h-full flex-1 rounded-full bg-[#d6d6cc]" title={`暂停 ${dags.length - live} 条`} />
          </div>
          <div className="mt-2.5 flex flex-wrap items-center gap-x-4 gap-y-1 text-[10.5px] text-white/45">
            <span className="flex items-center gap-1"><i className="h-1.5 w-1.5 rounded-full bg-[#8cab97]" />启用 <b className="font-semibold tabular-nums text-white/70">{live}</b></span>
            <span className="flex items-center gap-1"><i className="h-1.5 w-1.5 rounded-full bg-[#d6d6cc]" />暂停 <b className="font-semibold tabular-nums text-white/70">{dags.length - live}</b></span>
            {Object.entries(recent).slice(0, 3).map(([s, n]) => (
              <span key={s} className="flex items-center gap-1"><i className="h-1.5 w-1.5 rounded-full" style={{ background: HERO_COLOR[s] ?? '#eeeee7' }} />{ZH_STATUS[s] ?? s} <b className="font-semibold tabular-nums text-white/70">{n}</b></span>
            ))}
          </div>
          <div className="card-foot card-foot-ink mt-auto text-[11px] text-white/40">
            <span>本页步骤合计 <b className="font-semibold tabular-nums text-white/75">{steps}</b></span>
            <span>点左侧工作流看它的批次</span>
          </div>
        </div>
        <ReadoutCard label="启用中" value={String(live)} unit={`/ ${dags.length}`}
          foot="暂停的工作流不会被触发时钟驱动" />
        <ReadoutCard label="本页批次" value={String(runsTotal)} unit="轮"
          foot="选中工作流的运行批次总数" tone="muted" />
      </div>

      {/* ============ ② 左侧工作流列表 + 右侧批次 ============ */}
      <div className="mt-3.5 grid grid-cols-1 gap-3.5 xl:grid-cols-[300px_minmax(0,1fr)]">
        <div className="card flex flex-col self-start p-3">
          <div className="flex items-center justify-between px-1 pb-2.5">
            <span className="text-[12.5px] font-semibold text-stone-900">工作流</span>
            <span className="text-[11px] text-stone-400">{wfTotal} 条</span>
          </div>
          <div className="flex flex-col gap-2">
            {dags.map((d) => {
              const info = wInfo[d.id];
              const active = selected === d.id;
              const isLive = d.enabled && !d.paused;
              return (
                <div key={d.id} onClick={() => { setSelected(d.id); setDetail(null); setRunsOffset(0); }}
                  className={`cursor-pointer rounded-[16px] border p-3 transition-all ${active ? 'border-transparent text-white shadow-[0_2px_8px_rgb(16_24_40/0.16)]' : 'border-[color:var(--color-hairline)] bg-white hover:border-stone-300'}`}
                  style={active ? { background: 'var(--color-ink)' } : undefined}>
                  <div className="flex items-start gap-2">
                    <div className="min-w-0 flex-1">
                      <div className={`truncate text-[13px] font-semibold ${active ? 'text-white' : 'text-stone-900'}`} title={d.name}>{d.name}</div>
                      <div className={`mt-1 truncate font-mono text-[10.5px] ${active ? 'text-white/45' : 'text-stone-400'}`}>
                        {d.dependsOnDagId != null ? `依赖上游 #${d.dependsOnDagId}` : d.cron}
                      </div>
                    </div>
                    <span className={`mt-[2px] h-2 w-2 shrink-0 rounded-full ${isLive ? 'bg-emerald-500' : 'bg-stone-300'}`}
                      title={isLive ? '启用中' : d.paused ? '已暂停' : '已停用'} />
                  </div>
                  <div className={`mt-2.5 flex items-center gap-2 border-t pt-2 text-[10.5px] ${active ? 'border-white/15 text-white/55' : 'border-[color:var(--color-hairline)] text-stone-400'}`}>
                    <span>{info?.steps ?? '…'} 步</span>
                    <span className={active ? 'text-white/20' : 'text-stone-300'}>·</span>
                    <span>{info?.last ? `最近 #${info.last.id} ${ZH_STATUS[info.last.status] ?? info.last.status}` : '暂无批次'}</span>
                    <div className="ml-auto flex items-center gap-0.5">
                      {d.enabled && <button className={`rounded-full px-1.5 py-[2px] ${active ? 'text-white/60 hover:bg-white/10' : 'text-stone-500 hover:bg-black/[0.05]'}`}
                        onClick={(e) => { e.stopPropagation(); toggleDagPause(d); }}>{d.paused ? '启用' : '暂停'}</button>}
                      <button className={`rounded-full px-1.5 py-[2px] ${active ? 'text-white/60 hover:bg-white/10' : 'text-stone-500 hover:bg-black/[0.05]'}`}
                        onClick={(e) => { e.stopPropagation(); void openEdit(d); }}>编辑</button>
                    </div>
                  </div>
                </div>
              );
            })}
            {dags.length === 0 && (
              <div className="px-2 py-10 text-center text-[12px] text-stone-400">还没有工作流 —— 点右上「新建工作流」</div>
            )}
          </div>
          <Pager total={wfTotal} offset={wfOffset} limit={WF_PAGE} onPage={setWfOffset} />
        </div>

        <div className="min-w-0 space-y-3.5">
          {/* 批次列表 */}
          <div className="card overflow-hidden">
            <div className="flex items-center justify-between border-b border-[color:var(--color-hairline)] px-4 py-2.5">
              <span className="text-[12.5px] font-semibold text-stone-900">
                批次列表{selectedDag && <span className="ml-1.5 font-normal text-stone-400">· {selectedDag.name}</span>}
              </span>
              <span className="text-[11px] text-stone-400">点一行看编排过程</span>
            </div>
            <div className="overflow-x-auto">
              <table className="table">
                <thead>
                  <tr><th className="num">批次</th><th>触发</th><th>状态</th><th>发起</th><th className="text-right">操作</th></tr>
                </thead>
                <tbody>
                  {runs.map((r) => (
                    <tr key={r.id} onClick={() => loadDetail(r.id)}
                      className={`cursor-pointer ${detail?.run?.id === r.id ? '!bg-black/[0.035]' : ''}`}>
                      <td className="num font-medium tabular-nums text-stone-900">#{r.id}</td>
                      <td className="text-[12px] text-stone-500">{trig(r.triggerReason)}</td>
                      <td><Chip status={r.status} /></td>
                      <td className="text-[12px] text-stone-500">{fmt(r.createdAt)}</td>
                      <td className="text-right whitespace-nowrap">
                        <button className="btn-ghost !h-7" onClick={(e) => { e.stopPropagation(); loadDetail(r.id); }}>
                          看流程
                        </button>
                        {detail?.run?.id === r.id && (
                          <button className="btn-ghost !h-7 !text-red-600" onClick={(e) => { e.stopPropagation(); onCancel(); }}>终止</button>
                        )}
                      </td>
                    </tr>
                  ))}
                  {runs.length === 0 && (
                    <tr><td colSpan={5} className="py-10 text-center text-[12.5px] text-stone-400">
                      {selected == null ? '先选一个工作流' : '还没有批次 —— 点右上「手动触发一次」'}
                    </td></tr>
                  )}
                </tbody>
              </table>
            </div>
            {selected != null && <Pager total={runsTotal} offset={runsOffset} limit={RUNS_PAGE} onPage={setRunsOffset} />}
          </div>

          {/* 分层流程图 */}
          {detail && (
            <div className="card p-[20px]">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <span className="text-[13px] font-semibold text-stone-900">批次 #{detail.run.id}</span>
                  <Chip status={detail.status} />
                  <span className="text-[11px] text-stone-400">v{detail.run.dagVersion ?? '—'} · {layers.length} 层</span>
                </div>
                <div className="flex items-center gap-2 text-[11px] text-stone-500">
                  <span>{trig(detail.run.triggerReason)}</span><span className="text-stone-300">·</span>
                  <span>{fmt(detail.run.createdAt)}</span>
                  <button className="btn-ghost !h-7 !text-red-600" onClick={onCancel}>终止</button>
                </div>
              </div>

              <div className="mt-4">
                {layers.map((layer, li) => (
                  <div key={li}>
                    {li > 0 && (
                      <div className="relative flex h-9 items-center justify-center">
                        <span className="absolute left-1/2 top-0 h-full w-px bg-[color:var(--color-hairline)]" />
                        <span className="relative bg-white px-2.5 text-[10.5px] text-stone-400">
                          ↓ 上一层结束后进入第 {li + 1} 层
                        </span>
                      </div>
                    )}
                    <div className="flex flex-wrap items-stretch gap-2.5">
                      {layer.map((n) => {
                        const task = taskById.get(n.node.taskId);
                        return (
                          <div key={n.node.id} className="card card-hover min-w-[200px] flex-1 p-3">
                            <div className="flex items-center gap-2">
                              <span className="font-mono text-[10px] text-stone-400">L{li + 1}</span>
                              <span className="truncate font-mono text-[12.5px] font-semibold text-stone-900" title={n.node.nodeKey}>{n.node.nodeKey}</span>
                              <span className="ml-auto shrink-0"><Chip status={n.node.status} /></span>
                            </div>
                            <div className="mt-2 truncate text-[12.5px] font-medium text-stone-700" title={task?.name}>
                              {task?.name ?? `任务 #${n.node.taskId}`}
                            </div>
                            <div className="mt-1 truncate font-mono text-[10.5px] text-stone-400" title={task?.handlerRef}>
                              {task?.handlerRef ?? '—'} · {task?.shardCount ?? '—'} 分片
                            </div>
                            <div className="mt-2.5 flex items-end justify-between gap-2 border-t border-[color:var(--color-hairline)] pt-2 text-[10.5px] text-stone-500">
                              <span className="min-w-0 truncate">exec #{n.node.executionId ?? '—'}{n.node.attempt > 0 ? ` · 重试 ${n.node.attempt}` : ''}</span>
                              {TERMINAL.has(n.node.status) && (
                                <button className="shrink-0 rounded-full bg-black/[0.055] px-2 py-[3px] font-medium text-stone-700 hover:bg-black/[0.09]"
                                  onClick={() => onRerun(n.node.id)}>重跑</button>
                              )}
                            </div>
                            {n.node.detail && (
                              <div className="mt-2 truncate text-[10.5px] text-stone-400" title={n.node.detail}>{n.node.detail}</div>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  </div>
                ))}
                {layers.length === 0 && <div className="py-8 text-center text-[12.5px] text-stone-400">该批次暂无步骤</div>}
              </div>

              <div className="mt-4 flex flex-wrap items-center gap-x-4 gap-y-1.5 border-t border-[color:var(--color-hairline)] pt-3 text-[10.5px] text-stone-500">
                {([
                  ['PENDING', '等上游'], ['RUNNING', '正在跑'], ['SUCCESS', '已完成'],
                  ['FAILED', '出错'], ['SKIPPED', '上游失败被跳过'], ['CANCELED', '被终止'],
                ] as [string, string][]).map(([s, def]) => (
                  <span key={s} className="inline-flex items-center gap-1.5">
                    <Chip status={s} /><span>{def}</span>
                  </span>
                ))}
              </div>
            </div>
          )}
        </div>
      </div>

      {/* ============ ③ 新建/编辑工作流抽屉 ============ */}
      <Drawer open={builder} onClose={() => { setBuilder(false); setBEditId(null); }}
        title={bEditId != null ? '编辑工作流' : '新建工作流'}
        sub="每一步绑定一个任务,勾选它的上游步骤决定依赖边"
        width="720px"
        footer={
          <div className="flex items-center justify-end gap-2">
            <button className="btn-secondary" onClick={() => { setBuilder(false); setBEditId(null); }} disabled={bBusy}>取消</button>
            <button className="btn-primary" onClick={onSaveDag} disabled={bBusy}>
              {bBusy ? (bEditId != null ? '保存中…' : '创建中…') : (bEditId != null ? '保存修改' : '保存并创建')}
            </button>
          </div>
        }>
        <div className="space-y-3.5">
          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">基本信息</div>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <label className="field">
                <span className="label">名称 *</span>
                <input className="input" value={bName} onChange={(e) => setBName(e.target.value)} placeholder="如:每日报表流水线" />
              </label>
              <label className="field">
                <span className="label">描述</span>
                <input className="input" value={bDesc} onChange={(e) => setBDesc(e.target.value)} placeholder="这个流水线做什么" />
              </label>
            </div>
          </div>

          <div className="card p-4">
            <div className="mb-3 text-[12.5px] font-semibold text-stone-900">触发方式</div>
            <div className="seg">
              <button type="button" className={`seg-item ${bTrig === 'cron' ? 'seg-item-active' : ''}`} onClick={() => setBTrig('cron')}>cron 定时</button>
              <button type="button" className={`seg-item ${bTrig === 'dep' ? 'seg-item-active' : ''}`} onClick={() => setBTrig('dep')}>依赖上游工作流</button>
            </div>
            {bTrig === 'cron' ? (
              <div className="mt-3">
                <label className="field">
                  <span className="label">cron 调度 *(6 段:秒 分 时 日 月 周)</span>
                  <input className="input font-mono" value={bCron} onChange={(e) => setBCron(e.target.value)} />
                </label>
                <p className="mt-1.5 text-[11px] text-stone-400">例：<code className="rounded bg-black/[0.05] px-1">0 */5 * * * *</code> 表示每 5 分钟一次。</p>
              </div>
            ) : (
              <label className="field mt-3">
                <span className="label">上游工作流 *</span>
                <select className="input" value={bDep || ''} onChange={(e) => setBDep(Number(e.target.value))}>
                  <option value="">选择上游工作流…</option>
                  {dags.map((d) => <option key={d.id} value={d.id}>#{d.id} {d.name}</option>)}
                </select>
                <span className="mt-1 text-[11px] text-stone-400">上游每成功跑完一次,本工作流自动跑一次。</span>
              </label>
            )}
          </div>

          <div className="card p-4">
            <div className="mb-3 flex items-center justify-between">
              <span className="text-[12.5px] font-semibold text-stone-900">步骤与依赖</span>
              <button className="btn-secondary !h-7" onClick={addStep}><Plus size={12} /> 加一步</button>
            </div>
            <div className="space-y-2">
              {bSteps.map((s, i) => (
                <div key={i} className="rounded-[14px] border border-[color:var(--color-hairline)] bg-black/[0.02] p-3">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="shrink-0 font-mono text-[10px] text-stone-400">0{i + 1}</span>
                    <input className="input !h-8 w-24 font-mono !text-[12px]" value={s.nodeKey}
                      onChange={(e) => setBSteps((p) => p.map((x, k) => (k === i ? { ...x, nodeKey: e.target.value } : x)))}
                      placeholder="节点名" />
                    <select className="input !h-8 min-w-0 flex-1 !text-[12px]" value={s.taskId ?? ''}
                      onChange={(e) => setBSteps((p) => p.map((x, k) => (k === i ? { ...x, taskId: e.target.value ? Number(e.target.value) : null } : x)))}>
                      <option value="">选择任务…</option>
                      {tasks.map((t) => <option key={t.id} value={t.id}>{t.name} ({t.handlerRef})</option>)}
                    </select>
                    <button className="btn-ghost !h-7 !px-2 !text-red-500" onClick={() => removeStep(i)} disabled={bSteps.length <= 1}>删除</button>
                  </div>
                  <div className="mt-2 flex flex-wrap items-center gap-2.5 text-[11px] text-stone-500">
                    <span className="text-stone-400">重试</span>
                    <input type="number" min={0} className="input !h-8 w-16 !text-[12px]" value={s.maxRetries}
                      onChange={(e) => setBSteps((p) => p.map((x, k) => (k === i ? { ...x, maxRetries: Math.max(0, Number(e.target.value || 0)) } : x)))} />
                    <span className="text-stone-400">间隔 ms</span>
                    <input type="number" min={0} step={100} className="input !h-8 w-20 !text-[12px]" value={s.backoffMs}
                      onChange={(e) => setBSteps((p) => p.map((x, k) => (k === i ? { ...x, backoffMs: Math.max(0, Number(e.target.value || 0)) } : x)))} />
                    <select className="input !h-8 w-32 !text-[12px]" value={s.runIf}
                      onChange={(e) => setBSteps((p) => p.map((x, k) => (k === i ? { ...x, runIf: e.target.value } : x)))}>
                      <option value="all_success">全部上游成功</option>
                      <option value="any_success">任一上游成功</option>
                    </select>
                  </div>
                  {i >= 1 && (
                    <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 border-t border-[color:var(--color-hairline)] pt-2 text-[11px] text-stone-500">
                      <span className="text-stone-400">本步之前须完成:</span>
                      {Array.from({ length: i }, (_, j) => j).map((j) => (
                        <label key={j} className="inline-flex cursor-pointer items-center gap-1">
                          <input type="checkbox" checked={(bDeps[i] ?? []).includes(j)} onChange={() => toggleDep(i, j)} />
                          {keyOf(j)}
                        </label>
                      ))}
                    </div>
                  )}
                </div>
              ))}
            </div>
          </div>

          {bErr && <div className="rounded-[13px] bg-red-50 px-3.5 py-2.5 text-[12.5px] text-red-700">{bErr}</div>}
        </div>
      </Drawer>
    </div>
  );
}
