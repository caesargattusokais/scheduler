import { useCallback, useEffect, useState } from 'react';
import { BrowserRouter, Link, Navigate, NavLink, Route, Routes } from 'react-router-dom';
import {
  Bell, CircleHelp, Gauge, KeyRound, LayoutGrid, LogOut,
  RotateCw, Scale, ScrollText, Settings2, TriangleAlert, Users, Workflow, Zap, Mail,
} from 'lucide-react';
import { logout, me } from './api/client';
import type { OperatorEntry } from './api/types';
import AuthGate from './pages/AuthGate';
import ForcePasswordChange from './pages/ForcePasswordChange';
import DashboardPage from './pages/DashboardPage';
import TasksPage from './pages/TasksPage';
import ExecutionsPage from './pages/ExecutionsPage';
import DlqPage from './pages/DlqPage';
import StuckPage from './pages/StuckPage';
import DagsPage from './pages/DagsPage';
import MetricsPage from './pages/MetricsPage';
import AlertsPage from './pages/AlertsPage';
import AuditPage from './pages/AuditPage';
import ReconcilePage from './pages/ReconcilePage';
import OperatorsPage from './pages/OperatorsPage';
import EventsPage from './pages/EventsPage';
import NotificationsPage from './pages/NotificationsPage';
import SettingsPage from './pages/SettingsPage';

/** 分组导航:运营(调度主链路) / 治理(可靠性闭环) / 可观测 / 系统(admin)。 */
const NAV_GROUPS: Array<{ label: string; items: Array<{ to: string; label: string; icon: typeof LayoutGrid; adminOnly?: boolean }> }> = [
  {
    label: '运营',
    items: [
      { to: '/tasks', label: '任务', icon: LayoutGrid },
      { to: '/executions', label: '执行', icon: RotateCw },
      { to: '/events', label: '事件', icon: Mail }, // 3b 入口(事件触发入站)
      { to: '/dlq', label: 'DLQ', icon: TriangleAlert },
      { to: '/dags', label: '工作流', icon: Workflow },
    ],
  },
  {
    label: '治理',
    items: [
      { to: '/reconcile', label: '对账', icon: Scale },
      { to: '/alerts', label: '告警', icon: Zap }, // 治理·健康 landing(聚合各页不健康信号,可下钻)
      { to: '/notifications', label: '通知', icon: Bell }, // 4-1 入口(webhook 订阅 + 投递历史)
    ],
  },
  {
    label: '可观测',
    items: [
      { to: '/metrics', label: '指标', icon: Gauge },
      { to: '/audits', label: '审计', icon: ScrollText }, // 第 6 入口
    ],
  },
  {
    label: '系统',
    items: [
      { to: '/operators', label: '操作者', icon: Users, adminOnly: true }, // 第 7 入口(操作者目录,仅 ADMIN 可管理/可见)
      { to: '/settings', label: '运行时设置', icon: Settings2 }, // 热键:DB 运行时热更新(写 ADMIN)
    ],
  },
];

export default function App() {
  const [meOp, setMeOp] = useState<OperatorEntry | null>(null);
  /** true=当前会话仍在强制改密(must_change_password 引导置位)→ 硬门,须先自助改密才能进入主界面。 */
  const [mustChange, setMustChange] = useState(false);
  const [gatePending, setGatePending] = useState(true);

  /** 重探会话身份(登录/改密后调用):me() 返回 operator + must_change 标,据以在认证门/强制改密门/主界面间切换。 */
  const refresh = useCallback(async () => {
    setGatePending(true);
    try {
      const r = await me();
      setMeOp(r.operator);
      setMustChange(Boolean(r.mustChangePassword));
    } catch {
      setMeOp(null); // 401 → 未认证,渲染认证门。
      setMustChange(false);
    } finally {
      setGatePending(false);
    }
  }, []);

  useEffect(() => { void refresh(); }, [refresh]);

  const isAdmin = meOp?.role === 'ADMIN';

  // BrowserRouter 须包裹整棵被认证门保护的树:AuthGate 内部跳转依赖 Router 上下文。
  return (
    <BrowserRouter>
      {gatePending ? <div className="flex min-h-screen items-center justify-center bg-canvas text-sm text-slate-400">校验会话…</div> :
        // 未登录:渲染认证门(登录/注册)。
        !meOp ? <AuthGate onAuthed={refresh} /> :
        // 共享默认口令仍须改密:硬门,先设置专属密码再进主界面。
        mustChange ? <ForcePasswordChange onDone={() => setMustChange(false)} /> :
      <div className="shell">
        <aside className="sidebar sticky top-0 flex h-screen">
          <div className="flex h-full w-full flex-col">
            <div className="sidebar-brand">
              <span className="sidebar-brand-mark">S</span>
              <span className="flex-1">Scheduler</span>
              {isAdmin && (
                <span className="rounded-full bg-white/10 px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wider text-emerald-300">admin</span>
              )}
            </div>
            <nav className="sidebar-nav">
              <NavLink to="/" end className={({ isActive }) => `navlink${isActive ? ' active' : ''}`}>
                <LayoutGrid size={16} className="shrink-0" />
                概览
              </NavLink>
              {NAV_GROUPS.map((g) => (
                <div key={g.label} className="mt-1">
                  <div className="sidebar-group">{g.label}</div>
                  {g.items
                    .filter((n) => !n.adminOnly || isAdmin)
                    .map((n) => (
                      <NavLink key={n.to} to={n.to} end={n.to === '/tasks'} className={({ isActive }) => `navlink${isActive ? ' active' : ''}`}>
                        <n.icon size={16} className="shrink-0" />
                        {n.label}
                      </NavLink>
                    ))}
                </div>
              ))}
            </nav>
            <div className="sidebar-operator">
              <div className="flex items-center gap-2.5">
                <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-full text-sm font-semibold text-white"
                  style={{ background: 'linear-gradient(135deg,#2ea36a,#14532d)' }}>
                  {meOp.name.slice(0, 1).toUpperCase()}
                </span>
                <div className="min-w-0 flex-1">
                  <div className="truncate text-sm font-medium text-white">{meOp.name}</div>
                  <div className="text-[11px] text-white/45">{meOp.role === 'ADMIN' ? '管理员' : '操作者'}</div>
                </div>
              </div>
              <Link className="btn-secondary w-full justify-center border-transparent bg-white/8 text-white/80 hover:bg-white/15 hover:text-white" to="/force-password"
                title="修改自己的登录密码(验当前密,成功后旧会话失效、新会话无缝接续)">
                <KeyRound size={14} />
                修改密码
              </Link>
              <button className="btn-secondary w-full justify-center border-transparent bg-white/8 text-white/80 hover:bg-white/15 hover:text-white" type="button"
                title="注销当前会话(清除 HttpOnly 会话 cookie)"
                onClick={async () => { await logout(); setMeOp(null); }}>
                <LogOut size={14} />
                登出
              </button>
            </div>
          </div>
        </aside>
        <main className="content page-fade">
          <Routes>
            <Route path="/" element={<DashboardPage />} />
            <Route path="/tasks" element={<TasksPage />} />
            <Route path="/executions" element={<ExecutionsPage />} />
            <Route path="/events" element={<EventsPage />} />
            <Route path="/dlq" element={<DlqPage />} />
            <Route path="/stuck" element={<StuckPage />} />
            <Route path="/reconcile" element={<ReconcilePage />} />
            <Route path="/dags" element={<DagsPage />} />
            <Route path="/metrics" element={<MetricsPage />} />
            <Route path="/alerts" element={<AlertsPage />} />
            <Route path="/audits" element={<AuditPage />} />
            <Route path="/operators" element={isAdmin ? <OperatorsPage currentName={meOp.name} /> : <Navigate to="/" replace />} />
            <Route path="/notifications" element={<NotificationsPage />} />
            <Route path="/settings" element={<SettingsPage />} />
            {/* 自助改密页(身份菜单入口;强制改密走上方硬门分支,不经此路由) */}
            <Route path="/force-password" element={<ForcePasswordChange />} />
            <Route path="*" element={<div className="flex flex-col items-center gap-2 py-20 text-slate-400"><CircleHelp size={28} /><span>页面不存在</span></div>} />
          </Routes>
        </main>
      </div>}
    </BrowserRouter>
  );
}
