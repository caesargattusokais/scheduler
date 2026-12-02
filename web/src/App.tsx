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

const NAV = [
  { to: '/tasks', label: '任务', icon: LayoutGrid },
  { to: '/executions', label: '执行', icon: RotateCw },
  { to: '/events', label: '事件', icon: Mail }, // 3b 入口(事件触发入站)
  { to: '/dlq', label: 'DLQ', icon: TriangleAlert },
  { to: '/reconcile', label: '对账', icon: Scale },
  { to: '/dags', label: '工作流', icon: Workflow },
  { to: '/metrics', label: '指标', icon: Gauge },
  { to: '/alerts', label: '告警', icon: Zap }, // 治理·健康 landing(聚合各页不健康信号,可下钻)
  { to: '/audits', label: '审计', icon: ScrollText }, // 第 6 入口
  { to: '/operators', label: '操作者', icon: Users, adminOnly: true }, // 第 7 入口(操作者目录,仅 ADMIN 可管理/可见)
  { to: '/notifications', label: '通知', icon: Bell }, // 4-1 入口(webhook 订阅 + 投递历史)
  { to: '/settings', label: '运行时设置', icon: Settings2 }, // 热键:DB 运行时热更新(写 ADMIN)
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
  const visibleNav = NAV.filter((n) => !n.adminOnly || isAdmin);

  // BrowserRouter 须包裹整棵被认证门保护的树:AuthGate 内部跳转依赖 Router 上下文。
  return (
    <BrowserRouter>
      {gatePending ? <div className="flex min-h-screen items-center justify-center bg-canvas text-sm text-slate-400">校验会话…</div> :
        // 未登录:渲染认证门(登录/注册)。
        !meOp ? <AuthGate onAuthed={refresh} /> :
        // 共享默认口令仍须改密:硬门,先设置专属密码再进主界面。
        mustChange ? <ForcePasswordChange onDone={() => setMustChange(false)} /> :
      <div className="shell">
        <aside className="sidebar sticky top-0 flex h-screen flex-col">
          <div className="sidebar-brand">
            <span className="sidebar-brand-mark">S</span>
            Scheduler
          </div>
          <nav className="sidebar-nav flex-1 overflow-y-auto">
            <NavLink to="/" end className={({ isActive }) => `navlink${isActive ? ' active' : ''}`}>
              <LayoutGrid size={16} className="shrink-0 text-slate-400" />
              概览
            </NavLink>
            {visibleNav.map((n) => (
              <NavLink key={n.to} to={n.to} end={n.to === '/tasks'} className={({ isActive }) => `navlink${isActive ? ' active' : ''}`}>
                <n.icon size={16} className="shrink-0 text-slate-400" />
                {n.label}
              </NavLink>
            ))}
          </nav>
          <div className="sidebar-operator">
            <span className="label">当前操作者</span>
            <div className="flex items-center gap-2">
              <span className="flex h-7 w-7 items-center justify-center rounded-full bg-accent-soft text-xs font-semibold text-accent">
                {meOp.name.slice(0, 1).toUpperCase()}
              </span>
              <span className="truncate font-mono text-sm text-slate-700">{meOp.name}</span>
              <span className={meOp.role === 'ADMIN'
                ? 'rounded-full bg-accent-soft px-2 py-0.5 text-xs font-medium text-accent'
                : 'rounded-full bg-slate-100 px-2 py-0.5 text-xs font-medium text-slate-600'}>{meOp.role}</span>
            </div>
            <Link className="btn-secondary w-full justify-center" to="/force-password"
              title="修改自己的登录密码(验当前密,成功后旧会话失效、新会话无缝接续)">
              <KeyRound size={14} />
              修改密码
            </Link>
            <button className="btn-secondary w-full justify-center" type="button"
              title="注销当前会话(清除 HttpOnly 会话 cookie)"
              onClick={async () => { await logout(); setMeOp(null); }}>
              <LogOut size={14} />
              登出
            </button>
          </div>
        </aside>
        <main className="content">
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
