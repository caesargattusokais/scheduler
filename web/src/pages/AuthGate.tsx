// web/src/pages/AuthGate.tsx
// 登录/注册统一认证门(green bento 分屏):左品牌面板 + 右表单卡。onAuthed 桥接 App 会话门。
import { useEffect, useState } from 'react';
import {
  CalendarClock, Check, GitBranch, Layers, Lock, LogIn, ShieldCheck, UserPlus,
} from 'lucide-react';
import { login, me, register, setPendingCurrentPassword } from '../api/client';

type Mode = 'login' | 'register';

const FEATURES = [
  { icon: Layers, title: '任务编排', desc: '声明式任务与分片调度' },
  { icon: GitBranch, title: '工作流 DAG', desc: '可视化编排跨任务依赖' },
  { icon: CalendarClock, title: '执行审计', desc: '全链路执行/重跑/死信追踪' },
];

/** 简单口令强度评估:长度 + 数字 + 大小写,0–3 档。 */
function strength(pw: string): number {
  let s = 0;
  if (pw.length >= 8) s++;
  if (/\d/.test(pw) && pw.length >= 8) s++;
  if (/[a-z]/.test(pw) && /[A-Z]/.test(pw)) s++;
  return s;
}

export default function AuthGate({ onAuthed }: { onAuthed: () => void }) {
  const [mode, setMode] = useState<Mode>('login');
  const [name, setName] = useState('');
  const [password, setPassword] = useState('');
  const [confirm, setConfirm] = useState('');
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  // 挂载时先探当前会话:已登录(me 200)则直接进主界面,不闪烁登录表单。
  const [checking, setChecking] = useState(true);

  useEffect(() => {
    (async () => {
      try {
        await me();
        onAuthed();
      } catch {
        // 401 → 未登录,停留认证页。
      } finally {
        setChecking(false);
      }
    })();
  }, [onAuthed]);

  const switchMode = (m: Mode) => {
    setMode(m);
    setErr(null);
    setConfirm('');
  };

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (busy) return;
    if (mode === 'login' && (!name.trim() || !password)) return;
    if (mode === 'register' && (!name.trim() || !password || password !== confirm)) {
      setErr('两次输入的密码不一致');
      return;
    }
    setBusy(true);
    setErr(null);
    try {
      const lr = mode === 'login'
        ? await login(name.trim(), password)
        : await register(name.trim(), password);
      if (lr.mustChangePassword) setPendingCurrentPassword(password);
      onAuthed();
    } catch (e2) {
      // client 层已把认证错误友好化(优先后端 message,状态码中文兜底),直接展示即可。
      setErr(e2 instanceof Error ? e2.message : String(e2));
    } finally {
      setBusy(false);
    }
  };

  if (checking) {
    return <div className="flex min-h-screen items-center justify-center bg-canvas text-sm text-slate-400">校验会话…</div>;
  }

  const st = strength(password);
  const strengthLabel = ['弱', '中', '强', '强'][st];
  const strengthColor = ['bg-slate-200', 'bg-red-400', 'bg-amber-400', 'bg-accent'][st];

  return (
    <div className="auth-split">
      {/* 左:品牌面板(深绿渐变,lg 以下隐藏) */}
      <div className="auth-brand">
        {/* 点阵纹理:极低透明度,只提供织物感不抢内容 */}
        <div aria-hidden className="pointer-events-none absolute inset-0 opacity-[0.06]"
          style={{ backgroundImage: 'radial-gradient(circle at 1px 1px, #fff 1px, transparent 0)', backgroundSize: '22px 22px' }} />
        <div className="relative flex items-center gap-3">
          <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-white/15 text-base font-bold backdrop-blur">S</span>
          <div>
            <div className="text-[15px] font-semibold tracking-tight">Scheduler</div>
            <div className="text-[11.5px] text-white/60">分布式任务调度平台</div>
          </div>
        </div>
        <div className="relative space-y-8">
          <h2 className="text-[32px] font-semibold leading-[1.28] tracking-[-0.02em]">
            声明式调度,
            <br />
            每一次执行都有据可查。
          </h2>
          <div className="space-y-5">
            {FEATURES.map((f) => (
              <div key={f.title} className="flex items-start gap-3">
                <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-white/10 ring-1 ring-white/10 backdrop-blur">
                  <f.icon size={15} />
                </span>
                <div>
                  <div className="text-[13px] font-medium">{f.title}</div>
                  <div className="text-[11.5px] text-white/55">{f.desc}</div>
                </div>
              </div>
            ))}
          </div>
        </div>
        <div className="relative flex items-center gap-1.5 text-[11.5px] text-white/45">
          <ShieldCheck size={13} />
          会话由 HttpOnly Cookie 承载 · 登录失败指数退避
        </div>
      </div>

      {/* 右:表单 */}
      <div className="auth-pane bg-canvas">
        <form className="auth-card" onSubmit={submit}>
          <div className="mb-1 flex items-center gap-2 lg:hidden">
            <span className="sidebar-brand-mark">S</span>
            <span className="text-base font-semibold text-slate-900">Scheduler</span>
          </div>
          <h1 className="text-[22px] font-semibold tracking-[-0.02em] text-slate-900">
            {mode === 'login' ? '登录 Scheduler' : '注册操作者'}
          </h1>
          <p className="mb-7 mt-1.5 text-[13px] text-stone-500">
            {mode === 'login' ? '使用操作者账号与密码登录' : '创建 OPERATOR 账号,注册后自动登录'}
          </p>

          {err && (
            <div data-testid="auth-error" className="mb-4 rounded-xl border border-red-200 bg-red-50 px-3 py-2 text-sm break-all text-red-700">
              {err}
            </div>
          )}

          <label className="field mb-4">
            <span className="label">操作者名</span>
            <input
              className="input h-10" placeholder="2–32 位字母/数字/点/连字符/下划线"
              value={name} autoComplete="username"
              onChange={(e) => setName(e.target.value)}
            />
          </label>

          <label className="field mb-1.5">
            <span className="label">密码</span>
            <input
              className="input h-10" type="password" placeholder={mode === 'register' ? '至少 8 位且包含数字' : '密码'}
              value={password} autoComplete={mode === 'register' ? 'new-password' : 'current-password'}
              onChange={(e) => setPassword(e.target.value)}
            />
          </label>

          {/* 注册模式:确认密码 + 强度条 */}
          {mode === 'register' && (
            <>
              <label className="field mb-1.5 mt-3">
                <span className="label">确认密码</span>
                <input
                  className="input h-10" type="password" placeholder="再输入一次密码"
                  value={confirm} autoComplete="new-password"
                  onChange={(e) => setConfirm(e.target.value)}
                />
              </label>
              <div className="mb-4 flex items-center gap-2">
                <div className="flex h-1.5 flex-1 gap-1">
                  {[0, 1, 2].map((i) => (
                    <span key={i} className={`h-full flex-1 rounded-full ${i < st ? strengthColor : 'bg-slate-200'}`} />
                  ))}
                </div>
                <span className="w-8 text-right text-xs text-slate-400">{password ? strengthLabel : ''}</span>
              </div>
              <p className="mb-4 flex items-center gap-1.5 text-xs text-slate-400">
                <Check size={13} className="text-accent" />
                至少 8 位,且至少包含一个数字
              </p>
            </>
          )}

          <button
            className="btn-primary !h-10 w-full justify-center"
            type="submit"
            disabled={busy || !name.trim() || !password || (mode === 'register' && password !== confirm)}
          >
            {busy ? (mode === 'login' ? '登录中…' : '注册中…')
              : mode === 'login' ? (
                <><LogIn size={15} /> 登录</>
              ) : (
                <><UserPlus size={15} /> 注册并登录</>
              )}
          </button>

          <div className="mt-5 border-t border-slate-100 pt-4 text-center text-sm">
            {mode === 'login' ? (
              <span className="text-slate-500">
                还没有账号?
                <button type="button" className="ml-1 font-medium text-accent hover:underline" onClick={() => switchMode('register')}>
                  注册操作者
                </button>
              </span>
            ) : (
              <span className="text-slate-500">
                已有账号?
                <button type="button" className="ml-1 font-medium text-accent hover:underline" onClick={() => switchMode('login')}>
                  直接登录
                </button>
              </span>
            )}
          </div>

          <div className="mt-3 flex items-center justify-center gap-1 text-xs text-slate-400">
            <Lock size={12} />
            密码以 BCrypt 加密存储,服务端不会看到明文
          </div>
        </form>
      </div>
    </div>
  );
}
