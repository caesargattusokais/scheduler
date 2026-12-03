// web/src/components/ui.tsx
// 共享 UI 原语(21st.dev shadcn 系美学):Ticker 数字滚动、PageHeader 页头、
// EmptyState 空态、Skeleton 骨架屏。纯视觉组件,不触任何业务逻辑。
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { createPortal } from 'react-dom';
import type { LucideIcon } from 'lucide-react';

/** 数字滚动:值变化时用 rAF 在 400ms 内从旧值滑到新值(21st.dev Number Ticker 风)。 */
export function Ticker({ value, fallback = '--' }: { value: number | null; fallback?: string }) {
  const [display, setDisplay] = useState<number | null>(value);
  const prevRef = useRef<number | null>(value);

  useEffect(() => {
    const prev = prevRef.current;
    prevRef.current = value;
    if (value === null || prev === null || prev === value) { setDisplay(value); return; }
    const t0 = performance.now();
    const DUR = 400;
    let raf = 0;
    const step = (t: number) => {
      const p = Math.min(1, (t - t0) / DUR);
      const eased = 1 - (1 - p) * (1 - p) * (1 - p); // easeOutCubic
      setDisplay(prev + (value - prev) * eased);
      if (p < 1) raf = requestAnimationFrame(step);
    };
    raf = requestAnimationFrame(step);
    return () => cancelAnimationFrame(raf);
  }, [value]);

  return <>{display === null ? fallback : Math.round(display).toLocaleString()}</>;
}

/**
 * 统一页头:巨型标题 + 副题 + 右侧操作区。
 * Corbel 语汇:标题即主角(31px 紧字距),不挂图标徽章——
 * 之前的灰色小图标(四方块/圆圈)只会让人读成"加载中"或色块噪点。
 * icon 参数保留以兼容既有调用点,但不再渲染。
 */
export function PageHeader({ title, sub, actions }: {
  icon?: LucideIcon;
  title: string;
  sub?: string;
  actions?: ReactNode;
}) {
  return (
    <div className="page-head">
      <div>
        <h1 className="page-title">{title}</h1>
        {sub && <p className="page-sub">{sub}</p>}
      </div>
      {actions && <div className="flex shrink-0 items-center gap-2 pt-1">{actions}</div>}
    </div>
  );
}

/** 空态:居中图标 + 主/副文案。 */
export function EmptyState({ icon: Icon, title, sub }: { icon: LucideIcon; title: string; sub?: string }) {
  return (
    <div className="flex flex-col items-center gap-1.5 py-14 text-center">
      <span className="mb-1.5 flex h-11 w-11 items-center justify-center rounded-2xl bg-slate-100 text-slate-300">
        <Icon size={22} />
      </span>
      <p className="text-sm font-medium text-slate-500">{title}</p>
      {sub && <p className="text-xs text-slate-400">{sub}</p>}
    </div>
  );
}

/** 读数卡:label + 巨数字 + 脚注。白/浅灰两色交替,制造卡片底色节奏。
 *  四页共用(任务/执行/事件/DAG),保证 hero 右侧的读数卡长得完全一致。 */
export function ReadoutCard({ label, value, unit, foot, tone = 'white' }: {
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

/** 右侧抽屉:承载长表单与详情,避免页面被一个弹窗/追加卡片撑变形。
 *  Escape 与遮罩点击关闭;内容区独立滚动,页脚操作条固定。 */
export function Drawer({ open, onClose, title, sub, footer, children, width = '560px' }: {
  open: boolean;
  onClose: () => void;
  title: string;
  sub?: string;
  footer?: ReactNode;
  children: ReactNode;
  width?: string;
}) {
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose(); };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [open, onClose]);
  if (!open) return null;
  // Portal 到 body:main.content.page-fade 带 transform,会创建 containing block,
  // 让 fixed 抽屉相对 main(而非视口)定位 —— footer 被长内容顶到屏幕外。挂到 body 彻底绕开。
  return createPortal(
    <div className="fixed inset-0 z-50 flex justify-end bg-stone-900/35" onClick={onClose}>
      <div className="flex h-full w-full flex-col bg-canvas shadow-[-8px_0_36px_rgb(16_24_40/0.14)]"
        style={{ maxWidth: width }} onClick={(e) => e.stopPropagation()}>
        <div className="flex items-start justify-between gap-4 border-b border-[color:var(--color-hairline)] bg-white px-6 py-4">
          <div className="min-w-0">
            <h2 className="text-[17px] font-semibold tracking-[-0.02em] text-stone-900">{title}</h2>
            {sub && <p className="mt-1 text-[12px] text-stone-500">{sub}</p>}
          </div>
          <button type="button" onClick={onClose} aria-label="关闭"
            className="flex h-7 w-7 shrink-0 items-center justify-center rounded-full text-[17px] leading-none text-stone-400 transition-colors hover:bg-black/[0.05] hover:text-stone-700">×</button>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto px-6 py-5">{children}</div>
        {footer && <div className="border-t border-[color:var(--color-hairline)] bg-white px-6 py-3">{footer}</div>}
      </div>
    </div>,
    document.body,
  );
}

/** 骨架屏行:表格加载中的 shimmer 占位。 */
export function SkeletonRows({ rows = 4, cols = 5 }: { rows?: number; cols?: number }) {
  return (
    <tbody>
      {Array.from({ length: rows }, (_, r) => (
        <tr key={r}>
          {Array.from({ length: cols }, (_, c) => (
            <td key={c}><span className="skeleton block h-4" style={{ width: `${55 + ((r + c) % 3) * 15}%` }} /></td>
          ))}
        </tr>
      ))}
    </tbody>
  );
}
