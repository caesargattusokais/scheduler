// web/src/components/ui.tsx
// 共享 UI 原语(21st.dev shadcn 系美学):Ticker 数字滚动、PageHeader 页头、
// EmptyState 空态、Skeleton 骨架屏。纯视觉组件,不触任何业务逻辑。
import { useEffect, useRef, useState, type ReactNode } from 'react';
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
