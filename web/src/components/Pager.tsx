import { ChevronLeft, ChevronRight } from 'lucide-react';

/** 统一列表分页:共 N 条 + 上一页/下一页,从 total 推导页数与边界禁用态。 */
export default function Pager({ total, offset, limit, onPage }: {
  total: number;
  offset: number;
  limit: number;
  onPage: (offset: number) => void;
}) {
  if (total === 0) return null;
  const page = Math.floor(offset / limit) + 1;
  const pages = Math.max(1, Math.ceil(total / limit));
  return (
    <div className="mt-4 flex items-center justify-between text-[12.5px] text-stone-500">
      <span>共 <span className="font-medium text-slate-700 tabular-nums">{total.toLocaleString()}</span> 条</span>
      <div className="flex items-center gap-1.5">
        <button className="btn-secondary !h-8 !px-2" disabled={page <= 1} onClick={() => onPage(offset - limit)} title="上一页">
          <ChevronLeft size={14} />
        </button>
        <span className="px-2 tabular-nums text-slate-600">{page} <span className="text-stone-300">/</span> {pages}</span>
        <button className="btn-secondary !h-8 !px-2" disabled={page >= pages} onClick={() => onPage(offset + limit)} title="下一页">
          <ChevronRight size={14} />
        </button>
      </div>
    </div>
  );
}
