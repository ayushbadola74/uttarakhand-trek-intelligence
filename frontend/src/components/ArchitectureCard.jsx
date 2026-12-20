export function ArchitectureCard({ icon: Icon, badge, title, description, meta }) {
  return (
    <div className="group flex h-full flex-col rounded-2xl border border-slate-200 bg-white p-6 shadow-sm transition hover:-translate-y-0.5 hover:border-alpine-600/40 hover:shadow-md">
      <div className="mb-4 flex items-center justify-between">
        <span className="flex h-11 w-11 items-center justify-center rounded-xl bg-alpine-50 text-alpine-700 ring-1 ring-alpine-100">
          <Icon className="h-5 w-5" />
        </span>
        {badge ? (
          <span className="rounded-full bg-slate-100 px-2.5 py-1 text-[11px] font-semibold uppercase tracking-wide text-slate-600">
            {badge}
          </span>
        ) : null}
      </div>
      <h3 className="font-display text-lg font-bold text-slate-900">{title}</h3>
      <p className="mt-2 flex-1 text-sm leading-relaxed text-slate-600">{description}</p>
      {meta ? (
        <p className="mt-4 border-t border-slate-100 pt-3 font-mono text-xs text-slate-500">
          {meta}
        </p>
      ) : null}
    </div>
  );
}
