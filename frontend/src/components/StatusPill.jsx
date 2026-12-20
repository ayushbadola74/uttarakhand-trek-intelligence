export function StatusPill({ tone = 'neutral', label }) {
  const styles = {
    ok: 'bg-emerald-50 text-emerald-800 ring-emerald-200',
    warn: 'bg-amber-50 text-amber-800 ring-amber-200',
    error: 'bg-rose-50 text-rose-800 ring-rose-200',
    neutral: 'bg-slate-100 text-slate-700 ring-slate-200',
  };

  const dotStyles = {
    ok: 'bg-emerald-500',
    warn: 'bg-amber-500',
    error: 'bg-rose-500',
    neutral: 'bg-slate-400',
  };

  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-semibold ring-1 ring-inset ${
        styles[tone] || styles.neutral
      }`}
    >
      <span className={`h-1.5 w-1.5 rounded-full ${dotStyles[tone] || dotStyles.neutral}`} />
      {label}
    </span>
  );
}
