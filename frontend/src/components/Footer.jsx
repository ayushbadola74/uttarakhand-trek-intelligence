import { Mountain } from 'lucide-react';

export function Footer() {
  return (
    <footer className="border-t border-slate-200 bg-white">
      <div className="mx-auto flex max-w-6xl flex-col items-start justify-between gap-4 px-6 py-8 text-sm text-slate-500 sm:flex-row sm:items-center">
        <div className="flex items-center gap-2 font-medium text-slate-700">
          <Mountain className="h-4 w-4 text-alpine-700" />
          Uttarakhand Trek Intelligence
        </div>
        <p>
          Phase 1 Foundation &middot; Raw source of truth:{' '}
          <code className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-xs text-slate-700">
            Trek_100.csv
          </code>
        </p>
      </div>
    </footer>
  );
}
