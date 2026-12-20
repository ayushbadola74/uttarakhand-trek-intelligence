import { Mountain } from 'lucide-react';

export function Navbar() {
  return (
    <header className="sticky top-0 z-30 border-b border-white/10 bg-alpine-950/90 backdrop-blur-md">
      <div className="mx-auto flex max-w-6xl items-center justify-between px-6 py-4">
        <a href="#top" className="flex items-center gap-2.5 text-white">
          <span className="flex h-9 w-9 items-center justify-center rounded-lg bg-alpine-700/80 ring-1 ring-white/15">
            <Mountain className="h-5 w-5 text-summit-100" />
          </span>
          <div className="leading-tight">
            <p className="font-display text-sm font-bold tracking-tight">
              Uttarakhand Trek Intelligence
            </p>
            <p className="text-[11px] font-medium text-teal-200/75">
              Phase 1 Foundation
            </p>
          </div>
        </a>

        <nav className="hidden items-center gap-7 text-sm font-medium text-slate-200 md:flex">
          <a href="#architecture" className="transition hover:text-white">
            Architecture
          </a>
          <a href="#dataset" className="transition hover:text-white">
            Dataset
          </a>
          <a href="#roadmap" className="transition hover:text-white">
            Roadmap
          </a>
          <a
            href="#status"
            className="rounded-full bg-white/10 px-4 py-1.5 text-white ring-1 ring-white/15 transition hover:bg-white/20"
          >
            System Status
          </a>
        </nav>
      </div>
    </header>
  );
}
