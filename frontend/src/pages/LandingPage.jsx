import { useCallback, useEffect, useState } from 'react';
import {
  Activity,
  Cloud,
  Database,
  FileSpreadsheet,
  GitBranch,
  Layers,
  Map,
  RefreshCw,
  Server,
  ShieldCheck,
  Workflow,
} from 'lucide-react';
import {
  ArchitectureCard,
  Footer,
  Navbar,
  StatusPill,
} from '../components/index.js';
import { fetchBackendHealth } from '../services/api.js';

const DATASET_FACTS = [
  { label: 'Master Records', value: '100', note: 'Unique IDs 1–100 (Raw)' },
  { label: 'Schema Columns', value: '16', note: 'Coordinates, elevation, season, cost' },
  { label: 'Needs Verification', value: '12', note: '33 placeholder cells preserved as-is' },
  { label: 'Fabricated Values', value: '0', note: 'Immutable source of truth' },
];

const ARCHITECTURE_LAYERS = [
  {
    icon: FileSpreadsheet,
    badge: 'Active',
    title: 'Raw Layer',
    description:
      'Preserves Trek_100.csv byte-for-byte alongside future raw weather API snapshots. Zero silent mutation or synthetic imputation.',
    meta: 'pipeline/data/raw/{treks,weather}/',
  },
  {
    icon: Layers,
    badge: 'Phase 2',
    title: 'Silver Layer',
    description:
      'Schema-validated, typed Parquet datasets with parsed duration/cost ranges, coordinate bounds checks, and explicit quality flags.',
    meta: 'pipeline/data/silver/',
  },
  {
    icon: ShieldCheck,
    badge: 'Phase 2',
    title: 'Gold Layer',
    description:
      'Curated trek discovery and analytics tables prepared for PostgreSQL + PostGIS loading, Databricks SQL, and API serving.',
    meta: 'pipeline/data/gold/',
  },
  {
    icon: Cloud,
    badge: 'Ready',
    title: 'AWS S3 & Databricks',
    description:
      'Storage configuration abstracts local disk and future S3 prefixes via STORAGE_BACKEND without requiring cloud keys today.',
    meta: 'pipeline/cloud/s3/ · pipeline/databricks/',
  },
  {
    icon: Workflow,
    badge: 'Ready',
    title: 'Apache Airflow',
    description:
      'DAG, plugin, and log folders are prepared to orchestrate ingestion, data-quality checks, and PySpark jobs in a later phase.',
    meta: 'pipeline/airflow/dags/',
  },
  {
    icon: Database,
    badge: 'Configured',
    title: 'PostGIS & FastAPI',
    description:
      'Layered FastAPI service organized into routes, services, models, and PostGIS-ready SQLAlchemy config (SRID 4326).',
    meta: 'backend/app/ · /api/v1/health',
  },
];

const ROADMAP = [
  {
    phase: 'Phase 1',
    title: 'Application & Data Foundation',
    status: 'Current',
    tone: 'ok',
    detail:
      'FastAPI health API, PostGIS config, React + Vite + Tailwind UI, Raw/Silver/Gold layout, and Trek_100.csv schema contract.',
  },
  {
    phase: 'Phase 2',
    title: 'Trek Ingestion & Data Quality',
    status: 'Next',
    tone: 'warn',
    detail:
      'Pandas ingestion, schema and coordinate validation, duplicate flagging, data-quality report, PySpark Silver/Gold jobs, and pytest suite.',
  },
  {
    phase: 'Phase 3',
    title: 'Weather, Airflow & Cloud Storage',
    status: 'Planned',
    tone: 'neutral',
    detail:
      'Weather snapshot ingestion, Airflow DAG orchestration, AWS S3 Raw/Silver/Gold sync, and Databricks analytics integration.',
  },
  {
    phase: 'Phase 4',
    title: 'PostGIS Discovery & Interactive Maps',
    status: 'Planned',
    tone: 'neutral',
    detail:
      'Spatial trek queries from PostGIS, interactive route maps under frontend/src/maps/, filters, and elevation insights.',
  },
];

export default function LandingPage() {
  const [healthState, setHealthState] = useState({
    loading: true,
    data: null,
    error: null,
  });

  const checkHealth = useCallback(async (signal) => {
    setHealthState((prev) => ({ ...prev, loading: true, error: null }));
    try {
      const data = await fetchBackendHealth(signal);
      setHealthState({ loading: false, data, error: null });
    } catch (err) {
      if (err.name === 'AbortError') return;
      setHealthState({
        loading: false,
        data: null,
        error: err.message || 'Backend unreachable',
      });
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    checkHealth(controller.signal);
    return () => controller.abort();
  }, [checkHealth]);

  const apiTone = healthState.loading
    ? 'neutral'
    : healthState.data
      ? 'ok'
      : 'error';
  const apiLabel = healthState.loading
    ? 'Checking API…'
    : healthState.data
      ? 'API Connected'
      : 'API Offline';

  const dbStatus = healthState.data?.database?.status || 'unknown';
  const dbTone =
    dbStatus === 'connected'
      ? 'ok'
      : dbStatus === 'not_configured' || dbStatus === 'drivers_missing'
        ? 'warn'
        : 'neutral';

  return (
    <div id="top" className="min-h-screen bg-slate-50 text-slate-900">
      <Navbar />

      {/* Hero */}
      <section className="topo-pattern relative overflow-hidden bg-alpine-950 text-white">
        <div className="mx-auto max-w-6xl px-6 py-20 lg:py-28">
          <div className="max-w-3xl">
            <div className="mb-6 inline-flex items-center gap-2 rounded-full bg-white/10 px-3.5 py-1.5 text-xs font-semibold tracking-wide text-teal-100 ring-1 ring-white/15">
              <GitBranch className="h-3.5 w-3.5 text-summit-100" />
              PHASE 1 &middot; APPLICATION &amp; DATA ENGINEERING FOUNDATION
            </div>

            <h1 className="font-display text-4xl font-extrabold leading-tight tracking-tight sm:text-5xl lg:text-6xl">
              Data-backed discovery for{' '}
              <span className="bg-gradient-to-r from-teal-200 to-summit-100 bg-clip-text text-transparent">
                Uttarakhand treks
              </span>
            </h1>

            <p className="mt-6 max-w-2xl text-base leading-relaxed text-slate-300 sm:text-lg">
              A geospatial intelligence platform uniting a Raw–Silver–Gold data
              engineering pipeline with a FastAPI + PostGIS backend and a React
              interface—built around verified source records with zero fabricated data.
            </p>

            <div className="mt-9 flex flex-wrap items-center gap-3.5">
              <a
                href="#architecture"
                className="inline-flex items-center gap-2 rounded-xl bg-summit-500 px-5 py-3 text-sm font-semibold text-white shadow-lg shadow-black/20 transition hover:bg-summit-600"
              >
                <Layers className="h-4 w-4" />
                Explore Architecture
              </a>
              <a
                href="#status"
                className="inline-flex items-center gap-2 rounded-xl bg-white/10 px-5 py-3 text-sm font-semibold text-white ring-1 ring-white/15 transition hover:bg-white/20"
              >
                <Activity className="h-4 w-4" />
                Check Backend Status
              </a>
            </div>
          </div>

          {/* Dataset Fact Strip */}
          <div
            id="dataset"
            className="mt-14 grid grid-cols-2 gap-4 rounded-2xl border border-white/10 bg-white/5 p-6 backdrop-blur-sm lg:grid-cols-4"
          >
            {DATASET_FACTS.map((item) => (
              <div key={item.label} className="space-y-1">
                <p className="font-display text-3xl font-extrabold text-white">
                  {item.value}
                </p>
                <p className="text-sm font-semibold text-teal-100">{item.label}</p>
                <p className="text-xs text-slate-300/80">{item.note}</p>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* Live System Status */}
      <section id="status" className="mx-auto max-w-6xl px-6 py-16">
        <div className="rounded-2xl border border-slate-200 bg-white p-6 shadow-sm sm:p-8">
          <div className="flex flex-col justify-between gap-4 border-b border-slate-100 pb-6 sm:flex-row sm:items-center">
            <div>
              <h2 className="font-display text-2xl font-bold text-slate-900">
                Foundation Status
              </h2>
              <p className="mt-1 text-sm text-slate-600">
                Live probe against FastAPI{' '}
                <code className="rounded bg-slate-100 px-1.5 py-0.5 font-mono text-xs text-slate-700">
                  GET /api/v1/health
                </code>
                . Frontend runs independently if the API is stopped.
              </p>
            </div>
            <div className="flex items-center gap-3">
              <StatusPill tone={apiTone} label={apiLabel} />
              <button
                type="button"
                onClick={() => checkHealth()}
                disabled={healthState.loading}
                className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-semibold text-slate-700 transition hover:bg-slate-50 disabled:opacity-50"
              >
                <RefreshCw
                  className={`h-3.5 w-3.5 ${healthState.loading ? 'animate-spin' : ''}`}
                />
                Refresh
              </button>
            </div>
          </div>

          <div className="mt-6 grid gap-4 sm:grid-cols-3">
            <div className="rounded-xl bg-slate-50 p-4 ring-1 ring-slate-100">
              <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wide text-slate-500">
                <Server className="h-4 w-4 text-alpine-700" />
                Backend API
              </div>
              <p className="mt-2 font-display text-base font-bold text-slate-900">
                {healthState.data
                  ? `${healthState.data.version} (${healthState.data.phase})`
                  : healthState.loading
                    ? 'Connecting…'
                    : 'Not reachable'}
              </p>
              <p className="mt-1 text-xs text-slate-600">
                {healthState.data
                  ? `Storage backend: ${healthState.data.storage_backend}`
                  : healthState.error || 'Start uvicorn on 127.0.0.1:8000'}
              </p>
            </div>

            <div className="rounded-xl bg-slate-50 p-4 ring-1 ring-slate-100">
              <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wide text-slate-500">
                <Database className="h-4 w-4 text-alpine-700" />
                PostgreSQL + PostGIS
              </div>
              <div className="mt-2">
                <StatusPill
                  tone={healthState.data ? dbTone : 'neutral'}
                  label={healthState.data ? dbStatus : 'awaiting API'}
                />
              </div>
              <p className="mt-2 text-xs text-slate-600">
                {healthState.data?.database?.detail ||
                  'Configured for SRID 4326 spatial geometry columns.'}
              </p>
            </div>

            <div className="rounded-xl bg-slate-50 p-4 ring-1 ring-slate-100">
              <div className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wide text-slate-500">
                <Map className="h-4 w-4 text-alpine-700" />
                Master Dataset (`Trek_100.csv`)
              </div>
              <p className="mt-2 font-display text-base font-bold text-slate-900">
                {healthState.data
                  ? healthState.data.raw_dataset_present
                    ? 'Present in Raw Layer'
                    : 'Missing from Raw Layer'
                  : '100 records · 16 columns'}
              </p>
              <p className="mt-1 font-mono text-[11px] text-slate-500">
                pipeline/data/raw/treks/Trek_100.csv
              </p>
            </div>
          </div>
        </div>
      </section>

      {/* Architecture Grid */}
      <section id="architecture" className="mx-auto max-w-6xl px-6 pb-16">
        <div className="mb-10 max-w-2xl">
          <h2 className="font-display text-3xl font-bold tracking-tight text-slate-900">
            Medallion &amp; Application Architecture
          </h2>
          <p className="mt-2 text-sm leading-relaxed text-slate-600 sm:text-base">
            Designed for clean local development today and straightforward promotion to
            AWS S3, Airflow, Databricks, and PostGIS in upcoming phases.
          </p>
        </div>

        <div className="grid gap-5 md:grid-cols-2 lg:grid-cols-3">
          {ARCHITECTURE_LAYERS.map((layer) => (
            <ArchitectureCard key={layer.title} {...layer} />
          ))}
        </div>
      </section>

      {/* Roadmap */}
      <section id="roadmap" className="border-t border-slate-200 bg-white">
        <div className="mx-auto max-w-6xl px-6 py-16">
          <div className="mb-10 max-w-2xl">
            <h2 className="font-display text-3xl font-bold tracking-tight text-slate-900">
              Development Roadmap
            </h2>
            <p className="mt-2 text-sm text-slate-600 sm:text-base">
              Phase 1 establishes the verified foundation without prematurely shipping
              ingestion jobs or fabricated trek listings.
            </p>
          </div>

          <div className="grid gap-5 md:grid-cols-2">
            {ROADMAP.map((item) => (
              <div
                key={item.phase}
                className="flex flex-col rounded-2xl border border-slate-200 bg-slate-50/70 p-6"
              >
                <div className="flex items-center justify-between">
                  <span className="font-mono text-xs font-semibold uppercase tracking-wider text-alpine-700">
                    {item.phase}
                  </span>
                  <StatusPill tone={item.tone} label={item.status} />
                </div>
                <h3 className="mt-3 font-display text-lg font-bold text-slate-900">
                  {item.title}
                </h3>
                <p className="mt-2 text-sm leading-relaxed text-slate-600">
                  {item.detail}
                </p>
              </div>
            ))}
          </div>
        </div>
      </section>

      <Footer />
    </div>
  );
}
