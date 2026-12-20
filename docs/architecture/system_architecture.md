# System Architecture — Uttarakhand Trek Intelligence

Phase 1 establishes both the **data engineering foundation** and the **application foundation** so backend, frontend, and pipeline layers evolve independently without blocking each other.

```mermaid
flowchart LR
    subgraph Sources["Raw Sources"]
        CSV["Trek_100.csv (immutable, 100 rows x 16 cols)"]
        WX["Weather API snapshots (future)"]
    end

    subgraph Storage["Medallion Storage (Local now / AWS S3 future)"]
        RAW["pipeline/data/raw/{treks,weather}/"]
        SILVER["pipeline/data/silver/ (typed + DQ flags)"]
        GOLD["pipeline/data/gold/ (analytics + discovery)"]
    end

    subgraph Processing["Processing & Orchestration"]
        ING["Python / Pandas Ingestion & DQ (Phase 2)"]
        SPARK["PySpark Transformations (Phase 2)"]
        AF["Apache Airflow DAGs (future)"]
        DBX["Databricks Lakehouse SQL (future)"]
    end

    subgraph Serving["Application Layer"]
        PG["PostgreSQL + PostGIS (SRID 4326)"]
        API["FastAPI Backend (backend/app/)"]
        UI["React + Vite + Tailwind (frontend/)"]
    end

    CSV --> RAW
    WX --> RAW
    RAW --> ING --> SILVER --> SPARK --> GOLD
    AF -. orchestrates .-> ING
    AF -. orchestrates .-> SPARK
    GOLD -. sync/query .-> DBX
    GOLD --> PG --> API --> UI
```

## Key Design Decisions
- **Immutable Raw layer:** `pipeline/data/raw/treks/Trek_100.csv` is treated as the single source of truth; missing values remain `needs_verification` in Raw and become typed `null` with explicit quality flags in Silver.
- **Storage abstraction:** `pipeline/config/storage_config.py` switches seamlessly between `local` and `s3` via `STORAGE_BACKEND`.
- **Independent apps:** `backend/` (FastAPI, port `8000`) and `frontend/` (React/Vite/Tailwind, port `5173`) run independently; the frontend probes `GET /api/v1/health` and degrades gracefully if the backend is offline.
- **PostGIS readiness:** SQLAlchemy + GeoAlchemy2 settings are structured in `backend/app/database/` without requiring a live PostgreSQL instance during Phase 1.
