# Uttarakhand Trek Intelligence

Data engineering and geospatial discovery platform for Uttarakhand trekking routes, built around the immutable master dataset [`pipeline/data/raw/treks/Trek_100.csv`](pipeline/data/raw/treks/Trek_100.csv) (100 records, 16 columns).

> **Current Status:** **Phase 4 — AWS S3 Adapter & Sync Implemented Locally (Zero Cloud Writes Yet)**  
> One central Medallion layout (`pipeline/data/{raw,silver,gold}/`) powered independently by **PySpark** reading Raw Bronze directly into typed Snappy Parquet, with centralized reporting in `pipeline/data_quality/reports/`, a zero-dependency shared schema contract (`pipeline/schemas/trek_contract.py`), and a reusable `boto3` S3 adapter/sync CLI (`pipeline/storage/`, mock-tested locally — no bucket created or uploaded yet). Databricks, Airflow, PostGIS loading, interactive maps, and AI safety prediction remain planned for Phases 5–10.

---

## Project Structure

```text
uttarakhand-trek-intelligence/
├── backend/                     # FastAPI application (Phase 1 foundation, runs independently)
│   ├── app/
│   │   ├── config.py            # Env & PostGIS settings loader
│   │   ├── main.py              # FastAPI app entry point
│   │   ├── database/            # Lazy SQLAlchemy + PostGIS (SRID 4326) config
│   │   ├── models/              # Health & Trek schema contracts
│   │   ├── routes/              # /health, /api/v1/health, /api/v1/treks/status
│   │   └── services/            # Health check service logic
│   └── requirements.txt
├── frontend/                    # React + Vite + Tailwind CSS (Phase 1 foundation)
│   └── src/
│       ├── components/          # Reusable UI components
│       ├── maps/                # Reserved for PostGIS-backed route maps
│       ├── pages/               # LandingPage
│       └── services/            # API health client
├── pipeline/
│   ├── data/                    # ONE Central Medallion Architecture
│   │   ├── raw/treks/           # Bronze (immutable): Trek_100.csv
│   │   ├── raw/weather/         # Planned raw weather snapshots
│   │   ├── silver/              # Silver (canonical): treks_silver.parquet/ (100 x 49)
│   │   ├── gold/                # Gold (canonical): summary/difficulty/season/region Parquet
│   │   └── archive/             # Archived Phase 2 Pandas CSV baseline
│   ├── config/                  # Local / AWS S3 storage path abstraction
│   ├── storage/                 # Phase 4 boto3 S3 adapter & dry-run sync CLI
│   ├── cloud/s3/                # S3 integration pointer docs
│   ├── schemas/                 # trek_100_raw_schema.md + shared trek_contract.py
│   ├── data_quality/            # Validation, duplicate detection & centralized reports/
│   ├── ingestion/               # Phase 2 Pandas reference ingestion
│   ├── transformations/         # Phase 2 Pandas reference normalizers/builders
│   ├── pyspark/                 # Production PySpark Bronze -> Silver -> Gold engine
│   ├── airflow/                 # Planned Airflow DAGs (Phase 6, not installed)
│   ├── databricks/              # Planned Databricks SQL/notebooks (Phase 5)
│   └── tests/                   # Automated pytest suites (data, Spark, backend, S3 mocks)
├── docs/
│   ├── architecture/            # System architecture diagram
│   └── database/                # PostGIS schema plan
├── docker-compose.yml           # Optional local PostGIS container template
├── .env.example                 # Placeholder env vars (no real credentials)
└── requirements.txt             # Root data engineering dependencies
```

---

## Setup & Running Independently

### 1. Environment Variables
Copy `.env.example` to `.env` if you want custom ports, CORS origins, or database settings (no cloud credentials are required for local execution).

### 2. Consolidated PySpark Pipeline (Recommended)
Run from the project root using `.venv`:
```powershell
# Process Raw Bronze CSV -> Silver & Gold Parquet + centralized reports
.\.venv\Scripts\python.exe -m pipeline.pyspark.run_pyspark_pipeline

# Include row-by-row reconciliation vs archived Phase 2 Pandas baseline
.\.venv\Scripts\python.exe -m pipeline.pyspark.run_pyspark_pipeline --compare-pandas

# Run full automated test suite (Phases 1, 2, 3.5, and mocked Phase 4 S3)
.\.venv\Scripts\python.exe -m pytest pipeline/tests -v

# Preview AWS S3 upload plan (default --dry-run, zero AWS calls)
.\.venv\Scripts\python.exe -m pipeline.storage.s3_sync --layer all --dry-run
```

### 3. Backend (FastAPI — Port `8000`)
```powershell
cd backend
..\.venv\Scripts\python.exe -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```
- Health Check: `http://127.0.0.1:8000/api/v1/health` (also `http://127.0.0.1:8000/health`)
- API Docs (Swagger): `http://127.0.0.1:8000/docs`

### 4. Frontend (React + Vite + Tailwind — Port `5173`)
```powershell
cd frontend
npm install
npm run dev
```
- Landing Page: `http://127.0.0.1:5173`
- Production build: `npm run build`

---

## Documentation
- [System Architecture](docs/architecture/system_architecture.md)
- [AWS S3 Integration Guide](docs/architecture/aws_s3_integration.md)
- [PostGIS Schema Plan](docs/database/postgis_schema_plan.md)
- [`Trek_100.csv` Raw Schema & Quality Contract](pipeline/schemas/trek_100_raw_schema.md)
- [AWS S3 Integration Notes](pipeline/cloud/s3/README.md)
- [Airflow Readiness](pipeline/airflow/README.md) · [Databricks Readiness](pipeline/databricks/README.md)
