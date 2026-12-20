# Uttarakhand Trek Intelligence

Data engineering and geospatial discovery platform for Uttarakhand trekking routes, built around the immutable master dataset [`pipeline/data/raw/treks/Trek_100.csv`](pipeline/data/raw/treks/Trek_100.csv) (100 records, 16 columns).

> **Current Status:** **Phase 1 — Foundation**  
> Backend foundation (FastAPI + PostGIS-ready config), frontend foundation (React + Vite + Tailwind CSS), Medallion storage layout (`raw/ → silver/ → gold/`), schema documentation, and cloud/orchestration directory stubs are ready. Full ingestion, PySpark Silver/Gold transformations, Airflow DAGs, and Databricks jobs are scheduled for Phase 2+.

---

## Project Structure

```text
uttarakhand-trek-intelligence/
├── backend/                     # FastAPI application (runs independently)
│   ├── app/
│   │   ├── config.py            # Env & PostGIS settings loader
│   │   ├── main.py              # FastAPI app entry point
│   │   ├── database/            # Lazy SQLAlchemy + PostGIS (SRID 4326) config
│   │   ├── models/              # Health & Trek schema contracts
│   │   ├── routes/              # /health, /api/v1/health, /api/v1/treks/status
│   │   └── services/            # Health check service logic
│   └── requirements.txt
├── frontend/                    # React + Vite + Tailwind CSS (runs independently)
│   └── src/
│       ├── components/          # Reusable UI components
│       ├── maps/                # Reserved for PostGIS-backed route maps
│       ├── pages/               # LandingPage
│       └── services/            # API health client
├── pipeline/
│   ├── data/
│   │   ├── raw/treks/           # Immutable source: Trek_100.csv
│   │   ├── raw/weather/         # Future raw weather snapshots
│   │   ├── silver/              # Future typed/validated Parquet datasets
│   │   └── gold/                # Future analytics & discovery datasets
│   ├── config/                  # Local / AWS S3 storage path abstraction
│   ├── cloud/s3/                # Future AWS S3 adapter
│   ├── schemas/                 # Trek_100.csv Raw schema & DQ contract
│   ├── data_quality/            # Expectations & future generated reports
│   ├── ingestion/               # Phase 2 Python/Pandas ingestion
│   ├── pyspark/                 # Phase 2 PySpark Silver/Gold jobs
│   ├── airflow/                 # Future Airflow DAGs (not installed in Phase 1)
│   ├── databricks/              # Future Databricks SQL/notebooks
│   └── tests/                   # Automated pytest suites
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
Copy `.env.example` to `.env` if you want custom ports, CORS origins, or database settings (no credentials are required for Phase 1).

### 2. Backend (FastAPI — Port `8000`)
```powershell
cd backend
python -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```
- Health Check: `http://127.0.0.1:8000/api/v1/health` (also `http://127.0.0.1:8000/health`)
- API Docs (Swagger): `http://127.0.0.1:8000/docs`
- Backend smoke tests (from project root):
  ```powershell
  python -m pytest pipeline/tests/backend/test_health.py
  ```

### 3. Frontend (React + Vite + Tailwind — Port `5173`)
```powershell
cd frontend
npm install
npm run dev
```
- Landing Page: `http://127.0.0.1:5173`
- Production build: `npm run build`

The Vite dev server proxies `/api` and `/health` to `http://127.0.0.1:8000`. If the backend is offline, the landing page still loads and honestly reports **API Offline**.

---

## Documentation
- [System Architecture](docs/architecture/system_architecture.md)
- [PostGIS Schema Plan](docs/database/postgis_schema_plan.md)
- [`Trek_100.csv` Raw Schema & Quality Contract](pipeline/schemas/trek_100_raw_schema.md)
- [AWS S3 Integration Notes](pipeline/cloud/s3/README.md)
- [Airflow Readiness](pipeline/airflow/README.md) · [Databricks Readiness](pipeline/databricks/README.md)
