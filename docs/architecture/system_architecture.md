# System Architecture — Uttarakhand Trek Intelligence

Phase 3.5 consolidates the data engineering pipeline onto **ONE central Medallion Architecture** (`pipeline/data/{raw,silver,gold}/`) processed independently by PySpark, with centralized quality/execution reports in `pipeline/data_quality/reports/` and a zero-dependency shared schema contract (`pipeline/schemas/trek_contract.py`).

```mermaid
flowchart LR
    subgraph Sources["Raw Sources"]
        CSV["Trek_100.csv (immutable, 100 x 16)"]
        WX["Weather API snapshots (planned)"]
    end

    subgraph Storage["ONE Central Medallion (Local now / AWS S3 Phase 4)"]
        RAW["pipeline/data/raw/{treks,weather}/ (Bronze)"]
        SILVER["pipeline/data/silver/treks_silver.parquet/ (100 x 49)"]
        GOLD["pipeline/data/gold/*.parquet/ (4 datasets)"]
        REP["pipeline/data_quality/reports/ (centralized)"]
    end

    subgraph Engine["Processing & Planned Orchestration"]
        CONTRACT["pipeline/schemas/trek_contract.py (shared, stdlib-only)"]
        SPARK["PySpark Pipeline (pipeline/pyspark/)"]
        PANDAS["Pandas Reference (opt-in validation)"]
        AF["Apache Airflow DAGs (Phase 6, planned)"]
        DBX["Databricks Lakehouse SQL (Phase 5, planned)"]
    end

    subgraph Serving["Application Layer (Phase 1 Foundation)"]
        PG["PostgreSQL + PostGIS (Phase 8, planned)"]
        API["FastAPI Backend (backend/app/)"]
        UI["React + Vite + Tailwind (frontend/)"]
    end

    CSV --> RAW
    WX -.-> RAW
    CONTRACT -.-> SPARK
    CONTRACT -.-> PANDAS
    RAW --> SPARK --> SILVER --> GOLD
    SPARK --> REP
    PANDAS -. reference compare .-> REP
    AF -. orchestrates .-> SPARK
    GOLD -. sync/query .-> DBX
    GOLD -. load .-> PG --> API --> UI
```

## Key Design Decisions
- **Single Medallion Storage:** Only `pipeline/data/{raw,silver,gold}/` holds active Bronze/Silver/Gold datasets. Historical Phase 2 Pandas CSV baselines are archived separately under `pipeline/data/archive/phase2_pandas/`.
- **Independent PySpark Engine:** `python -m pipeline.pyspark.run_pyspark_pipeline` reads Raw Bronze directly in pure Spark SQL with zero runtime Pandas dependency.
- **Storage Abstraction:** `pipeline/config/storage_config.py` resolves `raw/`, `silver/`, `gold/`, and `reports/` paths for local disk today and AWS S3 in Phase 4.
- **Zero-Dependency Contract:** `pipeline/schemas/trek_contract.py` centralizes column contracts, bounds, missing tokens, month mapping, region rules, and pure-Python utilities without importing Pandas or PySpark.
- **Windows Dev Support:** `pipeline/pyspark/winfs/` provides a local adapter only on Windows hosts lacking `HADOOP_HOME/winutils.exe`. Linux, macOS, and Databricks use Spark's default filesystem.
