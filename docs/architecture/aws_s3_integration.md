# AWS S3 Integration — Uttarakhand Trek Intelligence (Phase 4)

## 1. Architecture Overview

Phase 4 integrates AWS S3 with the **single central Medallion Architecture** established in Phase 3.5 using a reusable `boto3` storage adapter (`pipeline/storage/s3_storage.py`) and a controlled sync CLI (`pipeline/storage/s3_sync.py`).

Local mode (`STORAGE_BACKEND=local`) remains the default and requires **no AWS account or credentials**.

### Why `boto3` Sync Instead of Direct Spark `s3a://`?
Inspected environment: **PySpark 4.2.0** bundles `hadoop-client-api-3.5.0.jar` and `hadoop-client-runtime-3.5.0.jar` with **no `hadoop-aws` or AWS SDK v2 JARs**. Additionally, this Windows environment has no `HADOOP_HOME`/`winutils.exe`. Using a controlled `boto3` adapter:
- Keeps the verified local PySpark pipeline unchanged.
- Preserves Parquet directory structures, part files, and `_SUCCESS` markers (skipping local `.crc` files).
- Verifies SHA-256 checksums on every upload and download.
- Avoids downloading hundreds of MB of version-sensitive external S3A JARs on Windows.
- Prepares cleanly for Phase 5 Databricks, which provides native S3/Unity Catalog connectors.

---

## 2. S3 Prefix Structure (Mirrors Local Medallion)

```text
s3://<S3_BUCKET_NAME>/
├── raw/
│   ├── treks/
│   │   └── Trek_100.csv                    # Immutable Bronze source
│   └── weather/                            # Planned weather snapshots
├── silver/
│   └── treks_silver.parquet/               # Part files + _SUCCESS (no .crc)
├── gold/
│   ├── trek_summary.parquet/
│   ├── difficulty_analytics.parquet/
│   ├── season_analytics.parquet/
│   └── region_analytics.parquet/
└── reports/                                # Centralized JSON/CSV DQ reports
```

Archived Phase 2 CSV baselines (`pipeline/data/archive/`) are **never uploaded** to S3.

---

## 3. Environment Variables

Configure via local `.env` (never committed) or shell variables. See `.env.example`:

| Variable | Default | Purpose |
|---|---|---|
| `STORAGE_BACKEND` | `local` | `local` or `s3` |
| `AWS_REGION` | *(empty)* | Your chosen AWS region (e.g., `ap-south-1`) |
| `AWS_PROFILE` | *(empty)* | Optional named AWS CLI profile |
| `S3_BUCKET_NAME` | *(empty)* | Your S3 bucket name (`AWS_S3_BUCKET` also supported as fallback) |
| `S3_RAW_PREFIX` | `raw` | Bronze prefix (`AWS_S3_RAW_PREFIX` fallback) |
| `S3_SILVER_PREFIX` | `silver` | Silver prefix (`AWS_S3_SILVER_PREFIX` fallback) |
| `S3_GOLD_PREFIX` | `gold` | Gold prefix (`AWS_S3_GOLD_PREFIX` fallback) |
| `S3_REPORTS_PREFIX` | `reports` | Reports prefix (`AWS_S3_REPORTS_PREFIX` fallback) |

---

## 4. AWS Authentication (Recommended Setup)

Use standard AWS SDK credential chains — **never hardcode keys in code or `.env`**:

```powershell
# Option A: Named AWS CLI profile (recommended for local dev)
aws configure --profile uti-dev
$env:AWS_PROFILE = "uti-dev"

# Option B: AWS SSO (IAM Identity Center)
aws sso login --profile uti-dev
```

*(On AWS/EC2/Airflow/Databricks in later phases, use IAM roles instead of static keys.)*

---

## 5. Local Execution (Default — No AWS Required)

```powershell
# Run consolidated PySpark Bronze -> Silver -> Gold pipeline locally
.\.venv\Scripts\python.exe -m pipeline.pyspark.run_pyspark_pipeline

# Include row-by-row reconciliation vs archived Phase 2 Pandas baseline
.\.venv\Scripts\python.exe -m pipeline.pyspark.run_pyspark_pipeline --compare-pandas

# Run full automated test suite (includes mocked S3 tests)
.\.venv\Scripts\python.exe -m pytest pipeline/tests -v
```

---

## 6. S3 Upload Workflow (PowerShell)

**Step 1 — Preview exact upload plan (default `--dry-run`, zero AWS calls):**
```powershell
.\.venv\Scripts\python.exe -m pipeline.storage.s3_sync --layer all --dry-run
```

**Step 2 — Configure bucket & region, then upload explicitly when approved:**
```powershell
$env:S3_BUCKET_NAME = "<your-bucket-name>"
$env:AWS_REGION = "<your-region>"

# Upload Raw Bronze CSV with full byte-stream SHA-256 verification
.\.venv\Scripts\python.exe -m pipeline.storage.s3_sync --layer raw --execute --verify

# Upload Silver, Gold, and Reports layers
.\.venv\Scripts\python.exe -m pipeline.storage.s3_sync --layer all --execute --verify
```

Overwrite protection is **ON by default** — existing S3 objects raise `S3ObjectExistsError` unless `--overwrite` is explicitly passed.

---

## 7. Download & Verification Workflow (Python)

```python
from pathlib import Path
from pipeline.config.storage_config import load_storage_config
from pipeline.storage import S3StorageAdapter

cfg = load_storage_config()
s3 = S3StorageAdapter.from_config(cfg)

s3.check_bucket_accessible()
s3.download_file(
    key=cfg.raw_trek_csv_s3_key,
    local_path=Path("tmp_Trek_100.csv"),
    verify_sha256=True,
)
s3.download_directory("silver/treks_silver.parquet", Path("tmp_silver.parquet"))
```

---

## 8. Data Integrity & Security Guarantees

- **SHA-256 metadata:** Every uploaded object stores uppercase hex `sha256` in `x-amz-meta-sha256`; verified via `HeadObject` metadata + size (and full streamed `GetObject` when `--verify` is passed).
- **Encryption:** Default **SSE-S3 (`AES256`)** is set on every `put_object` call (**no paid KMS**).
- **No deletion / no bucket creation:** `S3StorageAdapter` intentionally exposes **zero** delete or bucket-creation methods.
- **Sensitive-file blocking:** Adapter refuses to upload `.env*`, `aws_credentials*`, `*.pem`, `*.key`, or anything inside `archive/`.
- **Bucket hardening checklist (manual AWS Console setup):**
  - Keep **Block all public access = ON**.
  - Keep **Default encryption = SSE-S3**.
  - Leave **Versioning = Disabled**, **Replication = Disabled**, and **Object Lock = Disabled** to minimize cost.

---

## 9. Cost Considerations

Current local footprint to sync (18 files excluding `archive/` and `.crc`): **`109,595 bytes` (~107 KB)**.
- Fits trivially inside AWS S3 Free Tier (5 GB storage, 20,000 GET, 2,000 PUT/month).
- Estimated ongoing S3-only cost: **\$0.00/month** on Free Tier (`< \$0.001/month` outside Free Tier).
- Zero billable non-S3 services (no EC2, NAT, RDS, Glue, EMR, KMS, or Databricks cloud resources).

---

## 10. Troubleshooting

| Error | Cause & Fix |
|---|---|
| `S3ConfigurationError: S3 bucket name is required` | Set `S3_BUCKET_NAME` in `.env` or PowerShell before running `--execute`. |
| `S3AuthenticationError: AWS credentials missing` | Run `aws configure --profile <name>` and set `$env:AWS_PROFILE`. |
| `S3AuthenticationError: permission denied (403)` | Ensure your IAM identity has `s3:ListBucket`, `s3:HeadBucket`, `s3:GetObject`, and `s3:PutObject` on the bucket/prefixes. |
| `S3ObjectExistsError` | Object already exists; pass `--overwrite` only if you intend to replace it. |
| `S3IntegrityError` | SHA-256 mismatch between local file and S3 object; re-check upload/network and avoid concurrent overwrites. |
| `S3NetworkError` | Check internet connectivity, proxy settings, or `AWS_REGION`. |
