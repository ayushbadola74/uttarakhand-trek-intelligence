# AWS S3 Integration (Planned)

This directory is reserved for the future AWS S3 storage adapter that mirrors the local Medallion layout:

```text
s3://<AWS_S3_BUCKET>/
├── raw/
│   ├── treks/Trek_100.csv        # Immutable source of truth
│   └── weather/                  # Raw weather API snapshots
├── silver/                       # Typed, validated Parquet datasets
└── gold/                         # Analytics- & API-ready curated datasets
```

## Design Rules
- No AWS credentials are assumed or required during local Phase 1/2 development (`STORAGE_BACKEND=local`).
- When moving to AWS (`STORAGE_BACKEND=s3`), configure `AWS_S3_BUCKET` and `AWS_REGION` and authenticate via IAM roles, AWS SSO, or a named AWS CLI profile—never hardcode access keys in code or `.env`.
- Storage paths are resolved through [`pipeline/config/storage_config.py`](../../config/storage_config.py).
