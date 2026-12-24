# AWS S3 Integration Notes

The reusable `boto3`-based S3 storage adapter and controlled sync CLI are implemented in:

- [`pipeline/storage/s3_storage.py`](../../storage/s3_storage.py) — `S3StorageAdapter` (SSE-S3 encryption, SHA-256 verification, overwrite guard, no delete/create methods).
- [`pipeline/storage/s3_sync.py`](../../storage/s3_sync.py) — CLI (`--dry-run` default, `--execute` opt-in).
- [`pipeline/config/storage_config.py`](../../config/storage_config.py) — central `local` / `s3` path & prefix resolver.

Full setup, security, cost-control, and PowerShell instructions:
[`docs/architecture/aws_s3_integration.md`](../../../docs/architecture/aws_s3_integration.md).
