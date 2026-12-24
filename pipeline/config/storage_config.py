"""Centralized storage configuration for local and AWS S3 Medallion layers."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


def _normalize_prefix(value: str) -> str:
    """Normalize an S3 prefix by stripping leading/trailing slashes."""
    return str(value).strip().strip("/")


def _env_first(*names: str, default: str = "") -> str:
    """Return the first non-empty environment variable among ``names``."""
    for name in names:
        val = os.getenv(name)
        if val is not None and val.strip() != "":
            return val.strip()
    return default


@dataclass(frozen=True)
class StorageConfig:
    """Resolves Raw, Silver, Gold, and Reports locations for local disk or AWS S3.

    Local mode (``backend == "local"``) is the default and requires no AWS credentials.
    No bucket name or AWS region is invented when unset.
    """

    backend: str
    local_root: Path
    raw_trek_csv: str
    s3_bucket: str
    s3_region: str
    raw_prefix: str
    silver_prefix: str
    gold_prefix: str
    reports_root: Path = PROJECT_ROOT / "pipeline" / "data_quality" / "reports"
    reports_prefix: str = "reports"

    def _local_uri(self, relative: str) -> str:
        return str((self.local_root / relative).resolve())

    def s3_key(self, prefix: str, relative: str = "") -> str:
        """Build a normalized S3 object key without leading or duplicate slashes."""
        clean_prefix = _normalize_prefix(prefix)
        clean_rel = relative.strip().lstrip("/")
        if clean_prefix and clean_rel:
            return f"{clean_prefix}/{clean_rel}"
        return clean_prefix or clean_rel

    def _s3_uri(self, prefix: str, relative: str = "") -> str:
        if not self.s3_bucket:
            raise ValueError(
                "S3_BUCKET_NAME (or AWS_S3_BUCKET) must be configured when STORAGE_BACKEND='s3'."
            )
        key = self.s3_key(prefix, relative)
        return f"s3://{self.s3_bucket}/{key}" if key else f"s3://{self.s3_bucket}"

    @property
    def raw_trek_csv_path(self) -> Path:
        """Resolve local Path to the immutable Bronze Trek_100.csv source file."""
        raw_path = Path(self.raw_trek_csv)
        if not raw_path.is_absolute():
            raw_path = PROJECT_ROOT / raw_path
        return raw_path.resolve()

    @property
    def raw_trek_csv_s3_key(self) -> str:
        """Object key for the immutable Raw Trek CSV under the raw prefix."""
        return self.s3_key(self.raw_prefix, f"treks/{Path(self.raw_trek_csv).name}")

    @property
    def raw_trek_csv_uri(self) -> str:
        """Resolve Raw Trek CSV URI for either local disk or AWS S3."""
        if self.backend == "s3":
            return self._s3_uri(self.raw_prefix, f"treks/{Path(self.raw_trek_csv).name}")
        return str(self.raw_trek_csv_path)

    @property
    def raw_treks_uri(self) -> str:
        if self.backend == "s3":
            return self._s3_uri(self.raw_prefix, "treks")
        return self._local_uri("raw/treks")

    @property
    def raw_weather_uri(self) -> str:
        if self.backend == "s3":
            return self._s3_uri(self.raw_prefix, "weather")
        return self._local_uri("raw/weather")

    @property
    def silver_uri(self) -> str:
        if self.backend == "s3":
            return self._s3_uri(self.silver_prefix)
        return self._local_uri("silver")

    @property
    def gold_uri(self) -> str:
        if self.backend == "s3":
            return self._s3_uri(self.gold_prefix)
        return self._local_uri("gold")

    @property
    def reports_uri(self) -> str:
        """Centralized data-quality & pipeline execution reports location."""
        if self.backend == "s3":
            return self._s3_uri(self.reports_prefix)
        return str(self.reports_root.resolve())

    @property
    def phase2_archive_dir(self) -> Path:
        """Local archive directory holding historical Phase 2 Pandas CSV outputs."""
        return (self.local_root / "archive" / "phase2_pandas").resolve()


def load_storage_config() -> StorageConfig:
    """Build a :class:`StorageConfig` from environment variables.

    Supports both ``S3_BUCKET_NAME`` / ``S3_*_PREFIX`` and backward-compatible
    ``AWS_S3_BUCKET`` / ``AWS_S3_*_PREFIX`` variable names.
    """
    backend = os.getenv("STORAGE_BACKEND", "local").strip().lower()
    if backend not in {"local", "s3"}:
        raise ValueError(f"Unsupported STORAGE_BACKEND: {backend!r}. Use 'local' or 's3'.")

    local_root_env = os.getenv("LOCAL_DATA_ROOT", "pipeline/data")
    local_root = Path(local_root_env)
    if not local_root.is_absolute():
        local_root = PROJECT_ROOT / local_root

    reports_root_env = os.getenv("PIPELINE_REPORTS_DIR", "pipeline/data_quality/reports")
    reports_root = Path(reports_root_env)
    if not reports_root.is_absolute():
        reports_root = PROJECT_ROOT / reports_root

    return StorageConfig(
        backend=backend,
        local_root=local_root,
        raw_trek_csv=os.getenv("RAW_TREK_DATASET_PATH", "pipeline/data/raw/treks/Trek_100.csv"),
        s3_bucket=_env_first("S3_BUCKET_NAME", "AWS_S3_BUCKET", default=""),
        s3_region=_env_first("AWS_REGION", "AWS_DEFAULT_REGION", default=""),
        raw_prefix=_normalize_prefix(_env_first("S3_RAW_PREFIX", "AWS_S3_RAW_PREFIX", default="raw")),
        silver_prefix=_normalize_prefix(
            _env_first("S3_SILVER_PREFIX", "AWS_S3_SILVER_PREFIX", default="silver")
        ),
        gold_prefix=_normalize_prefix(_env_first("S3_GOLD_PREFIX", "AWS_S3_GOLD_PREFIX", default="gold")),
        reports_root=reports_root,
        reports_prefix=_normalize_prefix(
            _env_first("S3_REPORTS_PREFIX", "AWS_S3_REPORTS_PREFIX", default="reports")
        ),
    )
