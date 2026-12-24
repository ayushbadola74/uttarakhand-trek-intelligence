"""Centralized storage configuration for local and future AWS S3 layers."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class StorageConfig:
    """Resolves Raw, Silver, and Gold URIs for either local disk or AWS S3.

    No AWS credentials are required when ``backend == "local"``.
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

    def _s3_uri(self, prefix: str, relative: str = "") -> str:
        if not self.s3_bucket:
            raise ValueError(
                "AWS_S3_BUCKET must be configured when STORAGE_BACKEND='s3'."
            )
        suffix = f"/{relative.lstrip('/')}" if relative else ""
        return f"s3://{self.s3_bucket}/{prefix.strip('/')}{suffix}"

    @property
    def raw_trek_csv_path(self) -> Path:
        """Resolve local Path to the immutable Bronze Trek_100.csv source file."""
        raw_path = Path(self.raw_trek_csv)
        if not raw_path.is_absolute():
            raw_path = PROJECT_ROOT / raw_path
        return raw_path.resolve()

    @property
    def raw_trek_csv_uri(self) -> str:
        """Resolve Raw Trek CSV URI for either local disk or AWS S3."""
        if self.backend == "s3":
            file_name = Path(self.raw_trek_csv).name
            return self._s3_uri(self.raw_prefix, f"treks/{file_name}")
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
    """Build a :class:`StorageConfig` from environment variables."""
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
        s3_bucket=os.getenv("AWS_S3_BUCKET", "").strip(),
        s3_region=os.getenv("AWS_REGION", "ap-south-1").strip(),
        raw_prefix=os.getenv("AWS_S3_RAW_PREFIX", "raw"),
        silver_prefix=os.getenv("AWS_S3_SILVER_PREFIX", "silver"),
        gold_prefix=os.getenv("AWS_S3_GOLD_PREFIX", "gold"),
        reports_root=reports_root,
        reports_prefix=os.getenv("AWS_S3_REPORTS_PREFIX", "reports"),
    )
