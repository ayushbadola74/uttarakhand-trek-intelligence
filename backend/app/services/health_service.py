"""Health check business logic."""

from __future__ import annotations

import time
from datetime import datetime, timezone

from app.config import get_settings
from app.database.session import check_database_status
from app.models.health import HealthResponse

_STARTED_AT = time.monotonic()


def build_health_status() -> HealthResponse:
    """Assemble live backend health metadata without failing on unconfigured DB."""
    settings = get_settings()
    return HealthResponse(
        status="ok",
        service=settings.app_name,
        version=settings.app_version,
        environment=settings.app_env,
        phase="phase-1-foundation",
        timestamp_utc=datetime.now(timezone.utc).isoformat(),
        uptime_seconds=round(max(time.monotonic() - _STARTED_AT, 0.0), 3),
        storage_backend=settings.storage_backend,
        raw_dataset_present=settings.raw_trek_csv_path.is_file(),
        database=check_database_status(),
    )
