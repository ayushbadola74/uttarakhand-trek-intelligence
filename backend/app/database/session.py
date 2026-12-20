"""PostgreSQL + PostGIS database configuration and lazy session management."""

from __future__ import annotations

import importlib.util
from typing import Any, Dict

from app.config import get_settings

# Prepared constants for PostGIS geospatial columns (WGS 84)
DEFAULT_SRID = 4326


def is_sqlalchemy_installed() -> bool:
    return importlib.util.find_spec("sqlalchemy") is not None


def is_postgis_stack_installed() -> dict[str, bool]:
    """Report installation status of optional PostgreSQL/PostGIS Python drivers."""
    return {
        "sqlalchemy": is_sqlalchemy_installed(),
        "psycopg2": importlib.util.find_spec("psycopg2") is not None,
        "geoalchemy2": importlib.util.find_spec("geoalchemy2") is not None,
    }


def get_engine() -> Any:
    """Create a lazy SQLAlchemy engine for PostgreSQL + PostGIS.

    Raises RuntimeError cleanly when database config or drivers are not ready.
    """
    settings = get_settings()
    if not settings.is_database_configured:
        raise RuntimeError(
            "PostgreSQL/PostGIS is not configured. Set DATABASE_URL or POSTGRES_* in `.env`."
        )
    if not is_sqlalchemy_installed():
        raise RuntimeError(
            "SQLAlchemy is not installed. Run `pip install -r backend/requirements.txt`."
        )

    from sqlalchemy import create_engine

    return create_engine(settings.resolved_database_url, pool_pre_ping=True, future=True)


def check_database_status() -> Dict[str, Any]:
    """Return an honest, non-crashing PostGIS readiness summary."""
    settings = get_settings()
    drivers = is_postgis_stack_installed()

    if not settings.is_database_configured:
        return {
            "status": "not_configured",
            "dialect": "postgresql+postgis",
            "srid": DEFAULT_SRID,
            "drivers": drivers,
            "detail": "DATABASE_URL / POSTGRES_PASSWORD not configured yet (Phase 1 foundation).",
        }

    if not all(drivers.values()):
        missing = [name for name, ok in drivers.items() if not ok]
        return {
            "status": "drivers_missing",
            "dialect": "postgresql+postgis",
            "srid": DEFAULT_SRID,
            "drivers": drivers,
            "detail": f"Missing Python packages: {', '.join(missing)}",
        }

    try:
        from sqlalchemy import text

        engine = get_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            postgis_ver = conn.execute(text("SELECT PostGIS_Version()")).scalar()
        engine.dispose()
        return {
            "status": "connected",
            "dialect": "postgresql+postgis",
            "srid": DEFAULT_SRID,
            "postgis_version": postgis_ver,
            "drivers": drivers,
            "detail": "Connected to PostgreSQL + PostGIS.",
        }
    except Exception as exc:
        return {
            "status": "unreachable",
            "dialect": "postgresql+postgis",
            "srid": DEFAULT_SRID,
            "drivers": drivers,
            "detail": f"Database check failed: {type(exc).__name__}",
        }
