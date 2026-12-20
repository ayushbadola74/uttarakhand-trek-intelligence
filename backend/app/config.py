"""Application configuration loaded from environment variables and `.env`."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings for the FastAPI backend."""

    app_name: str
    app_version: str
    app_env: str
    api_host: str
    api_port: int
    cors_origins: tuple[str, ...]
    storage_backend: str
    raw_trek_csv_path: Path
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    database_url: str

    @property
    def is_database_configured(self) -> bool:
        """True only when an explicit DATABASE_URL or non-placeholder password is set."""
        if self.database_url:
            return True
        return bool(
            self.postgres_host
            and self.postgres_db
            and self.postgres_user
            and self.postgres_password
            and self.postgres_password != "change_me_locally"
        )

    @property
    def resolved_database_url(self) -> str:
        """Return SQLAlchemy connection URL for PostgreSQL + PostGIS."""
        if self.database_url:
            return self.database_url
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def _parse_origins(raw: str) -> tuple[str, ...]:
    origins = [item.strip() for item in raw.split(",") if item.strip()]
    return tuple(origins) or ("http://localhost:5173", "http://127.0.0.1:5173")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load and cache backend settings."""
    csv_env = os.getenv("RAW_TREK_DATASET_PATH", "pipeline/data/raw/treks/Trek_100.csv")
    csv_path = Path(csv_env)
    if not csv_path.is_absolute():
        csv_path = PROJECT_ROOT / csv_path

    return Settings(
        app_name=os.getenv("APP_NAME", "Uttarakhand Trek Intelligence API"),
        app_version=os.getenv("APP_VERSION", "0.1.0"),
        app_env=os.getenv("APP_ENV", "development"),
        api_host=os.getenv("API_HOST", "127.0.0.1"),
        api_port=int(os.getenv("API_PORT", "8000")),
        cors_origins=_parse_origins(
            os.getenv("CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")
        ),
        storage_backend=os.getenv("STORAGE_BACKEND", "local").strip().lower(),
        raw_trek_csv_path=csv_path,
        postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_db=os.getenv("POSTGRES_DB", "uttarakhand_treks"),
        postgres_user=os.getenv("POSTGRES_USER", "trek_admin"),
        postgres_password=os.getenv("POSTGRES_PASSWORD", ""),
        database_url=os.getenv("DATABASE_URL", "").strip(),
    )
