"""Pydantic schemas for backend health and readiness endpoints."""

from __future__ import annotations

from typing import Any, Dict

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    """Response payload for `GET /health` and `GET /api/v1/health`."""

    status: str = Field(..., examples=["ok"])
    service: str
    version: str
    environment: str
    phase: str
    timestamp_utc: str
    uptime_seconds: float
    storage_backend: str
    raw_dataset_present: bool
    database: Dict[str, Any]
