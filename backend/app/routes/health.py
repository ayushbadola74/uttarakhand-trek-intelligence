"""Health-check API routes."""

from __future__ import annotations

from fastapi import APIRouter

from app.models.health import HealthResponse
from app.services.health_service import build_health_status

router = APIRouter(tags=["Health"])


@router.get("/health", response_model=HealthResponse, summary="Service health check")
def get_health() -> HealthResponse:
    """Return service status, Raw dataset presence, and PostGIS readiness."""
    return build_health_status()
