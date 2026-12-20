"""Placeholder trek routes for Phase 1 foundation (no fabricated data)."""

from __future__ import annotations

from fastapi import APIRouter

router = APIRouter(prefix="/treks", tags=["Treks (Planned)"])


@router.get("/status", summary="Trek API phase status")
def get_treks_status() -> dict[str, object]:
    """Report current implementation phase for trek discovery endpoints."""
    return {
        "phase": "phase-1-foundation",
        "implemented": False,
        "message": (
            "Trek discovery endpoints will serve validated Silver/Gold datasets "
            "after Phase 2 ingestion and PostGIS loading."
        ),
        "raw_source": "pipeline/data/raw/treks/Trek_100.csv",
    }
