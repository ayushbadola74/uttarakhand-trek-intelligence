"""Domain schema skeleton for Uttarakhand trek records (Phase 1 contract).

No database tables are created in Phase 1 and no trek records are fabricated.
Nullable fields mirror known `needs_verification` entries in `Trek_100.csv`.
"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class TrekSchemaContract(BaseModel):
    """Planned API/PostGIS representation matching the 16-column Raw CSV."""

    trek_id: int
    trek_name: str
    category: str
    starting_point: Optional[str] = None
    start_lat: Optional[float] = Field(default=None, ge=-90, le=90)
    start_lon: Optional[float] = Field(default=None, ge=-180, le=180)
    start_elevation_m: Optional[int] = None
    ending_point: str
    end_lat: Optional[float] = Field(default=None, ge=-90, le=90)
    end_lon: Optional[float] = Field(default=None, ge=-180, le=180)
    end_elevation_m: Optional[int] = None
    distance_km: Optional[float] = Field(default=None, ge=0)
    duration_raw: str
    difficulty: str
    best_season: str
    approx_cost_raw: Optional[str] = None
    has_needs_verification: bool = False
