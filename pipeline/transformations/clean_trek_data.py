"""Core Silver-layer cleaning, typing, derivation, and lineage enrichment."""

from __future__ import annotations

import logging
from typing import Any, List, Optional, Tuple

import pandas as pd

from pipeline.ingestion.schema_validator import is_missing_token
from pipeline.transformations.normalize_cost import parse_cost_inr
from pipeline.transformations.normalize_duration import parse_duration_days
from pipeline.transformations.normalize_season import normalize_season

logger = logging.getLogger(__name__)

PIPELINE_VERSION = "phase-2-pandas-v1"

NUMERIC_FLOAT_COLUMNS = ("start_lat", "start_lon", "end_lat", "end_lon", "distance_km")
NUMERIC_INT_COLUMNS = ("trek_id", "start_elevation", "end_elevation")
TEXT_COLUMNS = ("trek_name", "category", "starting_point", "ending_point", "difficulty")


def _clean_text(value: object) -> Optional[str]:
    if is_missing_token(value):
        return None
    return " ".join(str(value).strip().split())


def _parse_float(value: object) -> Tuple[Optional[float], Optional[str]]:
    if is_missing_token(value):
        return None, None
    text = str(value).strip().replace(",", "")
    try:
        return float(text), None
    except ValueError:
        return None, f"invalid_float:{text}"


def _parse_int(value: object) -> Tuple[Optional[int], Optional[str]]:
    if is_missing_token(value):
        return None, None
    text = str(value).strip().replace(",", "")
    try:
        parsed_float = float(text)
    except ValueError:
        return None, f"invalid_int:{text}"
    if not parsed_float.is_integer():
        return None, f"non_integer_value:{text}"
    return int(parsed_float), None


def clean_trek_dataframe(
    raw_df: pd.DataFrame,
    source_file: str,
    source_sha256: str,
    ingested_at_utc: str,
) -> Tuple[pd.DataFrame, List[dict[str, Any]]]:
    """Transform schema-validated string DataFrame into typed Silver DataFrame.

    Preserves all original raw string audit columns (``duration_days``, ``approx_cost``,
    ``best_season``) and never fabricates missing values.

    Returns:
        Tuple of ``(silver_df, parse_issues)`` where ``parse_issues`` captures any
        non-missing values that could not be converted cleanly.
    """
    records: List[dict[str, Any]] = []
    parse_issues: List[dict[str, Any]] = []

    for row_idx, row in raw_df.iterrows():
        raw_id = row.get("trek_id")
        record: dict[str, Any] = {}
        missing_fields: List[str] = []
        placeholder_fields: List[str] = []

        # Track missing / needs_verification across the 16 source columns
        for col in raw_df.columns:
            raw_val = row.get(col)
            if is_missing_token(raw_val):
                missing_fields.append(col)
                if str(raw_val).strip().lower() == "needs_verification":
                    placeholder_fields.append(col)

        # Text fields
        for col in TEXT_COLUMNS:
            record[col] = _clean_text(row.get(col))

        # Integer fields
        for col in NUMERIC_INT_COLUMNS:
            parsed, err = _parse_int(row.get(col))
            record[col] = parsed
            if err:
                parse_issues.append(
                    {
                        "row_index": int(row_idx),
                        "trek_id": str(raw_id).strip(),
                        "column": col,
                        "raw_value": str(row.get(col)),
                        "issue": err,
                    }
                )

        # Float fields
        for col in NUMERIC_FLOAT_COLUMNS:
            parsed, err = _parse_float(row.get(col))
            record[col] = parsed
            if err:
                parse_issues.append(
                    {
                        "row_index": int(row_idx),
                        "trek_id": str(raw_id).strip(),
                        "column": col,
                        "raw_value": str(row.get(col)),
                        "issue": err,
                    }
                )

        # Original raw audit fields preserved verbatim (stripped)
        duration_raw = _clean_text(row.get("duration_days"))
        cost_raw = _clean_text(row.get("approx_cost"))
        season_raw = _clean_text(row.get("best_season"))

        dur_min, dur_max, dur_err = parse_duration_days(row.get("duration_days"))
        cost_min, cost_max, cost_err = parse_cost_inr(row.get("approx_cost"))
        season_info = normalize_season(row.get("best_season"))

        if dur_err:
            parse_issues.append(
                {
                    "row_index": int(row_idx),
                    "trek_id": str(raw_id).strip(),
                    "column": "duration_days",
                    "raw_value": str(row.get("duration_days")),
                    "issue": dur_err,
                }
            )
        if cost_err:
            parse_issues.append(
                {
                    "row_index": int(row_idx),
                    "trek_id": str(raw_id).strip(),
                    "column": "approx_cost",
                    "raw_value": str(row.get("approx_cost")),
                    "issue": cost_err,
                }
            )
        if season_info["season_error"]:
            parse_issues.append(
                {
                    "row_index": int(row_idx),
                    "trek_id": str(raw_id).strip(),
                    "column": "best_season",
                        "raw_value": str(row.get("best_season")),
                    "issue": str(season_info["season_error"]),
                }
            )

        record["duration_days"] = duration_raw
        record["duration_min_days"] = dur_min
        record["duration_max_days"] = dur_max
        record["duration_mid_days"] = (
            (dur_min + dur_max) / 2.0
            if dur_min is not None and dur_max is not None
            else None
        )

        record["approx_cost"] = cost_raw
        record["cost_min_inr"] = cost_min
        record["cost_max_inr"] = cost_max
        record["cost_mid_inr"] = (
            (cost_min + cost_max) / 2.0
            if cost_min is not None and cost_max is not None
            else None
        )

        record["best_season"] = season_raw
        record["best_season_std"] = season_info["best_season_std"]
        record["season_type"] = season_info["season_type"]
        record["season_start_month"] = season_info["season_start_month"]
        record["season_end_month"] = season_info["season_end_month"]
        record["season_active_month_count"] = season_info["season_active_month_count"]

        # Elevation gain / loss (negative values flagged, NOT rejected)
        start_elev = record["start_elevation"]
        end_elev = record["end_elevation"]
        if start_elev is not None and end_elev is not None:
            gain = end_elev - start_elev
            record["elevation_gain_m"] = gain
            record["is_negative_elevation_change"] = gain < 0
        else:
            record["elevation_gain_m"] = None
            record["is_negative_elevation_change"] = None

        # Coordinate completeness flags
        record["has_valid_start_coords"] = (
            record["start_lat"] is not None
            and record["start_lon"] is not None
            and -90.0 <= record["start_lat"] <= 90.0
            and -180.0 <= record["start_lon"] <= 180.0
        )
        record["has_valid_end_coords"] = (
            record["end_lat"] is not None
            and record["end_lon"] is not None
            and -90.0 <= record["end_lat"] <= 90.0
            and -180.0 <= record["end_lon"] <= 180.0
        )

        # Quality & lineage metadata
        record["has_needs_verification"] = len(placeholder_fields) > 0
        record["missing_field_count"] = len(missing_fields)
        record["missing_fields"] = ";".join(missing_fields)
        record["source_file"] = source_file
        record["source_sha256"] = source_sha256
        record["ingested_at_utc"] = ingested_at_utc
        record["pipeline_version"] = PIPELINE_VERSION

        records.append(record)

    ordered_columns = [
        "trek_id",
        "trek_name",
        "category",
        "starting_point",
        "start_lat",
        "start_lon",
        "start_elevation",
        "ending_point",
        "end_lat",
        "end_lon",
        "end_elevation",
        "elevation_gain_m",
        "is_negative_elevation_change",
        "distance_km",
        "duration_days",
        "duration_min_days",
        "duration_max_days",
        "duration_mid_days",
        "difficulty",
        "best_season",
        "best_season_std",
        "season_type",
        "season_start_month",
        "season_end_month",
        "season_active_month_count",
        "approx_cost",
        "cost_min_inr",
        "cost_max_inr",
        "cost_mid_inr",
        "has_valid_start_coords",
        "has_valid_end_coords",
        "has_needs_verification",
        "missing_field_count",
        "missing_fields",
        "source_file",
        "source_sha256",
        "ingested_at_utc",
        "pipeline_version",
    ]

    silver_df = pd.DataFrame(records, columns=ordered_columns)

    # Enforce nullable numeric/boolean types cleanly
    int_cols = [
        "trek_id",
        "start_elevation",
        "end_elevation",
        "elevation_gain_m",
        "duration_min_days",
        "duration_max_days",
        "season_active_month_count",
        "cost_min_inr",
        "cost_max_inr",
        "missing_field_count",
    ]
    float_cols = [
        "start_lat",
        "start_lon",
        "end_lat",
        "end_lon",
        "distance_km",
        "duration_mid_days",
        "cost_mid_inr",
    ]
    bool_cols = [
        "has_valid_start_coords",
        "has_valid_end_coords",
        "has_needs_verification",
    ]

    for col in int_cols:
        silver_df[col] = pd.array(silver_df[col], dtype="Int64")
    for col in float_cols:
        silver_df[col] = pd.to_numeric(silver_df[col], errors="coerce").astype("Float64")
    for col in bool_cols:
        silver_df[col] = silver_df[col].astype("bool")
    silver_df["is_negative_elevation_change"] = silver_df[
        "is_negative_elevation_change"
    ].astype("boolean")

    logger.info(
        "Cleaned %d records (%d parse issues, %d records with needs_verification).",
        len(silver_df),
        len(parse_issues),
        int(silver_df["has_needs_verification"].sum()),
    )
    return silver_df, parse_issues
