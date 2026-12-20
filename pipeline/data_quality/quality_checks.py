"""Comprehensive data-quality profiling, rule checks, and quarantine routing."""

from __future__ import annotations

import logging
from typing import Any, List, Tuple

import pandas as pd

from pipeline.ingestion.schema_validator import (
    EXPECTED_COLUMNS,
    UK_LAT_MAX,
    UK_LAT_MIN,
    UK_LON_MAX,
    UK_LON_MIN,
    is_missing_token,
)

logger = logging.getLogger(__name__)


def _trek_id_label(raw_val: object, row_idx: int) -> str:
    if is_missing_token(raw_val):
        return f"row_{row_idx}"
    return str(raw_val).strip()


def evaluate_data_quality(
    raw_std_df: pd.DataFrame,
    silver_df: pd.DataFrame,
    parse_issues: List[dict[str, Any]],
) -> dict[str, Any]:
    """Compute missingness, completeness, invalid-value, and elevation-change metrics."""
    total_rows = int(len(raw_std_df))
    source_cols = [c for c in EXPECTED_COLUMNS if c in raw_std_df.columns]
    total_cells = total_rows * len(source_cols)
    total_missing_cells = 0

    missing_by_column: List[dict[str, Any]] = []
    for col in source_cols:
        missing_mask = raw_std_df[col].map(is_missing_token)
        placeholder_mask = raw_std_df[col].map(
            lambda v: str(v).strip().lower() == "needs_verification"
        )
        blank_mask = missing_mask & ~placeholder_mask

        missing_count = int(missing_mask.sum())
        total_missing_cells += missing_count
        affected_ids = [
            _trek_id_label(raw_std_df.at[idx, "trek_id"], int(idx))
            for idx in raw_std_df.index[missing_mask]
        ]
        missing_pct = round((missing_count / total_rows) * 100.0, 2) if total_rows else 0.0

        missing_by_column.append(
            {
                "column": col,
                "missing_count": missing_count,
                "placeholder_needs_verification_count": int(placeholder_mask.sum()),
                "blank_or_other_missing_count": int(blank_mask.sum()),
                "missing_percentage": missing_pct,
                "affected_trek_ids": affected_ids,
            }
        )

    completeness_pct = (
        round(((total_cells - total_missing_cells) / total_cells) * 100.0, 2)
        if total_cells
        else 0.0
    )

    # Invalid value checks
    invalid_issues: List[dict[str, Any]] = []
    region_warnings: List[dict[str, Any]] = []

    seen_ids: set[int] = set()
    for row_idx, row in silver_df.iterrows():
        tid_val = row["trek_id"]
        tid_lbl = str(int(tid_val)) if pd.notna(tid_val) else f"row_{row_idx}"

        if pd.isna(tid_val) or int(tid_val) <= 0:
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "trek_id",
                    "rule": "invalid_or_missing_trek_id",
                    "value": str(raw_std_df.at[row_idx, "trek_id"]),
                    "severity": "error",
                }
            )
        else:
            tid_int = int(tid_val)
            if tid_int in seen_ids:
                invalid_issues.append(
                    {
                        "trek_id": tid_lbl,
                        "column": "trek_id",
                        "rule": "duplicate_trek_id",
                        "value": str(tid_int),
                        "severity": "error",
                    }
                )
            seen_ids.add(tid_int)

        if pd.isna(row["trek_name"]) or not str(row["trek_name"]).strip():
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "trek_name",
                    "rule": "empty_trek_name",
                    "value": str(raw_std_df.at[row_idx, "trek_name"]),
                    "severity": "error",
                }
            )

        # Latitude / longitude global bounds & Uttarakhand warning bounds
        for lat_col, lon_col in (("start_lat", "start_lon"), ("end_lat", "end_lon")):
            lat = row[lat_col]
            lon = row[lon_col]
            if pd.notna(lat):
                lat_f = float(lat)
                if not (-90.0 <= lat_f <= 90.0):
                    invalid_issues.append(
                        {
                            "trek_id": tid_lbl,
                            "column": lat_col,
                            "rule": "latitude_out_of_range",
                            "value": str(lat_f),
                            "severity": "error",
                        }
                    )
                elif not (UK_LAT_MIN <= lat_f <= UK_LAT_MAX):
                    region_warnings.append(
                        {
                            "trek_id": tid_lbl,
                            "column": lat_col,
                            "rule": "outside_uttarakhand_lat_bbox",
                            "value": str(lat_f),
                        }
                    )
            if pd.notna(lon):
                lon_f = float(lon)
                if not (-180.0 <= lon_f <= 180.0):
                    invalid_issues.append(
                        {
                            "trek_id": tid_lbl,
                            "column": lon_col,
                            "rule": "longitude_out_of_range",
                            "value": str(lon_f),
                            "severity": "error",
                        }
                    )
                elif not (UK_LON_MIN <= lon_f <= UK_LON_MAX):
                    region_warnings.append(
                        {
                            "trek_id": tid_lbl,
                            "column": lon_col,
                            "rule": "outside_uttarakhand_lon_bbox",
                            "value": str(lon_f),
                        }
                    )

        # Distance must be strictly positive when present
        dist = row["distance_km"]
        if pd.notna(dist) and float(dist) <= 0.0:
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "distance_km",
                    "rule": "non_positive_distance",
                    "value": str(float(dist)),
                    "severity": "error",
                }
            )

        # Duration sanity checks
        dmin, dmax = row["duration_min_days"], row["duration_max_days"]
        if pd.notna(dmin) and int(dmin) <= 0:
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "duration_days",
                    "rule": "non_positive_duration",
                    "value": str(row["duration_days"]),
                    "severity": "error",
                }
            )
        if pd.notna(dmin) and pd.notna(dmax) and int(dmin) > int(dmax):
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "duration_days",
                    "rule": "duration_min_gt_max",
                    "value": str(row["duration_days"]),
                    "severity": "error",
                }
            )

        # Cost sanity checks
        cmin, cmax = row["cost_min_inr"], row["cost_max_inr"]
        if (pd.notna(cmin) and int(cmin) < 0) or (pd.notna(cmax) and int(cmax) < 0):
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "approx_cost",
                    "rule": "negative_cost",
                    "value": str(row["approx_cost"]),
                    "severity": "error",
                }
            )
        if pd.notna(cmin) and pd.notna(cmax) and int(cmin) > int(cmax):
            invalid_issues.append(
                {
                    "trek_id": tid_lbl,
                    "column": "approx_cost",
                    "rule": "cost_min_gt_max",
                    "value": str(row["approx_cost"]),
                    "severity": "error",
                }
            )

    # Fold parse issues into invalid summary (deduplicated visually, kept explicitly)
    for issue in parse_issues:
        invalid_issues.append(
            {
                "trek_id": str(issue["trek_id"]),
                "column": str(issue["column"]),
                "rule": str(issue["issue"]),
                "value": str(issue["raw_value"]),
                "severity": "error",
            }
        )

    neg_elev_mask = silver_df["is_negative_elevation_change"].fillna(False).astype(bool)
    neg_elev_ids = [int(v) for v in silver_df.loc[neg_elev_mask, "trek_id"].dropna().tolist()]

    return {
        "total_cells": total_cells,
        "total_missing_cells": total_missing_cells,
        "completeness_percentage": completeness_pct,
        "records_with_missing_values": int((silver_df["missing_field_count"] > 0).sum()),
        "records_with_needs_verification": int(silver_df["has_needs_verification"].sum()),
        "missing_by_column": missing_by_column,
        "invalid_value_count": len(invalid_issues),
        "invalid_values": invalid_issues,
        "region_warning_count": len(region_warnings),
        "region_warnings": region_warnings,
        "negative_elevation_change": {
            "count": len(neg_elev_ids),
            "trek_ids": neg_elev_ids,
            "note": "Flagged for review only; descending trails are not treated as invalid.",
        },
    }


def partition_accepted_and_quarantined(
    silver_df: pd.DataFrame,
    invalid_values: List[dict[str, Any]],
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Split rows with fatal validation errors into quarantine; keep valid/warned rows."""
    reasons_by_id: dict[str, List[str]] = {}
    for issue in invalid_values:
        if issue.get("severity") != "error":
            continue
        tid = str(issue["trek_id"])
        reasons_by_id.setdefault(tid, []).append(f"{issue['column']}:{issue['rule']}")

    quarantine_mask = []
    quality_statuses = []
    quarantine_reasons = []

    for row_idx, row in silver_df.iterrows():
        tid_key = str(int(row["trek_id"])) if pd.notna(row["trek_id"]) else f"row_{row_idx}"
        errs = reasons_by_id.get(tid_key, [])
        if errs:
            quarantine_mask.append(True)
            quality_statuses.append("quarantined")
            quarantine_reasons.append(";".join(sorted(set(errs))))
        elif bool(row["has_needs_verification"]) or int(row["missing_field_count"]) > 0:
            quarantine_mask.append(False)
            quality_statuses.append("accepted_with_warnings")
            quarantine_reasons.append("")
        else:
            quarantine_mask.append(False)
            quality_statuses.append("accepted")
            quarantine_reasons.append("")

    enriched = silver_df.copy()
    enriched["quality_status"] = quality_statuses
    enriched["quarantine_reasons"] = quarantine_reasons

    q_series = pd.Series(quarantine_mask, index=enriched.index)
    accepted_df = enriched.loc[~q_series].drop(columns=["quarantine_reasons"]).reset_index(drop=True)
    quarantined_df = enriched.loc[q_series].reset_index(drop=True)
    return accepted_df, quarantined_df


def build_data_quality_summary_df(dq_results: dict[str, Any]) -> pd.DataFrame:
    """Flatten column-level missing-value quality stats into a tabular CSV report."""
    rows = []
    for entry in dq_results["missing_by_column"]:
        rows.append(
            {
                "column": entry["column"],
                "missing_count": entry["missing_count"],
                "placeholder_needs_verification_count": entry["placeholder_needs_verification_count"],
                "blank_or_other_missing_count": entry["blank_or_other_missing_count"],
                "missing_percentage": entry["missing_percentage"],
                "affected_trek_ids": ",".join(entry["affected_trek_ids"]),
            }
        )
    return pd.DataFrame(rows)
