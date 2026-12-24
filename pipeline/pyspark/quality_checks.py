"""PySpark data-quality profiling, rule validation, and duplicate detection."""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pyspark.schemas import (
    BUSINESS_COLUMNS,
    SOURCE_COLUMNS,
    UK_LAT_MAX,
    UK_LAT_MIN,
    UK_LON_MAX,
    UK_LON_MIN,
)
from pipeline.schemas.trek_contract import name_similarity

logger = logging.getLogger(__name__)


def compute_null_profile(df: DataFrame) -> dict[str, Any]:
    """Compute null counts across the 16 source columns and derived columns."""
    total_rows = int(df.count())
    available_source_cols = [c for c in SOURCE_COLUMNS if c in df.columns]

    null_exprs = [
        F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(col_name)
        for col_name in available_source_cols
    ]
    row = df.agg(*null_exprs).collect()[0]

    total_missing_cells = 0
    by_column: list[dict[str, Any]] = []
    for col_name in available_source_cols:
        null_count = int(row[col_name] or 0)
        total_missing_cells += null_count
        affected_ids: list[str] = []
        if null_count > 0:
            affected_rows = (
                df.filter(F.col(col_name).isNull())
                .select("trek_id")
                .orderBy("trek_id")
                .collect()
            )
            affected_ids = [
                str(r["trek_id"]) if r["trek_id"] is not None else "NULL"
                for r in affected_rows
            ]
        by_column.append(
            {
                "column": col_name,
                "null_count": null_count,
                "null_percentage": round((null_count / total_rows) * 100.0, 2)
                if total_rows
                else 0.0,
                "affected_trek_ids": affected_ids,
            }
        )

    total_cells = total_rows * len(available_source_cols)
    completeness_pct = (
        round(((total_cells - total_missing_cells) / total_cells) * 100.0, 2)
        if total_cells
        else 0.0
    )

    records_with_missing = (
        int(df.filter(F.col("missing_field_count") > 0).count())
        if "missing_field_count" in df.columns
        else 0
    )
    records_with_needs_verification = (
        int(df.filter(F.col("has_needs_verification") == True).count())  # noqa: E712
        if "has_needs_verification" in df.columns
        else 0
    )

    derived_cols = [
        c
        for c in (
            "elevation_gain_m",
            "max_altitude_m",
            "distance_category",
            "duration_category",
            "difficulty_category",
            "altitude_category",
            "region_zone",
        )
        if c in df.columns
    ]
    derived_nulls: dict[str, int] = {}
    if derived_cols:
        d_row = df.agg(
            *[
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                for c in derived_cols
            ]
        ).collect()[0]
        derived_nulls = {c: int(d_row[c] or 0) for c in derived_cols}

    return {
        "total_rows": total_rows,
        "source_column_count": len(available_source_cols),
        "total_cells": total_cells,
        "total_missing_cells": total_missing_cells,
        "completeness_percentage": completeness_pct,
        "records_with_missing_values": records_with_missing,
        "records_with_needs_verification": records_with_needs_verification,
        "by_source_column": by_column,
        "derived_column_null_counts": derived_nulls,
    }


def _collect_rule_ids(
    df: DataFrame, condition: Any, rule: str, column: str, severity: str
) -> list[dict[str, Any]]:
    matches = df.filter(condition).select("trek_id", column).orderBy("trek_id").collect()
    return [
        {
            "trek_id": str(r["trek_id"]) if r["trek_id"] is not None else "NULL",
            "column": column,
            "rule": rule,
            "value": None if r[column] is None else str(r[column]),
            "severity": severity,
        }
        for r in matches
    ]


def validate_business_rules(
    df: DataFrame,
    parse_issues: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Validate IDs, coordinates, distance, elevation, duration, cost, and parse issues."""
    invalid_issues: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("trek_id").isNull() | (F.col("trek_id") <= 0),
            "invalid_or_missing_trek_id",
            "trek_id",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("trek_name").isNull() | (F.trim(F.col("trek_name")) == ""),
            "empty_trek_name",
            "trek_name",
            "error",
        )
    )

    for lat_col, lon_col in (("start_lat", "start_lon"), ("end_lat", "end_lon")):
        invalid_issues.extend(
            _collect_rule_ids(
                df,
                F.col(lat_col).isNotNull() & ((F.col(lat_col) < -90.0) | (F.col(lat_col) > 90.0)),
                "latitude_out_of_range",
                lat_col,
                "error",
            )
        )
        invalid_issues.extend(
            _collect_rule_ids(
                df,
                F.col(lon_col).isNotNull() & ((F.col(lon_col) < -180.0) | (F.col(lon_col) > 180.0)),
                "longitude_out_of_range",
                lon_col,
                "error",
            )
        )
        warnings.extend(
            _collect_rule_ids(
                df,
                F.col(lat_col).isNotNull()
                & (F.col(lat_col) >= -90.0)
                & (F.col(lat_col) <= 90.0)
                & ((F.col(lat_col) < UK_LAT_MIN) | (F.col(lat_col) > UK_LAT_MAX)),
                "outside_uttarakhand_lat_bbox",
                lat_col,
                "warning",
            )
        )
        warnings.extend(
            _collect_rule_ids(
                df,
                F.col(lon_col).isNotNull()
                & (F.col(lon_col) >= -180.0)
                & (F.col(lon_col) <= 180.0)
                & ((F.col(lon_col) < UK_LON_MIN) | (F.col(lon_col) > UK_LON_MAX)),
                "outside_uttarakhand_lon_bbox",
                lon_col,
                "warning",
            )
        )

    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("distance_km").isNotNull() & (F.col("distance_km") <= 0.0),
            "non_positive_distance",
            "distance_km",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("start_elevation").isNotNull() & (F.col("start_elevation") < 0),
            "negative_start_elevation",
            "start_elevation",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("end_elevation").isNotNull() & (F.col("end_elevation") < 0),
            "negative_end_elevation",
            "end_elevation",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("duration_min_days").isNotNull() & (F.col("duration_min_days") <= 0),
            "non_positive_duration",
            "duration_min_days",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("duration_min_days").isNotNull()
            & F.col("duration_max_days").isNotNull()
            & (F.col("duration_min_days") > F.col("duration_max_days")),
            "duration_min_gt_max",
            "duration_days",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("cost_min_inr").isNotNull() & (F.col("cost_min_inr") < 0),
            "negative_cost_min",
            "cost_min_inr",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("cost_max_inr").isNotNull() & (F.col("cost_max_inr") < 0),
            "negative_cost_max",
            "cost_max_inr",
            "error",
        )
    )
    invalid_issues.extend(
        _collect_rule_ids(
            df,
            F.col("cost_min_inr").isNotNull()
            & F.col("cost_max_inr").isNotNull()
            & (F.col("cost_min_inr") > F.col("cost_max_inr")),
            "cost_min_gt_max",
            "approx_cost",
            "error",
        )
    )

    dup_id_rows = (
        df.filter(F.col("trek_id").isNotNull())
        .groupBy("trek_id")
        .count()
        .filter(F.col("count") > 1)
        .orderBy("trek_id")
        .collect()
    )
    for r in dup_id_rows:
        invalid_issues.append(
            {
                "trek_id": str(r["trek_id"]),
                "column": "trek_id",
                "rule": "duplicate_trek_id",
                "value": str(r["trek_id"]),
                "severity": "error",
            }
        )

    if parse_issues:
        invalid_issues.extend(parse_issues)

    neg_elev_ids = [
        int(r["trek_id"])
        for r in df.filter(F.col("is_negative_elevation_change") == True)  # noqa: E712
        .select("trek_id")
        .orderBy("trek_id")
        .collect()
        if r["trek_id"] is not None
    ]

    invalid_trek_ids = sorted({item["trek_id"] for item in invalid_issues})

    return {
        "invalid_value_count": len(invalid_issues),
        "invalid_record_count": len(invalid_trek_ids),
        "invalid_trek_ids": invalid_trek_ids,
        "invalid_values": invalid_issues,
        "parse_issue_count": len(parse_issues) if parse_issues else 0,
        "region_warning_count": len(warnings),
        "region_warnings": warnings,
        "negative_elevation_change": {
            "count": len(neg_elev_ids),
            "trek_ids": neg_elev_ids,
            "note": "Flagged for review only; descending trails are not treated as invalid.",
        },
    }


def detect_duplicates_spark(df: DataFrame) -> dict[str, Any]:
    """Detect duplicate IDs, exact duplicates, and near-duplicate candidates in Spark SQL."""
    dup_id_rows = (
        df.filter(F.col("trek_id").isNotNull())
        .groupBy("trek_id")
        .count()
        .filter(F.col("count") > 1)
        .orderBy("trek_id")
        .collect()
    )
    dup_trek_ids = [int(r["trek_id"]) for r in dup_id_rows]

    available_biz = [c for c in BUSINESS_COLUMNS if c in df.columns]
    exact_full_row_duplicates = int(
        df.groupBy(["trek_id", *available_biz])
        .count()
        .filter(F.col("count") > 1)
        .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("dups"))
        .collect()[0]["dups"]
    )
    exact_non_id_duplicates = int(
        df.groupBy(available_biz)
        .count()
        .filter(F.col("count") > 1)
        .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("dups"))
        .collect()[0]["dups"]
    )

    def _norm_expr(col_expr: Any) -> Any:
        return F.trim(
            F.regexp_replace(
                F.regexp_replace(F.lower(F.coalesce(col_expr, F.lit(""))), r"[^a-z0-9\s]+", " "),
                r"\s+",
                " ",
            )
        )

    a = df.select(
        F.col("trek_id").alias("id_a"),
        F.col("trek_name").alias("name_a"),
        _norm_expr(F.col("starting_point")).alias("start_pt_a"),
        _norm_expr(F.col("ending_point")).alias("end_pt_a"),
        F.col("start_lat").alias("start_lat_a"),
        F.col("start_lon").alias("start_lon_a"),
        F.col("end_lat").alias("end_lat_a"),
        F.col("end_lon").alias("end_lon_a"),
        F.col("distance_km").alias("dist_a"),
        F.col("end_elevation").alias("end_elev_a"),
        _norm_expr(F.col("duration_days")).alias("dur_a"),
        _norm_expr(F.col("approx_cost")).alias("cost_a"),
    )
    b = df.select(
        F.col("trek_id").alias("id_b"),
        F.col("trek_name").alias("name_b"),
        _norm_expr(F.col("starting_point")).alias("start_pt_b"),
        _norm_expr(F.col("ending_point")).alias("end_pt_b"),
        F.col("start_lat").alias("start_lat_b"),
        F.col("start_lon").alias("start_lon_b"),
        F.col("end_lat").alias("end_lat_b"),
        F.col("end_lon").alias("end_lon_b"),
        F.col("distance_km").alias("dist_b"),
        F.col("end_elevation").alias("end_elev_b"),
        _norm_expr(F.col("duration_days")).alias("dur_b"),
        _norm_expr(F.col("approx_cost")).alias("cost_b"),
    )

    same_start_pt = (F.col("start_pt_a") != "") & (F.col("start_pt_a") == F.col("start_pt_b"))
    same_end_pt = (F.col("end_pt_a") != "") & (F.col("end_pt_a") == F.col("end_pt_b"))
    same_start_coords = (
        F.col("start_lat_a").isNotNull()
        & F.col("start_lon_a").isNotNull()
        & F.col("start_lat_b").isNotNull()
        & F.col("start_lon_b").isNotNull()
        & (F.abs(F.col("start_lat_a") - F.col("start_lat_b")) < 1e-6)
        & (F.abs(F.col("start_lon_a") - F.col("start_lon_b")) < 1e-6)
    )
    same_end_coords = (
        F.col("end_lat_a").isNotNull()
        & F.col("end_lon_a").isNotNull()
        & F.col("end_lat_b").isNotNull()
        & F.col("end_lon_b").isNotNull()
        & (F.abs(F.col("end_lat_a") - F.col("end_lat_b")) < 1e-6)
        & (F.abs(F.col("end_lon_a") - F.col("end_lon_b")) < 1e-6)
    )
    same_distance = (
        F.col("dist_a").isNotNull()
        & F.col("dist_b").isNotNull()
        & (F.abs(F.col("dist_a") - F.col("dist_b")) <= 1e-6)
    )
    same_end_elev = (
        F.col("end_elev_a").isNotNull()
        & F.col("end_elev_b").isNotNull()
        & (F.col("end_elev_a") == F.col("end_elev_b"))
    )
    same_duration = (F.col("dur_a") != "") & (F.col("dur_a") == F.col("dur_b"))
    same_cost = (F.col("cost_a") != "") & (F.col("cost_a") == F.col("cost_b"))

    candidate_rows = (
        a.join(b, on=F.col("id_a") < F.col("id_b"), how="inner")
        .withColumn("same_start_pt", same_start_pt)
        .withColumn("same_end_pt", same_end_pt)
        .withColumn("same_start_end_coords", same_start_coords & same_end_coords)
        .withColumn("same_distance_km", same_distance)
        .withColumn("same_end_elevation", same_end_elev)
        .withColumn("same_duration", same_duration)
        .withColumn("same_cost", same_cost)
        .filter(
            F.col("same_start_end_coords")
            | (F.col("same_start_pt") & F.col("same_end_pt") & F.col("same_distance_km"))
            | (F.col("same_end_pt") & F.col("same_end_elevation") & F.col("same_distance_km"))
        )
        .orderBy("id_a", "id_b")
        .collect()
    )

    near_duplicates: list[dict[str, Any]] = []
    for r in candidate_rows:
        sim = name_similarity(str(r["name_a"] or ""), str(r["name_b"] or ""))
        reasons: list[str] = []
        if r["same_start_end_coords"]:
            reasons.append("identical_start_and_end_coordinates")
        if r["same_start_pt"] and r["same_end_pt"] and r["same_distance_km"]:
            reasons.append("identical_start_end_and_distance")
        if (
            r["same_end_pt"]
            and r["same_end_elevation"]
            and r["same_distance_km"]
            and sim >= 0.55
        ):
            reasons.append("same_endpoint_elevation_distance_similar_name")

        if not reasons:
            continue

        if r["same_duration"]:
            reasons.append("identical_duration")
        if r["same_cost"]:
            reasons.append("identical_cost")
        if r["same_distance_km"] and "identical_start_end_and_distance" not in reasons:
            reasons.append("identical_distance_km")

        if (
            "identical_start_and_end_coordinates" in reasons
            and r["same_distance_km"]
            and r["same_end_elevation"]
        ) or (
            "identical_start_end_and_distance" in reasons
            and r["same_end_elevation"]
            and r["same_duration"]
            and r["same_cost"]
        ):
            confidence = "high"
        else:
            confidence = "medium"

        near_duplicates.append(
            {
                "pair": f"{int(r['id_a'])}-{int(r['id_b'])}",
                "trek_id_a": int(r["id_a"]),
                "trek_name_a": r["name_a"],
                "trek_id_b": int(r["id_b"]),
                "trek_name_b": r["name_b"],
                "confidence": confidence,
                "name_similarity": sim,
                "reasons": reasons,
            }
        )

    logger.info(
        "PySpark duplicate check: dup_ids=%d, exact_full=%d, exact_non_id=%d, near_dup_candidates=%d",
        len(dup_trek_ids),
        exact_full_row_duplicates,
        exact_non_id_duplicates,
        len(near_duplicates),
    )

    return {
        "duplicate_trek_id_count": len(dup_trek_ids),
        "duplicate_trek_ids": dup_trek_ids,
        "exact_full_row_duplicates": exact_full_row_duplicates,
        "exact_non_id_duplicates": exact_non_id_duplicates,
        "near_duplicate_candidate_count": len(near_duplicates),
        "near_duplicate_pairs": [item["pair"] for item in near_duplicates],
        "near_duplicate_details": near_duplicates,
    }
