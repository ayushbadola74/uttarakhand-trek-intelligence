"""Pandas (Phase 2 reference) vs PySpark (Phase 3.5 production) reconciliation.

Lazy-imports Pandas strictly inside ``compare_pandas_and_pyspark`` so the
production PySpark pipeline has ZERO Pandas runtime dependency.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pyspark.schemas import SOURCE_COLUMNS
from pipeline.schemas.trek_contract import round_or_none

# Silver fields compared row-by-row across all 100 treks against Phase 2 reference
_ROW_COMPARE_COLUMNS: tuple[str, ...] = (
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
    "potential_duplicate_group",
    "quality_status",
)


def _is_close(a: float | None, b: float | None, tol: float = 0.01) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return math.isclose(float(a), float(b), abs_tol=tol, rel_tol=1e-9)


def _values_equal(pd_val: Any, sp_val: Any, is_null_pd: bool) -> bool:
    if is_null_pd and sp_val is None:
        return True
    if is_null_pd or sp_val is None:
        return False
    if isinstance(sp_val, bool):
        return bool(pd_val) == sp_val
    if isinstance(sp_val, (int, float)):
        return math.isclose(float(pd_val), float(sp_val), abs_tol=1e-6, rel_tol=1e-9)
    return str(pd_val) == str(sp_val)


def _compare_metric(
    name: str,
    pandas_val: float | int | None,
    spark_val: float | int | None,
    tol: float = 0.01,
    note: str = "",
) -> dict[str, Any]:
    diff: float | None = None
    if pandas_val is not None and spark_val is not None:
        diff = round(float(spark_val) - float(pandas_val), 4)
    matched = _is_close(
        None if pandas_val is None else float(pandas_val),
        None if spark_val is None else float(spark_val),
        tol=tol,
    )
    entry: dict[str, Any] = {
        "metric": name,
        "pandas_value": pandas_val,
        "pyspark_value": spark_val,
        "difference": diff,
        "matched": matched,
    }
    if note:
        entry["note"] = note
    return entry


def _compare_count_map(
    label: str,
    pandas_counts: dict[str, int],
    spark_counts: dict[str, int],
) -> dict[str, Any]:
    all_keys = sorted(set(pandas_counts) | set(spark_counts))
    mismatches = []
    for key in all_keys:
        pv = int(pandas_counts.get(key, 0))
        sv = int(spark_counts.get(key, 0))
        if pv != sv:
            mismatches.append({"key": key, "pandas": pv, "pyspark": sv, "difference": sv - pv})
    return {
        "dimension": label,
        "pandas_group_count": len(pandas_counts),
        "pyspark_group_count": len(spark_counts),
        "matched": len(mismatches) == 0,
        "mismatches": mismatches,
        "pandas_distribution": dict(sorted(pandas_counts.items())),
        "pyspark_distribution": dict(sorted(spark_counts.items())),
    }


def compare_pandas_and_pyspark(
    spark_silver_df: DataFrame,
    spark_difficulty_df: DataFrame,
    spark_season_df: DataFrame,
    spark_quality_report: dict[str, Any],
    pandas_silver_csv: Path,
    pandas_gold_dir: Path,
    pandas_dq_report_json: Path,
) -> dict[str, Any]:
    """Compare PySpark Parquet outputs row-by-row and aggregate-by-aggregate vs Phase 2 Pandas."""
    import pandas as pd  # Lazy import: keeps production PySpark free of Pandas

    pd_silver = pd.read_csv(pandas_silver_csv)
    pd_summary = pd.read_csv(Path(pandas_gold_dir) / "trek_summary.csv")
    pd_difficulty = pd.read_csv(Path(pandas_gold_dir) / "difficulty_analytics.csv")
    pd_season = pd.read_csv(Path(pandas_gold_dir) / "season_analytics.csv")
    pd_dq = json.loads(Path(pandas_dq_report_json).read_text(encoding="utf-8"))

    # 1. Row-by-row reconciliation across all 100 trek records & 35 shared Silver fields
    sp_rows = {
        int(r["trek_id"]): r.asDict()
        for r in spark_silver_df.select("trek_id", *_ROW_COMPARE_COLUMNS).collect()
        if r["trek_id"] is not None
    }
    row_mismatches: list[dict[str, Any]] = []
    pd_ids = set(int(v) for v in pd_silver["trek_id"].tolist())
    sp_ids = set(sp_rows.keys())

    if pd_ids == sp_ids:
        for _, pd_row in pd_silver.iterrows():
            tid = int(pd_row["trek_id"])
            sp_row = sp_rows[tid]
            for col_name in _ROW_COMPARE_COLUMNS:
                pd_val = pd_row[col_name]
                sp_val = sp_row[col_name]
                if not _values_equal(pd_val, sp_val, bool(pd.isna(pd_val))):
                    row_mismatches.append(
                        {
                            "trek_id": tid,
                            "column": col_name,
                            "pandas_value": None if pd.isna(pd_val) else str(pd_val),
                            "pyspark_value": None if sp_val is None else str(sp_val),
                        }
                    )

    row_level_check = {
        "pandas_row_count": int(len(pd_silver)),
        "pyspark_row_count": int(len(sp_rows)),
        "columns_compared": len(_ROW_COMPARE_COLUMNS),
        "ids_matched": pd_ids == sp_ids,
        "cell_mismatch_count": len(row_mismatches),
        "mismatches": row_mismatches[:50],
        "matched": (pd_ids == sp_ids) and (len(row_mismatches) == 0),
    }

    # 2. Scalar metric comparisons
    spark_aggs = spark_silver_df.agg(
        F.count(F.lit(1)).alias("total_treks"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        F.round(F.min("distance_km"), 2).alias("min_distance_km"),
        F.round(F.max("distance_km"), 2).alias("max_distance_km"),
        F.count("distance_km").alias("non_null_distance"),
        F.round(F.avg("elevation_gain_m"), 2).alias("avg_elevation_gain_m"),
        F.round(F.min("elevation_gain_m"), 2).alias("min_elevation_gain_m"),
        F.round(F.max("elevation_gain_m"), 2).alias("max_elevation_gain_m"),
        F.count("elevation_gain_m").alias("non_null_elevation_gain"),
        F.round(F.avg("duration_min_days"), 2).alias("avg_duration_min_days"),
        F.round(F.avg("duration_max_days"), 2).alias("avg_duration_max_days"),
        F.round(F.avg("duration_mid_days"), 2).alias("avg_duration_mid_days"),
        F.round(F.avg("cost_min_inr"), 2).alias("avg_cost_min_inr"),
        F.round(F.avg("cost_max_inr"), 2).alias("avg_cost_max_inr"),
        F.round(F.avg("cost_mid_inr"), 2).alias("avg_cost_mid_inr"),
        F.sum(F.when(F.col("is_negative_elevation_change") == True, 1).otherwise(0)).alias(  # noqa: E712
            "negative_elevation_change_count"
        ),
        F.max("max_altitude_m").alias("max_altitude_m"),
    ).collect()[0]

    pd_max_alt = pd.concat(
        [pd_silver["start_elevation"], pd_silver["end_elevation"]], axis=1
    ).max(axis=1)
    pd_neg_elev_count = int(
        pd_silver["is_negative_elevation_change"].astype("boolean").fillna(False).sum()
    )

    metrics = [
        _compare_metric("total_treks", int(len(pd_silver)), int(spark_aggs["total_treks"]), tol=0),
        _compare_metric(
            "avg_distance_km",
            round_or_none(pd_silver["distance_km"].mean()),
            round_or_none(spark_aggs["avg_distance_km"]),
        ),
        _compare_metric(
            "min_distance_km",
            round_or_none(pd_silver["distance_km"].min()),
            round_or_none(spark_aggs["min_distance_km"]),
        ),
        _compare_metric(
            "max_distance_km",
            round_or_none(pd_silver["distance_km"].max()),
            round_or_none(spark_aggs["max_distance_km"]),
        ),
        _compare_metric(
            "non_null_distance_count",
            int(pd_silver["distance_km"].notna().sum()),
            int(spark_aggs["non_null_distance"]),
            tol=0,
        ),
        _compare_metric(
            "avg_elevation_gain_m",
            round_or_none(pd_silver["elevation_gain_m"].mean()),
            round_or_none(spark_aggs["avg_elevation_gain_m"]),
        ),
        _compare_metric(
            "min_elevation_gain_m",
            round_or_none(pd_silver["elevation_gain_m"].min()),
            round_or_none(spark_aggs["min_elevation_gain_m"]),
        ),
        _compare_metric(
            "max_elevation_gain_m",
            round_or_none(pd_silver["elevation_gain_m"].max()),
            round_or_none(spark_aggs["max_elevation_gain_m"]),
        ),
        _compare_metric(
            "max_altitude_m",
            round_or_none(pd_max_alt.max()),
            round_or_none(spark_aggs["max_altitude_m"]),
            note="Phase 3.5 computes max_altitude_m = greatest(start_elevation, end_elevation).",
        ),
        _compare_metric(
            "negative_elevation_change_count",
            pd_neg_elev_count,
            int(spark_aggs["negative_elevation_change_count"]),
            tol=0,
        ),
        _compare_metric(
            "avg_duration_min_days",
            round_or_none(pd_silver["duration_min_days"].mean()),
            round_or_none(spark_aggs["avg_duration_min_days"]),
        ),
        _compare_metric(
            "avg_duration_max_days",
            round_or_none(pd_silver["duration_max_days"].mean()),
            round_or_none(spark_aggs["avg_duration_max_days"]),
        ),
        _compare_metric(
            "avg_duration_mid_days",
            round_or_none(pd_silver["duration_mid_days"].mean()),
            round_or_none(spark_aggs["avg_duration_mid_days"]),
        ),
        _compare_metric(
            "avg_cost_min_inr",
            round_or_none(pd_silver["cost_min_inr"].mean()),
            round_or_none(spark_aggs["avg_cost_min_inr"]),
        ),
        _compare_metric(
            "avg_cost_max_inr",
            round_or_none(pd_silver["cost_max_inr"].mean()),
            round_or_none(spark_aggs["avg_cost_max_inr"]),
        ),
        _compare_metric(
            "avg_cost_mid_inr",
            round_or_none(pd_silver["cost_mid_inr"].mean()),
            round_or_none(spark_aggs["avg_cost_mid_inr"]),
        ),
        _compare_metric(
            "gold_summary_total_treks",
            float(pd_summary.loc[pd_summary["metric"] == "total_treks", "value"].iloc[0]),
            int(spark_aggs["total_treks"]),
            tol=0,
        ),
    ]

    # 3. Distributions (Difficulty, Season, Category)
    pd_diff_map = {
        str(row["difficulty"]): int(row["trek_count"]) for _, row in pd_difficulty.iterrows()
    }
    sp_diff_map = {
        str(row["difficulty"]): int(row["trek_count"])
        for row in spark_difficulty_df.select("difficulty", "trek_count").collect()
    }
    pd_season_map = {
        str(row["season"]): int(row["trek_count"]) for _, row in pd_season.iterrows()
    }
    sp_season_map = {
        str(row["season"]): int(row["trek_count"])
        for row in spark_season_df.select("season", "trek_count").collect()
    }
    pd_cat_map = {
        str(k): int(v) for k, v in pd_silver["category"].fillna("Unknown").value_counts().items()
    }
    sp_cat_map = {
        str(r["k"]): int(r["count"])
        for r in spark_silver_df.groupBy(
            F.coalesce(F.col("category"), F.lit("Unknown")).alias("k")
        )
        .count()
        .collect()
    }

    distributions = [
        _compare_count_map("difficulty", pd_diff_map, sp_diff_map),
        _compare_count_map("season", pd_season_map, sp_season_map),
        _compare_count_map("category", pd_cat_map, sp_cat_map),
    ]

    # 4. Difficulty-level average distance comparison
    diff_avg_distance_checks = []
    sp_diff_stats = {
        str(r["difficulty"]): round_or_none(r["avg_distance_km"])
        for r in spark_difficulty_df.select("difficulty", "avg_distance_km").collect()
    }
    for _, row in pd_difficulty.iterrows():
        key = str(row["difficulty"])
        diff_avg_distance_checks.append(
            _compare_metric(
                f"difficulty_avg_distance_km[{key}]",
                round_or_none(row["avg_distance_km"]),
                sp_diff_stats.get(key),
            )
        )

    # 5. Missing-value counts (16 core source columns)
    sp_nulls_by_col = {
        entry["column"]: int(entry["null_count"])
        for entry in spark_quality_report["null_profile"]["by_source_column"]
    }
    pd_nulls_by_col = {
        entry["column"]: int(entry["missing_count"])
        for entry in pd_dq["missing_value_statistics"]["by_column"]
    }
    null_comparisons = []
    for col_name in SOURCE_COLUMNS:
        pv = pd_nulls_by_col.get(col_name, 0)
        sv = sp_nulls_by_col.get(col_name, 0)
        null_comparisons.append(
            {
                "column": col_name,
                "pandas_missing_count": pv,
                "pyspark_null_count": sv,
                "difference": sv - pv,
                "matched": pv == sv,
            }
        )

    total_null_check = _compare_metric(
        "total_missing_cells_source_16",
        int(pd_dq["total_missing_cells"]),
        int(spark_quality_report["null_profile"]["total_missing_cells"]),
        tol=0,
    )
    completeness_check = _compare_metric(
        "completeness_percentage",
        float(pd_dq["completeness_percentage"]),
        float(spark_quality_report["null_profile"]["completeness_percentage"]),
    )

    # 6. Duplicate counts
    pd_dup_stats = pd_dq["duplicate_statistics"]
    sp_dup_stats = spark_quality_report["duplicate_statistics"]
    pd_pairs = set(pd_dup_stats["near_duplicate_pairs"])
    sp_pairs = set(sp_dup_stats["near_duplicate_pairs"])

    duplicate_comparison = {
        "duplicate_trek_id_count": _compare_metric(
            "duplicate_trek_id_count",
            int(pd_dup_stats["duplicate_trek_id_count"]),
            int(sp_dup_stats["duplicate_trek_id_count"]),
            tol=0,
        ),
        "exact_full_row_duplicates": _compare_metric(
            "exact_full_row_duplicates",
            int(pd_dup_stats["exact_full_row_duplicates"]),
            int(sp_dup_stats["exact_full_row_duplicates"]),
            tol=0,
        ),
        "exact_non_id_duplicates": _compare_metric(
            "exact_non_id_duplicates",
            int(pd_dup_stats["exact_non_id_duplicates"]),
            int(sp_dup_stats["exact_non_id_duplicates"]),
            tol=0,
        ),
        "near_duplicate_candidate_count": _compare_metric(
            "near_duplicate_candidate_count",
            int(pd_dup_stats["near_duplicate_candidate_count"]),
            int(sp_dup_stats["near_duplicate_candidate_count"]),
            tol=0,
        ),
        "pairs_only_in_pandas": sorted(pd_pairs - sp_pairs),
        "pairs_only_in_pyspark": sorted(sp_pairs - pd_pairs),
        "pairs_matched": pd_pairs == sp_pairs,
    }

    documented_differences = [
        {
            "area": "ingestion_path",
            "pandas_phase_2": "Reference CSV pipeline writing CSVs (archived under pipeline/data/archive/phase2_pandas/).",
            "pyspark_phase_3_5": "Independent production engine reading immutable Raw Bronze Trek_100.csv directly via StorageConfig with zero Pandas dependency.",
        },
        {
            "area": "storage_format_and_layout",
            "pandas_phase_2": "UTF-8 CSV files with empty strings representing nulls.",
            "pyspark_phase_3_5": "Canonical Snappy-compressed Parquet in pipeline/data/{silver,gold}/ with explicit SQL NULL and typed schema.",
        },
        {
            "area": "derived_columns_and_gold_scope",
            "pandas_phase_2": "40 Silver columns; 3 Gold tables (trek_summary 26x3, difficulty_analytics 7x13, season_analytics 16x8).",
            "pyspark_phase_3_5": "49 Silver columns (adds max_altitude_m, Utah bbox flags, 4 category bands, coordinate-bbox region_zone/region_method); 4 Gold tables adding region_analytics.parquet and elevation/altitude/cost_mid metrics.",
        },
        {
            "area": "rounding_mode",
            "pandas_phase_2": "Binary float half-to-even rounding (e.g., Easy avg_duration_mid_days 1.075 -> 1.07).",
            "pyspark_phase_3_5": "Spark SQL round() HALF_UP rounding (1.075 -> 1.08).",
        },
    ]

    all_checks_ok = (
        row_level_check["matched"]
        and all(m["matched"] for m in metrics)
        and all(d["matched"] for d in distributions)
        and all(d["matched"] for d in diff_avg_distance_checks)
        and all(n["matched"] for n in null_comparisons)
        and total_null_check["matched"]
        and completeness_check["matched"]
        and duplicate_comparison["duplicate_trek_id_count"]["matched"]
        and duplicate_comparison["exact_full_row_duplicates"]["matched"]
        and duplicate_comparison["exact_non_id_duplicates"]["matched"]
        and duplicate_comparison["near_duplicate_candidate_count"]["matched"]
        and duplicate_comparison["pairs_matched"]
    )

    return {
        "overall_status": (
            "matched_with_documented_differences" if all_checks_ok else "mismatch_detected"
        ),
        "all_core_metrics_matched": all_checks_ok,
        "row_level_silver_comparison": row_level_check,
        "metric_comparisons": metrics,
        "distribution_comparisons": distributions,
        "difficulty_avg_distance_comparisons": diff_avg_distance_checks,
        "missing_value_comparison": {
            "total_missing_cells": total_null_check,
            "completeness_percentage": completeness_check,
            "by_source_column": null_comparisons,
        },
        "duplicate_comparison": duplicate_comparison,
        "documented_expected_differences": documented_differences,
    }
