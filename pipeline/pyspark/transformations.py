"""PySpark Bronze-to-Silver transformations, derived metrics, and Gold builders.

Processes the immutable Raw Bronze CSV (``Trek_100.csv``) directly in pure
Spark SQL without requiring Pandas or Python UDF workers.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Iterable

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.pyspark import PIPELINE_VERSION
from pipeline.pyspark.schemas import (
    MISSING_TOKENS,
    SOURCE_COLUMNS,
    UK_LAT_MAX,
    UK_LAT_MIN,
    UK_LON_MAX,
    UK_LON_MIN,
)
from pipeline.schemas.trek_contract import (
    MONTH_ORDER,
    REGION_METHOD,
    REGION_RULE_DEFINITIONS,
    build_duplicate_group_map,
)

logger = logging.getLogger(__name__)

RAW_TEXT_COLUMNS: tuple[str, ...] = (
    "trek_name",
    "category",
    "starting_point",
    "ending_point",
    "difficulty",
)
RAW_INT_COLUMNS: tuple[str, ...] = ("trek_id", "start_elevation", "end_elevation")
RAW_FLOAT_COLUMNS: tuple[str, ...] = (
    "start_lat",
    "start_lon",
    "end_lat",
    "end_lon",
    "distance_km",
)

# Regex patterns (Spark/Java regex syntax) matching Phase 2 normalizers exactly
_DUR_SINGLE_RE = r"^\s*(\d+)\s*(?:days?|d)?\s*$"
_DUR_RANGE_RE = r"^\s*(\d+)\s*(?:days?|d)?\s*[-–—−to]+\s*(\d+)\s*(?:days?|d)?\s*$"

_COST_SINGLE_RE = r"(?i)^\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*$"
_COST_RANGE_RE = (
    r"(?i)^\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*"
    r"[-–—−]\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*$"
)

_SEASON_RANGE_RE = r"^\s*([A-Za-z]+)\s*[-–—−]\s*([A-Za-z]+)\s*$"
_SEASON_SINGLE_RE = r"^\s*([A-Za-z]+)\s*$"
_ALL_YEAR_TOKENS = ("all year", "all-year", "year round", "year-round", "all seasons")

_ORDERED_SILVER_COLUMNS: list[str] = [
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
    "max_altitude_m",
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
    "is_start_in_uttarakhand_bbox",
    "is_end_in_uttarakhand_bbox",
    "distance_category",
    "duration_category",
    "difficulty_category",
    "altitude_category",
    "region_zone",
    "region_method",
    "has_needs_verification",
    "missing_field_count",
    "missing_fields",
    "source_file",
    "source_sha256",
    "ingested_at_utc",
    "pipeline_version",
]


def _is_missing_expr(col_expr: Column) -> Column:
    """True when a raw string column is NULL, empty, or a known missing token."""
    return col_expr.isNull() | F.lower(F.trim(col_expr)).isin(*MISSING_TOKENS)


def _clean_str_expr(col_expr: Column) -> Column:
    """Collapse internal/surrounding whitespace while turning missing tokens to NULL."""
    return F.when(_is_missing_expr(col_expr), F.lit(None).cast("string")).otherwise(
        F.regexp_replace(F.trim(col_expr), r"\s+", " ")
    )


def _parse_int_expr(col_expr: Column) -> Column:
    """Safely parse integer strings (stripping commas, rejecting non-integers)."""
    no_commas = F.regexp_replace(F.trim(col_expr), ",", "")
    return (
        F.when(_is_missing_expr(col_expr), F.lit(None).cast("int"))
        .when(
            no_commas.rlike(r"^[+-]?\d+(?:\.0+)?$"),
            F.regexp_replace(no_commas, r"\.0+$", "").cast("int"),
        )
        .otherwise(F.lit(None).cast("int"))
    )


def _parse_double_expr(col_expr: Column) -> Column:
    """Safely parse floating-point strings (stripping commas, non-numeric -> NULL)."""
    no_commas = F.regexp_replace(F.trim(col_expr), ",", "")
    return (
        F.when(_is_missing_expr(col_expr), F.lit(None).cast("double"))
        .when(
            no_commas.rlike(r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$"),
            no_commas.cast("double"),
        )
        .otherwise(F.lit(None).cast("double"))
    )


def _month_map_expr(kind: str) -> Column:
    """Build a Spark literal map from lower-case month tokens to label or index."""
    kv: list[Column] = []
    for key, (label, idx) in MONTH_ORDER.items():
        kv.append(F.lit(key))
        kv.append(F.lit(label if kind == "label" else idx))
    return F.create_map(*kv)


def load_raw_bronze_csv(spark: SparkSession, raw_csv_path: Path | str) -> DataFrame:
    """Read the immutable Raw Bronze CSV strictly as strings (preserving placeholders).

    Supports both local filesystem paths and ``s3://`` URIs resolved by ``StorageConfig``.
    """
    path_str = str(raw_csv_path)
    if not path_str.startswith(("s3://", "s3a://")):
        resolved = Path(raw_csv_path).resolve()
        if not resolved.is_file():
            raise FileNotFoundError(f"Raw Bronze CSV not found: {resolved}")
        path_str = str(resolved)

    df = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .option("nullValue", "\x00__NEVER_NULL__\x00")
        .option("escape", '"')
        .option("multiLine", "false")
        .csv(path_str)
    )
    logger.info("Loaded Raw Bronze CSV strictly as strings from %s", path_str)
    return df


def _apply_duration_parsing(df: DataFrame, raw_col: str = "_raw_duration_days") -> DataFrame:
    raw = F.col(raw_col)
    is_miss = _is_missing_expr(raw)
    is_single = raw.rlike(_DUR_SINGLE_RE)
    is_range = raw.rlike(_DUR_RANGE_RE)

    s_val = F.regexp_extract(raw, _DUR_SINGLE_RE, 1).cast("int")
    r_min = F.regexp_extract(raw, _DUR_RANGE_RE, 1).cast("int")
    r_max = F.regexp_extract(raw, _DUR_RANGE_RE, 2).cast("int")

    dur_min = (
        F.when(is_miss, F.lit(None).cast("int"))
        .when(is_single, s_val)
        .when(is_range, r_min)
        .otherwise(F.lit(None).cast("int"))
    )
    dur_max = (
        F.when(is_miss, F.lit(None).cast("int"))
        .when(is_single, s_val)
        .when(is_range, r_max)
        .otherwise(F.lit(None).cast("int"))
    )
    dur_mid = F.when(
        dur_min.isNotNull() & dur_max.isNotNull(),
        (dur_min + dur_max) / F.lit(2.0),
    ).otherwise(F.lit(None).cast("double"))

    dur_parse_err = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_single | is_range, F.lit(None).cast("string"))
        .otherwise(F.concat(F.lit("unparseable_duration:"), F.trim(raw)))
    )
    return (
        df.withColumn("duration_days", _clean_str_expr(raw))
        .withColumn("duration_min_days", dur_min)
        .withColumn("duration_max_days", dur_max)
        .withColumn("duration_mid_days", dur_mid)
        .withColumn("_parse_err_duration", dur_parse_err)
    )


def _apply_cost_parsing(df: DataFrame, raw_col: str = "_raw_approx_cost") -> DataFrame:
    raw = F.col(raw_col)
    is_miss = _is_missing_expr(raw)
    is_single = raw.rlike(_COST_SINGLE_RE)
    is_range = raw.rlike(_COST_RANGE_RE)

    s_num = F.round(
        F.regexp_replace(F.regexp_extract(raw, _COST_SINGLE_RE, 1), ",", "").cast("double"),
        0,
    ).cast("int")
    r_min = F.round(
        F.regexp_replace(F.regexp_extract(raw, _COST_RANGE_RE, 1), ",", "").cast("double"),
        0,
    ).cast("int")
    r_max = F.round(
        F.regexp_replace(F.regexp_extract(raw, _COST_RANGE_RE, 2), ",", "").cast("double"),
        0,
    ).cast("int")

    cost_min = (
        F.when(is_miss, F.lit(None).cast("int"))
        .when(is_range, r_min)
        .when(is_single, s_num)
        .otherwise(F.lit(None).cast("int"))
    )
    cost_max = (
        F.when(is_miss, F.lit(None).cast("int"))
        .when(is_range, r_max)
        .when(is_single, s_num)
        .otherwise(F.lit(None).cast("int"))
    )
    cost_mid = F.when(
        cost_min.isNotNull() & cost_max.isNotNull(),
        (cost_min + cost_max) / F.lit(2.0),
    ).otherwise(F.lit(None).cast("double"))

    cost_parse_err = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_single | is_range, F.lit(None).cast("string"))
        .otherwise(F.concat(F.lit("unparseable_cost:"), F.trim(raw)))
    )
    return (
        df.withColumn("approx_cost", _clean_str_expr(raw))
        .withColumn("cost_min_inr", cost_min)
        .withColumn("cost_max_inr", cost_max)
        .withColumn("cost_mid_inr", cost_mid)
        .withColumn("_parse_err_cost", cost_parse_err)
    )


def _apply_season_parsing(df: DataFrame, raw_col: str = "_raw_best_season") -> DataFrame:
    raw = F.col(raw_col)
    is_miss = _is_missing_expr(raw)
    compact = F.lower(F.regexp_replace(F.trim(raw), r"\s+", " "))
    is_all_year = compact.isin(*_ALL_YEAR_TOKENS)

    label_map = _month_map_expr("label")
    index_map = _month_map_expr("index")

    r_start_key = F.lower(F.regexp_extract(raw, _SEASON_RANGE_RE, 1))
    r_end_key = F.lower(F.regexp_extract(raw, _SEASON_RANGE_RE, 2))
    r_start_lbl = label_map[r_start_key]
    r_end_lbl = label_map[r_end_key]
    r_start_idx = index_map[r_start_key]
    r_end_idx = index_map[r_end_key]
    is_valid_range = raw.rlike(_SEASON_RANGE_RE) & r_start_idx.isNotNull() & r_end_idx.isNotNull()

    s_key = F.lower(F.regexp_extract(raw, _SEASON_SINGLE_RE, 1))
    s_lbl = label_map[s_key]
    is_valid_single = raw.rlike(_SEASON_SINGLE_RE) & s_lbl.isNotNull()

    range_active_months = F.when(
        r_end_idx >= r_start_idx,
        r_end_idx - r_start_idx + F.lit(1),
    ).otherwise(F.lit(12) - r_start_idx + F.lit(1) + r_end_idx)

    best_std = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_all_year, F.lit("All year"))
        .when(is_valid_range, F.concat(r_start_lbl, F.lit("–"), r_end_lbl))
        .when(is_valid_single, s_lbl)
        .otherwise(F.trim(raw))
    )
    season_type = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_all_year, F.lit("all_year"))
        .when(is_valid_range, F.lit("month_range"))
        .when(is_valid_single, F.lit("single_month"))
        .otherwise(F.lit("unclassified"))
    )
    start_month = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_all_year, F.lit("Jan"))
        .when(is_valid_range, r_start_lbl)
        .when(is_valid_single, s_lbl)
        .otherwise(F.lit(None).cast("string"))
    )
    end_month = (
        F.when(is_miss, F.lit(None).cast("string"))
        .when(is_all_year, F.lit("Dec"))
        .when(is_valid_range, r_end_lbl)
        .when(is_valid_single, s_lbl)
        .otherwise(F.lit(None).cast("string"))
    )
    active_count = (
        F.when(is_miss, F.lit(None).cast("int"))
        .when(is_all_year, F.lit(12))
        .when(is_valid_range, range_active_months.cast("int"))
        .when(is_valid_single, F.lit(1))
        .otherwise(F.lit(None).cast("int"))
    )
    season_parse_err = (
        F.when(is_miss | is_all_year | is_valid_range | is_valid_single, F.lit(None).cast("string"))
        .otherwise(F.concat(F.lit("unrecognized_season_format:"), F.trim(raw)))
    )

    return (
        df.withColumn("best_season", _clean_str_expr(raw))
        .withColumn("best_season_std", best_std)
        .withColumn("season_type", season_type)
        .withColumn("season_start_month", start_month)
        .withColumn("season_end_month", end_month)
        .withColumn("season_active_month_count", active_count)
        .withColumn("_parse_err_season", season_parse_err)
    )


def _apply_derived_columns(df: DataFrame) -> DataFrame:
    """Attach elevation, coordinate, category, and coordinate-bbox region columns."""
    df = df.withColumn(
        "elevation_gain_m",
        F.when(
            F.col("start_elevation").isNotNull() & F.col("end_elevation").isNotNull(),
            (F.col("end_elevation") - F.col("start_elevation")).cast("int"),
        ).otherwise(F.lit(None).cast("int")),
    ).withColumn(
        "is_negative_elevation_change",
        F.when(
            F.col("start_elevation").isNull() | F.col("end_elevation").isNull(),
            F.lit(None).cast("boolean"),
        ).otherwise(F.col("end_elevation") < F.col("start_elevation")),
    ).withColumn(
        "max_altitude_m",
        F.when(
            F.col("start_elevation").isNull() & F.col("end_elevation").isNull(),
            F.lit(None).cast("int"),
        ).otherwise(F.greatest(F.col("start_elevation"), F.col("end_elevation")).cast("int")),
    )

    df = df.withColumn(
        "has_valid_start_coords",
        (
            F.col("start_lat").isNotNull()
            & F.col("start_lon").isNotNull()
            & (F.col("start_lat") >= -90.0)
            & (F.col("start_lat") <= 90.0)
            & (F.col("start_lon") >= -180.0)
            & (F.col("start_lon") <= 180.0)
        ),
    ).withColumn(
        "has_valid_end_coords",
        (
            F.col("end_lat").isNotNull()
            & F.col("end_lon").isNotNull()
            & (F.col("end_lat") >= -90.0)
            & (F.col("end_lat") <= 90.0)
            & (F.col("end_lon") >= -180.0)
            & (F.col("end_lon") <= 180.0)
        ),
    ).withColumn(
        "is_start_in_uttarakhand_bbox",
        F.when(
            F.col("start_lat").isNull() | F.col("start_lon").isNull(),
            F.lit(None).cast("boolean"),
        ).otherwise(
            (F.col("start_lat") >= UK_LAT_MIN)
            & (F.col("start_lat") <= UK_LAT_MAX)
            & (F.col("start_lon") >= UK_LON_MIN)
            & (F.col("start_lon") <= UK_LON_MAX)
        ),
    ).withColumn(
        "is_end_in_uttarakhand_bbox",
        F.when(
            F.col("end_lat").isNull() | F.col("end_lon").isNull(),
            F.lit(None).cast("boolean"),
        ).otherwise(
            (F.col("end_lat") >= UK_LAT_MIN)
            & (F.col("end_lat") <= UK_LAT_MAX)
            & (F.col("end_lon") >= UK_LON_MIN)
            & (F.col("end_lon") <= UK_LON_MAX)
        ),
    )

    df = df.withColumn(
        "distance_category",
        F.when(F.col("distance_km").isNull(), F.lit(None).cast("string"))
        .when(F.col("distance_km") < 10.0, F.lit("Short (<10 km)"))
        .when(F.col("distance_km") < 30.0, F.lit("Medium (10–30 km)"))
        .when(F.col("distance_km") < 60.0, F.lit("Long (30–60 km)"))
        .otherwise(F.lit("Ultra (60+ km)")),
    ).withColumn(
        "duration_category",
        F.when(F.col("duration_mid_days").isNull(), F.lit(None).cast("string"))
        .when(F.col("duration_mid_days") <= 1.0, F.lit("Day Trek (<=1 day)"))
        .when(F.col("duration_mid_days") <= 3.0, F.lit("Weekend (2–3 days)"))
        .when(F.col("duration_mid_days") <= 6.0, F.lit("Short Multi-Day (4–6 days)"))
        .otherwise(F.lit("Expedition (7+ days)")),
    ).withColumn(
        "difficulty_category",
        F.when(F.col("difficulty").isNull(), F.lit(None).cast("string"))
        .when(F.col("difficulty").isin("Easy", "Easy-Moderate"), F.lit("Beginner"))
        .when(
            F.col("difficulty").isin("Moderate", "Moderate-Difficult"),
            F.lit("Intermediate"),
        )
        .when(F.col("difficulty") == "Difficult", F.lit("Advanced"))
        .when(
            F.col("difficulty").isin("Very Difficult", "Extreme"),
            F.lit("Extreme/Technical"),
        )
        .otherwise(F.lit("Unclassified")),
    ).withColumn(
        "altitude_category",
        F.when(F.col("max_altitude_m").isNull(), F.lit(None).cast("string"))
        .when(F.col("max_altitude_m") < 2500, F.lit("Low Altitude (<2500 m)"))
        .when(F.col("max_altitude_m") < 3500, F.lit("Mid Altitude (2500–3500 m)"))
        .when(F.col("max_altitude_m") < 4500, F.lit("High Altitude (3500–4500 m)"))
        .otherwise(F.lit("Extreme Altitude (>=4500 m)")),
    )

    df = df.withColumn(
        "region_zone",
        F.when(
            F.col("start_lat").isNull() | F.col("start_lon").isNull(),
            F.lit(None).cast("string"),
        )
        .when(F.col("start_lon") >= 79.9, F.lit("Eastern Kumaon (High Himalaya)"))
        .when(
            (F.col("start_lat") < 29.8) & (F.col("start_lon") >= 79.3),
            F.lit("Kumaon Hills & Lakes"),
        )
        .when(
            (F.col("start_lat") < 30.0) & (F.col("start_lon") < 79.3),
            F.lit("Garhwal Foothills"),
        )
        .when(F.col("start_lon") >= 78.8, F.lit("Central & Upper Garhwal"))
        .otherwise(F.lit("Western Garhwal")),
    ).withColumn(
        "region_method",
        F.when(F.col("region_zone").isNull(), F.lit(None).cast("string")).otherwise(
            F.lit(REGION_METHOD)
        ),
    )
    return df


def transform_raw_to_silver(
    raw_df: DataFrame,
    source_file: str,
    source_sha256: str,
    ingested_at_utc: str,
) -> tuple[DataFrame, list[dict[str, str]]]:
    """Transform header-validated string Bronze DataFrame into typed Silver DataFrame.

    Returns ``(silver_df, parse_issues)`` where ``parse_issues`` captures any
    non-missing raw values that could not be parsed cleanly into typed fields.
    """
    available_source_cols = [c for c in SOURCE_COLUMNS if c in raw_df.columns]

    # Snapshot raw string columns for missingness & parse-issue auditing
    df = raw_df
    for col_name in ("duration_days", "approx_cost", "best_season"):
        if col_name in df.columns:
            df = df.withColumn(f"_raw_{col_name}", F.col(col_name))

    # Track placeholder ('needs_verification') & missing fields across the 16 source cols
    missing_flags = [
        F.when(_is_missing_expr(F.col(c)), F.lit(c)).otherwise(F.lit(None).cast("string"))
        for c in available_source_cols
    ]
    missing_counts = [
        F.when(_is_missing_expr(F.col(c)), F.lit(1)).otherwise(F.lit(0))
        for c in available_source_cols
    ]
    placeholder_flags = [
        F.lower(F.trim(F.coalesce(F.col(c), F.lit("")))) == F.lit("needs_verification")
        for c in available_source_cols
    ]
    any_placeholder = placeholder_flags[0]
    for cond in placeholder_flags[1:]:
        any_placeholder = any_placeholder | cond

    missing_count_expr = missing_counts[0]
    for cnt in missing_counts[1:]:
        missing_count_expr = missing_count_expr + cnt

    missing_fields_str = F.concat_ws(";", F.array(*missing_flags))

    # Preserve raw text for parse-error audit on numeric columns
    parse_issues: list[dict[str, str]] = []
    for col_name in (*RAW_INT_COLUMNS, *RAW_FLOAT_COLUMNS):
        if col_name not in df.columns:
            continue
        raw_expr = F.col(col_name)
        is_int = col_name in RAW_INT_COLUMNS
        parsed = _parse_int_expr(raw_expr) if is_int else _parse_double_expr(raw_expr)
        bad_rows = (
            df.filter((~_is_missing_expr(raw_expr)) & parsed.isNull())
            .select(F.col("trek_id").alias("tid"), raw_expr.alias("bad_val"))
            .collect()
        )
        for row in bad_rows:
            parse_issues.append(
                {
                    "trek_id": str(row["tid"]).strip() if row["tid"] is not None else "NULL",
                    "column": col_name,
                    "rule": f"invalid_{'int' if is_int else 'float'}:{row['bad_val']}",
                    "value": str(row["bad_val"]),
                    "severity": "error",
                }
            )

    # Apply cleaning & typing
    df = df.withColumn("has_needs_verification", any_placeholder)
    df = df.withColumn("missing_field_count", missing_count_expr.cast("int"))
    df = df.withColumn(
        "missing_fields",
        F.when(missing_fields_str == "", F.lit(None).cast("string")).otherwise(missing_fields_str),
    )

    for col_name in RAW_TEXT_COLUMNS:
        if col_name in df.columns:
            df = df.withColumn(col_name, _clean_str_expr(F.col(col_name)))

    for col_name in RAW_INT_COLUMNS:
        if col_name in df.columns:
            df = df.withColumn(col_name, _parse_int_expr(F.col(col_name)))

    for col_name in RAW_FLOAT_COLUMNS:
        if col_name in df.columns:
            df = df.withColumn(col_name, _parse_double_expr(F.col(col_name)))

    df = _apply_duration_parsing(df, "_raw_duration_days")
    df = _apply_cost_parsing(df, "_raw_approx_cost")
    df = _apply_season_parsing(df, "_raw_best_season")

    # Collect parse issues from duration / cost / season parsers
    for err_col, src_col in (
        ("_parse_err_duration", "duration_days"),
        ("_parse_err_cost", "approx_cost"),
        ("_parse_err_season", "best_season"),
    ):
        err_rows = (
            df.filter(F.col(err_col).isNotNull())
            .select("trek_id", src_col, err_col)
            .collect()
        )
        for row in err_rows:
            parse_issues.append(
                {
                    "trek_id": str(row["trek_id"]) if row["trek_id"] is not None else "NULL",
                    "column": src_col,
                    "rule": str(row[err_col]),
                    "value": "" if row[src_col] is None else str(row[src_col]),
                    "severity": "error",
                }
            )

    df = _apply_derived_columns(df)

    # Lineage metadata
    df = (
        df.withColumn("source_file", F.lit(source_file))
        .withColumn("source_sha256", F.lit(source_sha256))
        .withColumn("ingested_at_utc", F.lit(ingested_at_utc))
        .withColumn("pipeline_version", F.lit(PIPELINE_VERSION))
    )

    silver_df = df.select([c for c in _ORDERED_SILVER_COLUMNS if c in df.columns])
    return silver_df, parse_issues


def attach_duplicate_groups_and_quality_status(
    silver_df: DataFrame,
    near_duplicate_details: list[dict[str, object]],
    invalid_values: list[dict[str, object]],
) -> DataFrame:
    """Attach non-destructive ``potential_duplicate_group`` and ``quality_status`` columns."""
    pairs = [
        (int(item["trek_id_a"]), int(item["trek_id_b"]))
        for item in near_duplicate_details
        if item.get("trek_id_a") is not None and item.get("trek_id_b") is not None
    ]
    group_map = build_duplicate_group_map(pairs)

    if group_map:
        kv: list[Column] = []
        for tid, label in sorted(group_map.items()):
            kv.append(F.lit(tid))
            kv.append(F.lit(label))
        group_col = F.create_map(*kv)[F.col("trek_id")]
    else:
        group_col = F.lit(None).cast("string")

    invalid_ids = sorted(
        {
            int(item["trek_id"])
            for item in invalid_values
            if item.get("severity") == "error" and str(item.get("trek_id", "")).isdigit()
        }
    )

    if invalid_ids:
        status_col = (
            F.when(F.col("trek_id").isin(*invalid_ids), F.lit("quarantined"))
            .when(
                F.col("has_needs_verification") | (F.col("missing_field_count") > 0),
                F.lit("accepted_with_warnings"),
            )
            .otherwise(F.lit("accepted"))
        )
    else:
        status_col = F.when(
            F.col("has_needs_verification") | (F.col("missing_field_count") > 0),
            F.lit("accepted_with_warnings"),
        ).otherwise(F.lit("accepted"))

    return silver_df.withColumn("potential_duplicate_group", group_col).withColumn(
        "quality_status", status_col
    )


def build_trek_summary_spark(
    spark: SparkSession,
    silver_df: DataFrame,
    completeness_pct: float,
) -> DataFrame:
    """Build KPI summary table in PySpark across overview/distance/elevation/duration/cost/dims."""
    agg_row = silver_df.agg(
        F.count(F.lit(1)).alias("total_treks"),
        F.sum(F.when(F.col("has_valid_start_coords"), 1).otherwise(0)).alias(
            "records_with_valid_start_coords"
        ),
        F.sum(F.when(F.col("has_valid_end_coords"), 1).otherwise(0)).alias(
            "records_with_valid_end_coords"
        ),
        F.sum(F.when(F.col("has_needs_verification"), 1).otherwise(0)).alias(
            "records_with_needs_verification"
        ),
        F.sum(F.when(F.col("is_negative_elevation_change") == True, 1).otherwise(0)).alias(  # noqa: E712
            "negative_elevation_change_count"
        ),
        F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        F.round(F.min("distance_km"), 2).alias("min_distance_km"),
        F.round(F.max("distance_km"), 2).alias("max_distance_km"),
        F.round(F.avg("elevation_gain_m"), 2).alias("avg_elevation_gain_m"),
        F.round(F.min("elevation_gain_m"), 2).alias("min_elevation_gain_m"),
        F.round(F.max("elevation_gain_m"), 2).alias("max_elevation_gain_m"),
        F.round(F.max("max_altitude_m"), 2).alias("max_altitude_m"),
        F.round(F.max("start_elevation"), 2).alias("max_start_elevation_m"),
        F.round(F.max("end_elevation"), 2).alias("max_end_elevation_m"),
        F.count("elevation_gain_m").alias("records_with_elevation_gain"),
        F.round(F.avg("duration_min_days"), 2).alias("avg_duration_min_days"),
        F.round(F.avg("duration_max_days"), 2).alias("avg_duration_max_days"),
        F.round(F.avg("duration_mid_days"), 2).alias("avg_duration_mid_days"),
        F.round(F.avg("cost_min_inr"), 2).alias("avg_cost_min_inr"),
        F.round(F.avg("cost_max_inr"), 2).alias("avg_cost_max_inr"),
        F.round(F.avg("cost_mid_inr"), 2).alias("avg_cost_mid_inr"),
    ).collect()[0]

    def _flt(value: object) -> float | None:
        return None if value is None else round(float(value), 2)

    rows: list[tuple[str, str, float | None]] = [
        ("overview", "total_treks", _flt(agg_row["total_treks"])),
        ("overview", "completeness_percentage", round(float(completeness_pct), 2)),
        (
            "overview",
            "records_with_valid_start_coords",
            _flt(agg_row["records_with_valid_start_coords"]),
        ),
        (
            "overview",
            "records_with_valid_end_coords",
            _flt(agg_row["records_with_valid_end_coords"]),
        ),
        (
            "overview",
            "records_with_needs_verification",
            _flt(agg_row["records_with_needs_verification"]),
        ),
        (
            "overview",
            "negative_elevation_change_count",
            _flt(agg_row["negative_elevation_change_count"]),
        ),
        ("distance_km", "avg_distance_km", _flt(agg_row["avg_distance_km"])),
        ("distance_km", "min_distance_km", _flt(agg_row["min_distance_km"])),
        ("distance_km", "max_distance_km", _flt(agg_row["max_distance_km"])),
        ("elevation_m", "avg_elevation_gain_m", _flt(agg_row["avg_elevation_gain_m"])),
        ("elevation_m", "min_elevation_gain_m", _flt(agg_row["min_elevation_gain_m"])),
        ("elevation_m", "max_elevation_gain_m", _flt(agg_row["max_elevation_gain_m"])),
        ("elevation_m", "max_altitude_m", _flt(agg_row["max_altitude_m"])),
        ("elevation_m", "max_start_elevation_m", _flt(agg_row["max_start_elevation_m"])),
        ("elevation_m", "max_end_elevation_m", _flt(agg_row["max_end_elevation_m"])),
        (
            "elevation_m",
            "records_with_elevation_gain",
            _flt(agg_row["records_with_elevation_gain"]),
        ),
        ("duration_days", "avg_duration_min_days", _flt(agg_row["avg_duration_min_days"])),
        ("duration_days", "avg_duration_max_days", _flt(agg_row["avg_duration_max_days"])),
        ("duration_days", "avg_duration_mid_days", _flt(agg_row["avg_duration_mid_days"])),
        ("cost_inr", "avg_cost_min_inr", _flt(agg_row["avg_cost_min_inr"])),
        ("cost_inr", "avg_cost_max_inr", _flt(agg_row["avg_cost_max_inr"])),
        ("cost_inr", "avg_cost_mid_inr", _flt(agg_row["avg_cost_mid_inr"])),
    ]

    for row in (
        silver_df.groupBy(F.coalesce(F.col("difficulty"), F.lit("Unknown")).alias("k"))
        .count()
        .orderBy("k")
        .collect()
    ):
        rows.append(("by_difficulty", str(row["k"]), float(row["count"])))

    for row in (
        silver_df.groupBy(F.coalesce(F.col("category"), F.lit("Unknown")).alias("k"))
        .count()
        .orderBy("k")
        .collect()
    ):
        rows.append(("by_category", str(row["k"]), float(row["count"])))

    for row in (
        silver_df.groupBy(F.coalesce(F.col("region_zone"), F.lit("Unknown")).alias("k"))
        .count()
        .orderBy("k")
        .collect()
    ):
        rows.append(("by_region", str(row["k"]), float(row["count"])))

    return spark.createDataFrame(rows, schema="section string, metric string, value double")


def build_difficulty_analytics_spark(silver_df: DataFrame) -> DataFrame:
    """Aggregate trek counts and stats by difficulty in PySpark."""
    return (
        silver_df.withColumn(
            "difficulty_key", F.coalesce(F.col("difficulty"), F.lit("Unknown"))
        )
        .groupBy("difficulty_key")
        .agg(
            F.count(F.lit(1)).cast("int").alias("trek_count"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
            F.round(F.min("distance_km"), 2).alias("min_distance_km"),
            F.round(F.max("distance_km"), 2).alias("max_distance_km"),
            F.round(F.avg("duration_min_days"), 2).alias("avg_duration_min_days"),
            F.round(F.avg("duration_max_days"), 2).alias("avg_duration_max_days"),
            F.round(F.avg("duration_mid_days"), 2).alias("avg_duration_mid_days"),
            F.round(F.avg("cost_min_inr"), 2).alias("avg_cost_min_inr"),
            F.round(F.avg("cost_max_inr"), 2).alias("avg_cost_max_inr"),
            F.round(F.avg("cost_mid_inr"), 2).alias("avg_cost_mid_inr"),
            F.round(F.avg("elevation_gain_m"), 2).alias("avg_elevation_gain_m"),
            F.max("max_altitude_m").cast("int").alias("max_altitude_m"),
            F.count("distance_km").cast("int").alias("records_with_distance"),
            F.count("cost_min_inr").cast("int").alias("records_with_cost"),
            F.sum(F.when(F.col("has_needs_verification"), 1).otherwise(0))
            .cast("int")
            .alias("needs_verification_count"),
        )
        .withColumnRenamed("difficulty_key", "difficulty")
        .orderBy(F.col("trek_count").desc(), F.col("difficulty").asc())
    )


def build_season_analytics_spark(silver_df: DataFrame) -> DataFrame:
    """Aggregate treks by mutually exclusive standardized season group in PySpark."""
    grouped = (
        silver_df.withColumn(
            "season_key", F.coalesce(F.col("best_season_std"), F.lit("Unknown"))
        )
        .groupBy("season_key")
        .agg(
            F.first("season_type", ignorenulls=True).alias("season_type"),
            F.first("season_start_month", ignorenulls=True).alias("start_month"),
            F.first("season_end_month", ignorenulls=True).alias("end_month"),
            F.first("season_active_month_count", ignorenulls=True)
            .cast("int")
            .alias("active_month_count"),
            F.count(F.lit(1)).cast("int").alias("trek_count"),
            F.sort_array(
                F.collect_list(
                    F.struct(
                        F.col("trek_id").alias("id"),
                        F.col("trek_name").alias("name"),
                    )
                )
            ).alias("_ordered_treks"),
        )
    )

    return (
        grouped.withColumn(
            "trek_ids",
            F.concat_ws(
                ";",
                F.expr(
                    "transform(filter(_ordered_treks, x -> x.id IS NOT NULL), x -> cast(x.id as string))"
                ),
            ),
        )
        .withColumn(
            "trek_names",
            F.concat_ws(
                "; ",
                F.expr("transform(filter(_ordered_treks, x -> x.name IS NOT NULL), x -> x.name)"),
            ),
        )
        .drop("_ordered_treks")
        .withColumnRenamed("season_key", "season")
        .orderBy(F.col("trek_count").desc(), F.col("season").asc())
    )


def build_region_analytics_spark(silver_df: DataFrame) -> DataFrame:
    """Aggregate trek counts and stats by coordinate-derived Uttarakhand region zone."""
    return (
        silver_df.withColumn(
            "region_key", F.coalesce(F.col("region_zone"), F.lit("Unknown"))
        )
        .withColumn(
            "region_method_val",
            F.coalesce(F.col("region_method"), F.lit("missing_start_coordinates")),
        )
        .groupBy("region_key", "region_method_val")
        .agg(
            F.count(F.lit(1)).cast("int").alias("trek_count"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
            F.round(F.min("distance_km"), 2).alias("min_distance_km"),
            F.round(F.max("distance_km"), 2).alias("max_distance_km"),
            F.round(F.avg("elevation_gain_m"), 2).alias("avg_elevation_gain_m"),
            F.max("max_altitude_m").cast("int").alias("max_altitude_m"),
            F.round(F.avg("duration_mid_days"), 2).alias("avg_duration_mid_days"),
            F.round(F.avg("cost_mid_inr"), 2).alias("avg_cost_mid_inr"),
            F.count("distance_km").cast("int").alias("records_with_distance"),
            F.count("cost_min_inr").cast("int").alias("records_with_cost"),
            F.sum(F.when(F.col("has_needs_verification"), 1).otherwise(0))
            .cast("int")
            .alias("needs_verification_count"),
        )
        .withColumnRenamed("region_key", "region_zone")
        .withColumnRenamed("region_method_val", "region_method")
        .orderBy(F.col("trek_count").desc(), F.col("region_zone").asc())
    )


__all__ = [
    "REGION_METHOD",
    "REGION_RULE_DEFINITIONS",
    "attach_duplicate_groups_and_quality_status",
    "build_difficulty_analytics_spark",
    "build_region_analytics_spark",
    "build_season_analytics_spark",
    "build_trek_summary_spark",
    "load_raw_bronze_csv",
    "transform_raw_to_silver",
]
