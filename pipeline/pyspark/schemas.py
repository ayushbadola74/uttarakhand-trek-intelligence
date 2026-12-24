"""Explicit PySpark schemas and schema-validation utilities (shared contract)."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from pipeline.schemas.trek_contract import (
    BUSINESS_COLUMNS,
    MISSING_TOKENS,
    SOURCE_COLUMNS,
    UK_LAT_MAX,
    UK_LAT_MIN,
    UK_LON_MAX,
    UK_LON_MIN,
    standardize_column_name,
)

__all__ = [
    "BUSINESS_COLUMNS",
    "MISSING_TOKENS",
    "RAW_TREK_CSV_SCHEMA",
    "SILVER_CSV_SCHEMA",
    "SOURCE_COLUMNS",
    "UK_LAT_MAX",
    "UK_LAT_MIN",
    "UK_LON_MAX",
    "UK_LON_MIN",
    "schema_to_dict",
    "validate_dataframe_schema",
    "validate_raw_header_contract",
]

# Raw Bronze CSV schema: read all 16 columns strictly as strings so placeholders
# like 'needs_verification' are preserved for exact missingness profiling.
RAW_TREK_CSV_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in SOURCE_COLUMNS]
)

# Typed Silver reference schema (40 core columns matching Phase 2 Silver layout)
SILVER_CSV_SCHEMA = StructType(
    [
        StructField("trek_id", IntegerType(), True),
        StructField("trek_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("starting_point", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lon", DoubleType(), True),
        StructField("start_elevation", IntegerType(), True),
        StructField("ending_point", StringType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lon", DoubleType(), True),
        StructField("end_elevation", IntegerType(), True),
        StructField("elevation_gain_m", IntegerType(), True),
        StructField("is_negative_elevation_change", BooleanType(), True),
        StructField("distance_km", DoubleType(), True),
        StructField("duration_days", StringType(), True),
        StructField("duration_min_days", IntegerType(), True),
        StructField("duration_max_days", IntegerType(), True),
        StructField("duration_mid_days", DoubleType(), True),
        StructField("difficulty", StringType(), True),
        StructField("best_season", StringType(), True),
        StructField("best_season_std", StringType(), True),
        StructField("season_type", StringType(), True),
        StructField("season_start_month", StringType(), True),
        StructField("season_end_month", StringType(), True),
        StructField("season_active_month_count", IntegerType(), True),
        StructField("approx_cost", StringType(), True),
        StructField("cost_min_inr", IntegerType(), True),
        StructField("cost_max_inr", IntegerType(), True),
        StructField("cost_mid_inr", DoubleType(), True),
        StructField("has_valid_start_coords", BooleanType(), True),
        StructField("has_valid_end_coords", BooleanType(), True),
        StructField("has_needs_verification", BooleanType(), True),
        StructField("missing_field_count", IntegerType(), True),
        StructField("missing_fields", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("source_sha256", StringType(), True),
        StructField("ingested_at_utc", StringType(), True),
        StructField("pipeline_version", StringType(), True),
        StructField("potential_duplicate_group", StringType(), True),
        StructField("quality_status", StringType(), True),
    ]
)


def schema_to_dict(schema: StructType) -> list[dict[str, Any]]:
    """Serialize a PySpark StructType to a JSON-friendly list of field specs."""
    return [
        {
            "name": field.name,
            "data_type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in schema.fields
    ]


def validate_raw_header_contract(
    df: DataFrame,
    expected_columns: tuple[str, ...] = SOURCE_COLUMNS,
) -> tuple[DataFrame, dict[str, Any]]:
    """Standardize raw CSV column headers to snake_case and validate contract."""
    actual_columns = [str(col) for col in df.columns]
    standardized_columns = [standardize_column_name(col) for col in actual_columns]

    seen: set[str] = set()
    duplicate_columns: list[str] = []
    for col_name in standardized_columns:
        if col_name in seen and col_name not in duplicate_columns:
            duplicate_columns.append(col_name)
        seen.add(col_name)

    expected_set = set(expected_columns)
    actual_set = set(standardized_columns)
    missing_columns = [c for c in expected_columns if c not in actual_set]
    unexpected_columns = [c for c in standardized_columns if c not in expected_set]

    errors: list[str] = []
    warnings: list[str] = []
    if missing_columns:
        errors.append(f"Missing required columns: {missing_columns}")
    if duplicate_columns:
        errors.append(f"Duplicate standardized column names: {duplicate_columns}")
    if unexpected_columns:
        warnings.append(f"Unexpected extra columns detected: {unexpected_columns}")
    if actual_columns != standardized_columns:
        warnings.append("Column headers were standardized to snake_case.")

    renamed_df = df.toDF(*standardized_columns) if not duplicate_columns else df
    is_valid = len(errors) == 0

    return renamed_df, {
        "is_valid": is_valid,
        "expected_column_count": len(expected_columns),
        "actual_column_count": len(actual_columns),
        "expected_columns": list(expected_columns),
        "actual_columns": actual_columns,
        "standardized_columns": standardized_columns,
        "missing_columns": missing_columns,
        "unexpected_columns": unexpected_columns,
        "duplicate_columns": duplicate_columns,
        "errors": errors,
        "warnings": warnings,
    }


def validate_dataframe_schema(
    df: DataFrame,
    expected_schema: StructType = SILVER_CSV_SCHEMA,
) -> dict[str, Any]:
    """Validate that a Spark DataFrame matches ``expected_schema`` names and types."""
    expected_map = {f.name: f.dataType.simpleString() for f in expected_schema.fields}
    actual_map = {f.name: f.dataType.simpleString() for f in df.schema.fields}

    missing_columns = [name for name in expected_map if name not in actual_map]
    unexpected_columns = [name for name in actual_map if name not in expected_map]
    type_mismatches = [
        {
            "column": name,
            "expected_type": expected_map[name],
            "actual_type": actual_map[name],
        }
        for name in expected_map
        if name in actual_map and expected_map[name] != actual_map[name]
    ]

    is_valid = (
        len(missing_columns) == 0
        and len(unexpected_columns) == 0
        and len(type_mismatches) == 0
    )

    return {
        "is_valid": is_valid,
        "expected_column_count": len(expected_map),
        "actual_column_count": len(actual_map),
        "missing_columns": missing_columns,
        "unexpected_columns": unexpected_columns,
        "type_mismatches": type_mismatches,
        "fields": schema_to_dict(df.schema),
    }
