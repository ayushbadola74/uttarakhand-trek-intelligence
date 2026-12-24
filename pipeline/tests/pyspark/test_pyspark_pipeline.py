"""Automated tests for consolidated Phase 3.5 independent PySpark pipeline."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType

from pipeline.pyspark.quality_checks import (
    compute_null_profile,
    detect_duplicates_spark,
    validate_business_rules,
)
from pipeline.pyspark.run_pyspark_pipeline import run_pyspark_pipeline
from pipeline.pyspark.schemas import (
    SOURCE_COLUMNS,
    validate_raw_header_contract,
)
from pipeline.pyspark.transformations import (
    attach_duplicate_groups_and_quality_status,
    build_difficulty_analytics_spark,
    build_region_analytics_spark,
    build_season_analytics_spark,
    build_trek_summary_spark,
    load_raw_bronze_csv,
    transform_raw_to_silver,
)
from pipeline.schemas.trek_contract import compute_file_sha256

PROJECT_ROOT = Path(__file__).resolve().parents[3]
RAW_CSV = PROJECT_ROOT / "pipeline" / "data" / "raw" / "treks" / "Trek_100.csv"
ARCHIVE_DIR = PROJECT_ROOT / "pipeline" / "data" / "archive" / "phase2_pandas"
PANDAS_DQ_JSON = PROJECT_ROOT / "pipeline" / "data_quality" / "reports" / "data_quality_report.json"
BASELINE_RAW_SHA256 = "D90A72141D8AB5EAA710714A3487D9E545CB5560203A9083FB31AC0EE9A6F8B4"


def _build_silver(spark: SparkSession):
    raw_df = load_raw_bronze_csv(spark, RAW_CSV)
    std_df, header_check = validate_raw_header_contract(raw_df, expected_columns=SOURCE_COLUMNS)
    assert header_check["is_valid"] is True
    silver_base, parse_issues = transform_raw_to_silver(
        std_df,
        source_file="pipeline/data/raw/treks/Trek_100.csv",
        source_sha256=BASELINE_RAW_SHA256,
        ingested_at_utc="2026-12-25T00:00:00+00:00",
    )
    rules = validate_business_rules(silver_base, parse_issues=parse_issues)
    dups = detect_duplicates_spark(silver_base)
    silver = attach_duplicate_groups_and_quality_status(
        silver_base,
        near_duplicate_details=dups["near_duplicate_details"],
        invalid_values=rules["invalid_values"],
    )
    return silver, parse_issues, rules, dups


def test_production_pyspark_imports_without_pandas() -> None:
    """Verify production PySpark modules do not import Pandas at module load time."""
    code = (
        "import sys; "
        "import pipeline.pyspark.run_pyspark_pipeline; "
        "assert 'pandas' not in sys.modules, 'pandas was unexpectedly imported!'"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_load_raw_bronze_csv_and_header_contract(spark: SparkSession) -> None:
    raw_df = load_raw_bronze_csv(spark, RAW_CSV)
    assert raw_df.count() == 100
    std_df, check = validate_raw_header_contract(raw_df, expected_columns=SOURCE_COLUMNS)
    assert check["is_valid"] is True
    assert check["missing_columns"] == []
    assert check["unexpected_columns"] == []
    assert list(std_df.columns) == list(SOURCE_COLUMNS)

    # Raw placeholder token must remain uncoerced before Silver transform
    row_55 = std_df.filter(F.col("trek_id") == "55").collect()[0]
    assert row_55["end_lat"] == "needs_verification"


def test_raw_header_contract_flags_missing_and_unexpected(spark: SparkSession) -> None:
    bad_df = spark.createDataFrame([("1", "Test", "x")], schema="`Trek ID` string, `Trek Name` string, `Extra Col` string")
    std_df, check = validate_raw_header_contract(bad_df, expected_columns=SOURCE_COLUMNS)
    assert check["is_valid"] is False
    assert "trek_id" in std_df.columns
    assert "category" in check["missing_columns"]
    assert "extra_col" in check["unexpected_columns"]


def test_spark_sql_parsing_edge_cases_and_invalid_detection(spark: SparkSession) -> None:
    rows = [
        (
            "1", "All Year Trek", "Beginner", "A", "30.5", "78.5", "2000",
            "B", "30.6", "78.6", "2500", "10.5", "1–2", "Easy", "All year", "₹2,500–₹4,000",
        ),
        (
            "2", "Wrap Season Trek", "Moderate", "A", "30.5", "78.5", "2200",
            "B", "30.6", "78.6", "3000", "18", "3", "Moderate", "Sep-Jun", "Rs. 5,000",
        ),
        (
            "3", "Single Month Trek", "Beginner", "A", "30.5", "78.5", "1800",
            "B", "30.6", "78.6", "2100", "6", "1", "Easy", "December", "needs_verification",
        ),
        (
            "4", "Bad Data Trek", "Difficult", "A", "95.0", "78.5", "2000",
            "B", "30.6", "-185.0", "2500", "-4.0", "6–4", "Difficult", "Monsoon Special", "free?",
        ),
    ]
    raw_df = spark.createDataFrame(rows, schema=",".join(f"{c} string" for c in SOURCE_COLUMNS))
    silver, parse_issues = transform_raw_to_silver(raw_df, "test.csv", "HASH", "2026-01-01T00:00:00Z")

    r1 = silver.filter(F.col("trek_id") == 1).collect()[0]
    assert (r1["duration_min_days"], r1["duration_max_days"], r1["duration_mid_days"]) == (1, 2, 1.5)
    assert (r1["cost_min_inr"], r1["cost_max_inr"], r1["cost_mid_inr"]) == (2500, 4000, 3250.0)
    assert (r1["best_season_std"], r1["season_type"], r1["season_active_month_count"]) == ("All year", "all_year", 12)

    r2 = silver.filter(F.col("trek_id") == 2).collect()[0]
    assert (r2["best_season_std"], r2["season_active_month_count"]) == ("Sep–Jun", 10)
    assert (r2["cost_min_inr"], r2["cost_max_inr"]) == (5000, 5000)

    r3 = silver.filter(F.col("trek_id") == 3).collect()[0]
    assert (r3["best_season_std"], r3["season_type"], r3["season_active_month_count"]) == ("Dec", "single_month", 1)
    assert r3["cost_min_inr"] is None and r3["has_needs_verification"] is True

    rules = validate_business_rules(silver, parse_issues=parse_issues)
    found_rules = {item["rule"] for item in rules["invalid_values"]}
    assert "latitude_out_of_range" in found_rules
    assert "longitude_out_of_range" in found_rules
    assert "non_positive_distance" in found_rules
    assert "duration_min_gt_max" in found_rules
    assert any(r.startswith("unrecognized_season_format") for r in found_rules)
    assert any(r.startswith("unparseable_cost") for r in found_rules)


def test_data_types_null_preservation_and_derived_columns(spark: SparkSession) -> None:
    silver, parse_issues, rules, _ = _build_silver(spark)
    assert parse_issues == []
    assert rules["invalid_value_count"] == 0

    field_types = {f.name: f.dataType for f in silver.schema.fields}
    assert isinstance(field_types["trek_id"], IntegerType)
    assert isinstance(field_types["elevation_gain_m"], IntegerType)
    assert isinstance(field_types["max_altitude_m"], IntegerType)
    assert isinstance(field_types["distance_km"], DoubleType)
    assert isinstance(field_types["has_valid_start_coords"], BooleanType)
    assert isinstance(field_types["is_negative_elevation_change"], BooleanType)
    assert isinstance(field_types["distance_category"], StringType)

    # Trek 83 must remain NULL across missing raw and derived fields
    trek_83 = silver.filter(F.col("trek_id") == 83).collect()[0]
    assert trek_83["starting_point"] is None
    assert trek_83["start_lat"] is None
    assert trek_83["elevation_gain_m"] is None
    assert trek_83["max_altitude_m"] is None
    assert trek_83["distance_km"] is None
    assert trek_83["distance_category"] is None
    assert trek_83["altitude_category"] is None
    assert trek_83["region_zone"] is None
    assert trek_83["has_needs_verification"] is True
    assert trek_83["missing_field_count"] == 9
    assert trek_83["quality_status"] == "accepted_with_warnings"

    # Trek 92 missing start coords -> region_zone NULL
    trek_92 = silver.filter(F.col("trek_id") == 92).collect()[0]
    assert trek_92["region_zone"] is None
    assert trek_92["has_valid_start_coords"] is False

    # Trek 13 descending trail flagged but accepted
    trek_13 = silver.filter(F.col("trek_id") == 13).collect()[0]
    assert trek_13["elevation_gain_m"] < 0
    assert trek_13["is_negative_elevation_change"] is True
    assert trek_13["max_altitude_m"] == max(trek_13["start_elevation"], trek_13["end_elevation"])

    # Nag Tibba derived categories & UTF-8 preservation
    trek_1 = silver.filter(F.col("trek_id") == 1).collect()[0]
    assert trek_1["approx_cost"] == "₹2,500–₹4,000"
    assert trek_1["distance_category"] == "Medium (10–30 km)"
    assert trek_1["duration_category"] == "Weekend (2–3 days)"
    assert trek_1["difficulty_category"] == "Beginner"
    assert trek_1["altitude_category"] == "Mid Altitude (2500–3500 m)"
    assert trek_1["region_zone"] == "Western Garhwal"
    assert trek_1["quality_status"] == "accepted"

    null_profile = compute_null_profile(silver)
    assert null_profile["total_missing_cells"] == 33
    assert null_profile["completeness_percentage"] == 97.94
    assert null_profile["records_with_needs_verification"] == 12


def test_duplicate_detection_and_group_labels(spark: SparkSession) -> None:
    silver, _, _, dups = _build_silver(spark)
    assert dups["duplicate_trek_id_count"] == 0
    assert dups["exact_full_row_duplicates"] == 0
    assert dups["exact_non_id_duplicates"] == 0
    assert dups["near_duplicate_candidate_count"] == 8
    pairs = set(dups["near_duplicate_pairs"])
    for expected in ("40-57", "44-47", "53-54", "59-60", "63-100", "74-76", "86-88", "93-96"):
        assert expected in pairs

    # Non-destructive: all 100 rows preserved, 16 rows labeled DUP_GRP_XX
    assert silver.count() == 100
    assert silver.filter(F.col("potential_duplicate_group").isNotNull()).count() == 16


def test_aggregations_sum_to_total_records(spark: SparkSession) -> None:
    silver, _, _, _ = _build_silver(spark)
    summary = build_trek_summary_spark(spark, silver, completeness_pct=97.94)
    diff = build_difficulty_analytics_spark(silver)
    season = build_season_analytics_spark(silver)
    region = build_region_analytics_spark(silver)

    total = summary.filter(F.col("metric") == "total_treks").collect()[0]["value"]
    assert int(total) == 100
    assert diff.count() == 7 and diff.agg(F.sum("trek_count")).collect()[0][0] == 100
    assert season.count() == 16 and season.agg(F.sum("trek_count")).collect()[0][0] == 100
    assert region.count() == 6 and region.agg(F.sum("trek_count")).collect()[0][0] == 100


def test_end_to_end_consolidated_pipeline_and_row_level_comparison(
    spark: SparkSession, tmp_path: Path
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    reports_dir = tmp_path / "reports"

    # Run twice to confirm safe repeated overwrite idempotency
    first = run_pyspark_pipeline(
        raw_csv_path=RAW_CSV,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        reports_dir=reports_dir,
        compare_pandas=False,
        spark_session=spark,
    )
    second = run_pyspark_pipeline(
        raw_csv_path=RAW_CSV,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        reports_dir=reports_dir,
        compare_pandas=True,
        pandas_archive_dir=ARCHIVE_DIR,
        pandas_dq_report_json=PANDAS_DQ_JSON,
        spark_session=spark,
    )

    assert first["comparison_status"] == "skipped"
    assert second["status"] == "completed_with_warnings"
    assert second["comparison_status"] == "matched_with_documented_differences"

    parquet_dirs = {
        silver_dir / "treks_silver.parquet": (100, 49),
        gold_dir / "trek_summary.parquet": (39, 3),
        gold_dir / "difficulty_analytics.parquet": (7, 16),
        gold_dir / "season_analytics.parquet": (16, 8),
        gold_dir / "region_analytics.parquet": (6, 13),
    }
    for pq_dir, (expected_rows, expected_cols) in parquet_dirs.items():
        assert pq_dir.is_dir(), f"Missing Parquet dir: {pq_dir}"
        assert (pq_dir / "_SUCCESS").is_file()
        df_back = spark.read.parquet(str(pq_dir))
        assert df_back.count() == expected_rows
        assert len(df_back.columns) == expected_cols

    cmp_json = json.loads((reports_dir / "pandas_vs_pyspark_comparison.json").read_text(encoding="utf-8"))
    assert cmp_json["all_core_metrics_matched"] is True
    assert cmp_json["row_level_silver_comparison"]["matched"] is True
    assert cmp_json["row_level_silver_comparison"]["cell_mismatch_count"] == 0
    assert cmp_json["duplicate_comparison"]["pairs_matched"] is True

    # Immutable Raw Bronze CSV unchanged
    assert compute_file_sha256(RAW_CSV) == BASELINE_RAW_SHA256
