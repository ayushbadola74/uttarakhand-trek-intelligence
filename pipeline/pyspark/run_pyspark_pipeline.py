"""Phase 3.5 entry point: Independent PySpark Medallion Processing Pipeline.

Reads immutable Raw Bronze CSV (``pipeline/data/raw/treks/Trek_100.csv``) directly
via :class:`StorageConfig`, writes canonical Silver & Gold Parquet datasets to
``pipeline/data/{silver,gold}/``, and centralizes reports in
``pipeline/data_quality/reports/``. Zero Pandas runtime dependency in production.

Run from the project root:
    python -m pipeline.pyspark.run_pyspark_pipeline
    python -m pipeline.pyspark.run_pyspark_pipeline --compare-pandas
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from pipeline.config.storage_config import PROJECT_ROOT, load_storage_config
from pipeline.pyspark import PIPELINE_VERSION
from pipeline.pyspark.quality_checks import (
    compute_null_profile,
    detect_duplicates_spark,
    validate_business_rules,
)
from pipeline.pyspark.schemas import (
    SOURCE_COLUMNS,
    schema_to_dict,
    validate_raw_header_contract,
)
from pipeline.pyspark.spark_session import create_spark_session, stop_spark_session
from pipeline.pyspark.transformations import (
    REGION_METHOD,
    REGION_RULE_DEFINITIONS,
    attach_duplicate_groups_and_quality_status,
    build_difficulty_analytics_spark,
    build_region_analytics_spark,
    build_season_analytics_spark,
    build_trek_summary_spark,
    load_raw_bronze_csv,
    transform_raw_to_silver,
)
from pipeline.schemas.trek_contract import (
    compute_file_sha256,
    configure_pipeline_logging,
    write_json,
)

logger = logging.getLogger("pipeline.pyspark.run_pyspark_pipeline")


def _write_parquet(df: Any, target_dir: Path) -> dict[str, Any]:
    """Safely overwrite a Spark Parquet directory and verify non-empty part files."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(target_dir))
    part_files = sorted(
        p.name for p in target_dir.iterdir() if p.is_file() and p.name.endswith(".parquet")
    )
    total_bytes = sum(
        p.stat().st_size for p in target_dir.iterdir() if p.is_file() and p.name.endswith(".parquet")
    )
    return {
        "path": str(target_dir),
        "parquet_part_file_count": len(part_files),
        "parquet_part_files": part_files,
        "has_success_marker": (target_dir / "_SUCCESS").is_file(),
        "total_parquet_bytes": total_bytes,
    }


def _relative_or_abs(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(PROJECT_ROOT)).replace("\\", "/")
    except ValueError:
        return str(path.resolve())


def run_pyspark_pipeline(
    raw_csv_path: Path | None = None,
    silver_dir: Path | None = None,
    gold_dir: Path | None = None,
    reports_dir: Path | None = None,
    compare_pandas: bool = False,
    pandas_archive_dir: Path | None = None,
    pandas_dq_report_json: Path | None = None,
    spark_session: SparkSession | None = None,
) -> dict[str, Any]:
    """Execute the consolidated PySpark Bronze -> Silver -> Gold pipeline."""
    storage = load_storage_config()
    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.perf_counter()

    input_raw = Path(raw_csv_path) if raw_csv_path else storage.raw_trek_csv_path
    out_silver_root = Path(silver_dir) if silver_dir else Path(storage.silver_uri)
    out_gold_root = Path(gold_dir) if gold_dir else Path(storage.gold_uri)
    out_reports_root = Path(reports_dir) if reports_dir else Path(storage.reports_uri)

    archive_root = Path(pandas_archive_dir) if pandas_archive_dir else storage.phase2_archive_dir
    pd_silver_ref = archive_root / "silver" / "treks_cleaned.csv"
    pd_gold_ref = archive_root / "gold"
    pd_dq_ref = (
        Path(pandas_dq_report_json)
        if pandas_dq_report_json
        else Path(storage.reports_uri) / "data_quality_report.json"
    )

    silver_out_dir = out_silver_root / "treks_silver.parquet"
    gold_summary_dir = out_gold_root / "trek_summary.parquet"
    gold_difficulty_dir = out_gold_root / "difficulty_analytics.parquet"
    gold_season_dir = out_gold_root / "season_analytics.parquet"
    gold_region_dir = out_gold_root / "region_analytics.parquet"

    quality_report_path = out_reports_root / "pyspark_quality_report.json"
    execution_report_path = out_reports_root / "pyspark_execution_report.json"
    comparison_report_path = out_reports_root / "pandas_vs_pyspark_comparison.json"

    owns_spark = spark_session is None
    spark = spark_session
    runtime_info: dict[str, Any] = {}

    try:
        if owns_spark:
            spark, runtime_info = create_spark_session(
                app_name="UttarakhandTrekIntelligence-Phase3.5"
            )
        else:
            runtime_info = {
                "app_name": spark.sparkContext.appName,
                "master": spark.sparkContext.master,
                "spark_version": spark.version,
                "reused_external_session": True,
            }

        logger.info("Starting consolidated PySpark pipeline (%s)", PIPELINE_VERSION)

        # 1. Load Raw Bronze CSV directly as strings (never requires Pandas)
        raw_df = load_raw_bronze_csv(spark, input_raw)
        raw_std_df, header_check = validate_raw_header_contract(raw_df, expected_columns=SOURCE_COLUMNS)
        if not header_check["is_valid"]:
            raise ValueError(f"Raw Bronze schema validation failed: {header_check['errors']}")

        input_row_count = int(raw_std_df.count())
        source_sha256 = compute_file_sha256(input_raw)
        source_file_rel = _relative_or_abs(input_raw)

        # 2. Pure Spark SQL cleaning, normalization, typing, derived cols & lineage
        silver_base_df, parse_issues = transform_raw_to_silver(
            raw_df=raw_std_df,
            source_file=source_file_rel,
            source_sha256=source_sha256,
            ingested_at_utc=started_at,
        )
        silver_base_df = silver_base_df.cache()

        # 3. Data-quality & duplicate checks (non-destructive)
        null_profile = compute_null_profile(silver_base_df)
        rule_checks = validate_business_rules(silver_base_df, parse_issues=parse_issues)
        duplicate_checks = detect_duplicates_spark(silver_base_df)

        # 4. Attach duplicate group labels & quality_status
        silver_df = attach_duplicate_groups_and_quality_status(
            silver_df=silver_base_df,
            near_duplicate_details=duplicate_checks["near_duplicate_details"],
            invalid_values=rule_checks["invalid_values"],
        ).cache()

        silver_row_count = int(silver_df.count())
        silver_col_count = len(silver_df.columns)

        # 5. Build Gold analytical DataFrames in PySpark
        summary_df = build_trek_summary_spark(
            spark, silver_df, null_profile["completeness_percentage"]
        )
        difficulty_df = build_difficulty_analytics_spark(silver_df)
        season_df = build_season_analytics_spark(silver_df)
        region_df = build_region_analytics_spark(silver_df)

        # 6. Write canonical Silver & Gold Parquet datasets
        parquet_artifacts = {
            "silver_treks": _write_parquet(silver_df, silver_out_dir),
            "gold_trek_summary": _write_parquet(summary_df, gold_summary_dir),
            "gold_difficulty_analytics": _write_parquet(difficulty_df, gold_difficulty_dir),
            "gold_season_analytics": _write_parquet(season_df, gold_season_dir),
            "gold_region_analytics": _write_parquet(region_df, gold_region_dir),
        }

        # 7. Read Parquet back to verify integrity, schemas, and counts
        silver_back = spark.read.parquet(str(silver_out_dir))
        summary_back = spark.read.parquet(str(gold_summary_dir))
        difficulty_back = spark.read.parquet(str(gold_difficulty_dir))
        season_back = spark.read.parquet(str(gold_season_dir))
        region_back = spark.read.parquet(str(gold_region_dir))

        output_datasets = {
            "silver_treks": {
                "path": _relative_or_abs(silver_out_dir),
                "row_count": int(silver_back.count()),
                "column_count": len(silver_back.columns),
                "schema": schema_to_dict(silver_back.schema),
            },
            "gold_trek_summary": {
                "path": _relative_or_abs(gold_summary_dir),
                "row_count": int(summary_back.count()),
                "column_count": len(summary_back.columns),
                "schema": schema_to_dict(summary_back.schema),
            },
            "gold_difficulty_analytics": {
                "path": _relative_or_abs(gold_difficulty_dir),
                "row_count": int(difficulty_back.count()),
                "column_count": len(difficulty_back.columns),
                "schema": schema_to_dict(difficulty_back.schema),
            },
            "gold_season_analytics": {
                "path": _relative_or_abs(gold_season_dir),
                "row_count": int(season_back.count()),
                "column_count": len(season_back.columns),
                "schema": schema_to_dict(season_back.schema),
            },
            "gold_region_analytics": {
                "path": _relative_or_abs(gold_region_dir),
                "row_count": int(region_back.count()),
                "column_count": len(region_back.columns),
                "schema": schema_to_dict(region_back.schema),
            },
        }

        # 8. Write centralized data-quality report
        quality_report: dict[str, Any] = {
            "pipeline_version": PIPELINE_VERSION,
            "generated_at_utc": started_at,
            "input_raw_csv": source_file_rel,
            "input_sha256": source_sha256,
            "input_schema_validation": header_check,
            "record_counts": {
                "input_rows": input_row_count,
                "output_silver_rows": silver_row_count,
                "output_silver_columns": silver_col_count,
            },
            "null_profile": null_profile,
            "business_rule_checks": rule_checks,
            "duplicate_statistics": duplicate_checks,
            "region_derivation": {
                "method": REGION_METHOD,
                "note": "Trek_100.csv has no explicit region column; region_zone is inferred transparently from start coordinates and remains NULL when coordinates are missing.",
                "rules": REGION_RULE_DEFINITIONS,
            },
        }
        write_json(quality_report_path, quality_report)

        # 9. Optional Pandas reconciliation (lazy import keeps production Pandas-free)
        comparison_report: dict[str, Any] | None = None
        if compare_pandas:
            if pd_silver_ref.is_file() and pd_gold_ref.is_dir() and pd_dq_ref.is_file():
                from pipeline.pyspark.comparison import compare_pandas_and_pyspark

                comparison_report = compare_pandas_and_pyspark(
                    spark_silver_df=silver_back,
                    spark_difficulty_df=difficulty_back,
                    spark_season_df=season_back,
                    spark_quality_report=quality_report,
                    pandas_silver_csv=pd_silver_ref,
                    pandas_gold_dir=pd_gold_ref,
                    pandas_dq_report_json=pd_dq_ref,
                )
                write_json(comparison_report_path, comparison_report)
            else:
                logger.warning(
                    "Skipping Pandas comparison: reference baseline not found under %s",
                    archive_root,
                )

        duration_s = round(time.perf_counter() - t0, 2)
        if rule_checks["invalid_value_count"] > 0:
            status = "completed_with_invalid_records"
        elif comparison_report and not comparison_report["all_core_metrics_matched"]:
            status = "completed_with_comparison_mismatches"
        elif (
            null_profile["records_with_needs_verification"] > 0
            or rule_checks["region_warning_count"] > 0
        ):
            status = "completed_with_warnings"
        else:
            status = "success"

        execution_report: dict[str, Any] = {
            "pipeline_version": PIPELINE_VERSION,
            "status": status,
            "storage_backend": storage.backend,
            "execution_timestamp_utc": started_at,
            "duration_seconds": duration_s,
            "spark_runtime": runtime_info,
            "input": {
                "raw_bronze_csv": source_file_rel,
                "sha256": source_sha256,
                "row_count": input_row_count,
                "column_count": len(header_check["standardized_columns"]),
            },
            "outputs": output_datasets,
            "parquet_artifacts": parquet_artifacts,
            "reports": {
                "pyspark_quality_report": _relative_or_abs(quality_report_path),
                "pyspark_execution_report": _relative_or_abs(execution_report_path),
                "pandas_vs_pyspark_comparison": (
                    _relative_or_abs(comparison_report_path) if comparison_report else None
                ),
            },
            "quality_summary": {
                "completeness_percentage": null_profile["completeness_percentage"],
                "total_missing_cells": null_profile["total_missing_cells"],
                "invalid_value_count": rule_checks["invalid_value_count"],
                "parse_issue_count": rule_checks["parse_issue_count"],
                "region_warning_count": rule_checks["region_warning_count"],
                "duplicate_trek_id_count": duplicate_checks["duplicate_trek_id_count"],
                "exact_full_row_duplicates": duplicate_checks["exact_full_row_duplicates"],
                "near_duplicate_candidate_count": duplicate_checks["near_duplicate_candidate_count"],
                "negative_elevation_change_count": rule_checks["negative_elevation_change"]["count"],
            },
            "comparison_status": (
                comparison_report["overall_status"] if comparison_report else "skipped"
            ),
        }
        write_json(execution_report_path, execution_report)

        silver_df.unpersist()
        silver_base_df.unpersist()

        logger.info(
            "PySpark pipeline finished: status=%s | rows=%d | cols=%d | completeness=%.2f%% | comparison=%s | elapsed=%.2fs",
            status,
            silver_row_count,
            silver_col_count,
            null_profile["completeness_percentage"],
            execution_report["comparison_status"],
            duration_s,
        )
        return execution_report
    finally:
        if owns_spark:
            stop_spark_session(spark)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the consolidated Uttarakhand Trek Intelligence PySpark pipeline."
    )
    parser.add_argument(
        "--compare-pandas",
        action="store_true",
        help="Reconcile outputs row-by-row against archived Phase 2 Pandas CSV baseline.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_pipeline_logging()
    args = _parse_args(argv)
    try:
        report = run_pyspark_pipeline(compare_pandas=args.compare_pandas)
        if report["status"] in {
            "completed_with_invalid_records",
            "completed_with_comparison_mismatches",
        }:
            return 1
        return 0
    except Exception as exc:
        logger.error("PySpark pipeline failed: %s", exc, exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
