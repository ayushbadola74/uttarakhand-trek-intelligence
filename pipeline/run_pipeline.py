"""Phase 2 entry point: Trek Data Ingestion & Data Quality Pipeline (Pandas).

Run from the project root:
    python -m pipeline.run_pipeline
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from pipeline.config.storage_config import PROJECT_ROOT
from pipeline.data_quality.duplicate_detection import (
    assign_duplicate_groups,
    detect_duplicates,
)
from pipeline.data_quality.quality_checks import (
    build_data_quality_summary_df,
    evaluate_data_quality,
    partition_accepted_and_quarantined,
)
from pipeline.ingestion.csv_loader import load_raw_treks_csv
from pipeline.ingestion.schema_validator import validate_schema
from pipeline.transformations.build_gold import (
    build_difficulty_analytics,
    build_season_analytics,
    build_trek_summary,
)
from pipeline.transformations.clean_trek_data import PIPELINE_VERSION, clean_trek_dataframe

logger = logging.getLogger("pipeline.run_pipeline")

DEFAULT_RAW_CSV = PROJECT_ROOT / "pipeline" / "data" / "raw" / "treks" / "Trek_100.csv"
DEFAULT_SILVER_DIR = PROJECT_ROOT / "pipeline" / "data" / "silver"
DEFAULT_GOLD_DIR = PROJECT_ROOT / "pipeline" / "data" / "gold"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "pipeline" / "data_quality" / "reports"


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False)


def run_pipeline(
    raw_csv_path: Optional[Path] = None,
    silver_dir: Optional[Path] = None,
    gold_dir: Optional[Path] = None,
    reports_dir: Optional[Path] = None,
) -> dict[str, Any]:
    """Execute the full Phase 2 ingestion, quality, Silver, and Gold pipeline.

    Returns the structured ``data_quality_report`` dictionary.
    """
    started_at = datetime.now(timezone.utc).isoformat()
    source_path = Path(raw_csv_path) if raw_csv_path else DEFAULT_RAW_CSV
    out_silver_dir = Path(silver_dir) if silver_dir else DEFAULT_SILVER_DIR
    out_gold_dir = Path(gold_dir) if gold_dir else DEFAULT_GOLD_DIR
    out_reports_dir = Path(reports_dir) if reports_dir else DEFAULT_REPORTS_DIR

    # Safe directory creation (never touches Raw source file)
    out_silver_dir.mkdir(parents=True, exist_ok=True)
    out_gold_dir.mkdir(parents=True, exist_ok=True)
    out_reports_dir.mkdir(parents=True, exist_ok=True)

    logger.info("Starting Uttarakhand Trek Intelligence Phase 2 Pipeline (%s)", PIPELINE_VERSION)

    # 1. Load Raw CSV (read-only, strictly as strings)
    raw_df, source_meta = load_raw_treks_csv(source_path)

    # 2. Schema validation & column header standardization
    raw_std_df, schema_result = validate_schema(raw_df)
    if not schema_result.is_valid:
        report: dict[str, Any] = {
            "pipeline_version": PIPELINE_VERSION,
            "execution_timestamp_utc": started_at,
            "status": "failed_schema_validation",
            "source_file": source_meta,
            "total_records": int(source_meta["row_count"]),
            "total_columns": int(source_meta["column_count"]),
            "schema_validation": schema_result.to_dict(),
            "records_processed": 0,
            "records_accepted": 0,
            "records_quarantined": 0,
        }
        _write_json(out_reports_dir / "data_quality_report.json", report)
        raise ValueError(f"Schema validation failed: {'; '.join(schema_result.errors)}")

    # Relative path for clean lineage metadata when inside project root
    resolved_src = Path(str(source_meta["source_path"])).resolve()
    try:
        lineage_source_file = str(resolved_src.relative_to(PROJECT_ROOT)).replace("\\", "/")
    except ValueError:
        lineage_source_file = str(resolved_src)

    # 3. Clean, type, derive, and normalize records into Silver shape
    silver_raw_df, parse_issues = clean_trek_dataframe(
        raw_df=raw_std_df,
        source_file=lineage_source_file,
        source_sha256=str(source_meta["sha256"]),
        ingested_at_utc=started_at,
    )

    # 4. Data-quality checks (missingness, invalid values, elevation review)
    dq_results = evaluate_data_quality(
        raw_std_df=raw_std_df,
        silver_df=silver_raw_df,
        parse_issues=parse_issues,
    )

    # 5. Duplicate & near-duplicate route detection (non-destructive)
    dup_results = detect_duplicates(silver_raw_df)
    silver_with_dups = assign_duplicate_groups(silver_raw_df, dup_results["candidates_df"])

    # 6. Quarantine split (never silently discard invalid records)
    accepted_df, quarantined_df = partition_accepted_and_quarantined(
        silver_with_dups,
        dq_results["invalid_values"],
    )

    # 7. Write Silver layer (UTF-8 CSV with empty strings for nulls)
    silver_csv_path = out_silver_dir / "treks_cleaned.csv"
    accepted_df.to_csv(silver_csv_path, index=False, encoding="utf-8", na_rep="")
    logger.info("Wrote Silver dataset: %s (%d rows)", silver_csv_path, len(accepted_df))

    quarantine_csv_path: Optional[Path] = None
    if not quarantined_df.empty:
        quarantine_csv_path = out_reports_dir / "quarantined_records.csv"
        quarantined_df.to_csv(quarantine_csv_path, index=False, encoding="utf-8", na_rep="")
        logger.warning(
            "Quarantined %d invalid records to: %s", len(quarantined_df), quarantine_csv_path
        )

    # 8. Build & write Gold layer analytics from accepted Silver records
    trek_summary_df = build_trek_summary(accepted_df, dq_results["completeness_percentage"])
    difficulty_analytics_df = build_difficulty_analytics(accepted_df)
    season_analytics_df = build_season_analytics(accepted_df)

    gold_summary_path = out_gold_dir / "trek_summary.csv"
    gold_difficulty_path = out_gold_dir / "difficulty_analytics.csv"
    gold_season_path = out_gold_dir / "season_analytics.csv"

    trek_summary_df.to_csv(gold_summary_path, index=False, encoding="utf-8", na_rep="")
    difficulty_analytics_df.to_csv(gold_difficulty_path, index=False, encoding="utf-8", na_rep="")
    season_analytics_df.to_csv(gold_season_path, index=False, encoding="utf-8", na_rep="")
    logger.info("Wrote Gold analytics datasets under: %s", out_gold_dir)

    # 9. Write Data Quality reports
    dq_summary_df = build_data_quality_summary_df(dq_results)
    dq_summary_path = out_reports_dir / "data_quality_summary.csv"
    dup_candidates_path = out_reports_dir / "duplicate_candidates.csv"
    dq_json_path = out_reports_dir / "data_quality_report.json"

    dq_summary_df.to_csv(dq_summary_path, index=False, encoding="utf-8", na_rep="")
    dup_results["candidates_df"].to_csv(
        dup_candidates_path, index=False, encoding="utf-8", na_rep=""
    )

    records_processed = int(len(silver_raw_df))
    records_accepted = int(len(accepted_df))
    records_quarantined = int(len(quarantined_df))
    accepted_with_warnings = int((accepted_df["quality_status"] == "accepted_with_warnings").sum())

    if records_quarantined > 0:
        status = "completed_with_quarantined_records"
    elif accepted_with_warnings > 0 or dq_results["region_warning_count"] > 0:
        status = "completed_with_warnings"
    else:
        status = "success"

    report = {
        "pipeline_version": PIPELINE_VERSION,
        "execution_timestamp_utc": started_at,
        "status": status,
        "source_file": source_meta,
        "total_records": records_processed,
        "total_columns": int(source_meta["column_count"]),
        "schema_validation": schema_result.to_dict(),
        "completeness_percentage": dq_results["completeness_percentage"],
        "total_cells": dq_results["total_cells"],
        "total_missing_cells": dq_results["total_missing_cells"],
        "missing_value_statistics": {
            "records_with_missing_values": dq_results["records_with_missing_values"],
            "records_with_needs_verification": dq_results["records_with_needs_verification"],
            "by_column": dq_results["missing_by_column"],
        },
        "invalid_value_statistics": {
            "invalid_value_count": dq_results["invalid_value_count"],
            "invalid_values": dq_results["invalid_values"],
            "region_warning_count": dq_results["region_warning_count"],
            "region_warnings": dq_results["region_warnings"],
        },
        "duplicate_statistics": {
            "duplicate_trek_id_count": dup_results["duplicate_trek_id_count"],
            "duplicate_trek_ids": dup_results["duplicate_trek_ids"],
            "exact_full_row_duplicates": dup_results["exact_full_row_duplicates"],
            "exact_non_id_duplicates": dup_results["exact_non_id_duplicates"],
            "near_duplicate_candidate_count": dup_results["near_duplicate_candidate_count"],
            "near_duplicate_pairs": dup_results["near_duplicate_pairs"],
        },
        "elevation_analysis": dq_results["negative_elevation_change"],
        "records_processed": records_processed,
        "records_accepted": records_accepted,
        "records_accepted_with_warnings": accepted_with_warnings,
        "records_rejected_or_quarantined": records_quarantined,
        "outputs": {
            "silver_treks_cleaned": str(silver_csv_path),
            "gold_trek_summary": str(gold_summary_path),
            "gold_difficulty_analytics": str(gold_difficulty_path),
            "gold_season_analytics": str(gold_season_path),
            "data_quality_summary_csv": str(dq_summary_path),
            "duplicate_candidates_csv": str(dup_candidates_path),
            "data_quality_report_json": str(dq_json_path),
            "quarantined_records_csv": str(quarantine_csv_path) if quarantine_csv_path else None,
        },
    }

    _write_json(dq_json_path, report)
    logger.info(
        "Pipeline finished with status='%s' | processed=%d accepted=%d quarantined=%d completeness=%.2f%%",
        status,
        records_processed,
        records_accepted,
        records_quarantined,
        dq_results["completeness_percentage"],
    )
    return report


def main() -> int:
    _configure_logging()
    try:
        run_pipeline()
        return 0
    except Exception as exc:
        logger.error("Pipeline execution failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
