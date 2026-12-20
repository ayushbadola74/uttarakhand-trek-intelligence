"""Tests for data-quality checks, duplicate detection, and Silver/Gold outputs."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from pipeline.data_quality.duplicate_detection import detect_duplicates
from pipeline.data_quality.quality_checks import (
    evaluate_data_quality,
    partition_accepted_and_quarantined,
)
from pipeline.ingestion.csv_loader import compute_file_sha256, load_raw_treks_csv
from pipeline.ingestion.schema_validator import validate_schema
from pipeline.run_pipeline import run_pipeline
from pipeline.transformations.clean_trek_data import clean_trek_dataframe

PROJECT_ROOT = Path(__file__).resolve().parents[3]
RAW_CSV = PROJECT_ROOT / "pipeline" / "data" / "raw" / "treks" / "Trek_100.csv"
BASELINE_SHA256 = "D90A72141D8AB5EAA710714A3487D9E545CB5560203A9083FB31AC0EE9A6F8B4"


def test_coordinate_validation_and_quarantine() -> None:
    bad_row = {
        "trek_id": "1",
        "trek_name": "Bad Coords Trek",
        "category": "Beginner",
        "starting_point": "A",
        "start_lat": "99.5",  # Invalid latitude
        "start_lon": "78.5",
        "start_elevation": "2000",
        "ending_point": "B",
        "end_lat": "30.5",
        "end_lon": "190.0",  # Invalid longitude
        "end_elevation": "2500",
        "distance_km": "-5",  # Invalid negative distance
        "duration_days": "2",
        "difficulty": "Easy",
        "best_season": "May–Oct",
        "approx_cost": "₹2,000",
    }
    raw_df = pd.DataFrame([bad_row])
    std_df, schema_res = validate_schema(raw_df)
    assert schema_res.is_valid is True

    silver_df, parse_issues = clean_trek_dataframe(std_df, "test.csv", "ABC", "2026-01-01T00:00:00Z")
    dq = evaluate_data_quality(std_df, silver_df, parse_issues)
    rules = {item["rule"] for item in dq["invalid_values"]}
    assert "latitude_out_of_range" in rules
    assert "longitude_out_of_range" in rules
    assert "non_positive_distance" in rules

    accepted, quarantined = partition_accepted_and_quarantined(silver_df, dq["invalid_values"])
    assert len(accepted) == 0
    assert len(quarantined) == 1
    assert "start_lat:latitude_out_of_range" in quarantined.iloc[0]["quarantine_reasons"]


def test_duplicate_detection_flags_known_pairs() -> None:
    raw_df, _ = load_raw_treks_csv(RAW_CSV)
    std_df, _ = validate_schema(raw_df)
    silver_df, _ = clean_trek_dataframe(std_df, "Trek_100.csv", BASELINE_SHA256, "2026-01-01T00:00:00Z")
    dups = detect_duplicates(silver_df)

    assert dups["duplicate_trek_id_count"] == 0
    assert dups["exact_full_row_duplicates"] == 0

    pairs = set(dups["near_duplicate_pairs"])
    for expected_pair in ("40-57", "59-60", "86-88", "93-96"):
        assert expected_pair in pairs, f"Expected near-duplicate pair {expected_pair} missing from {pairs}"


def test_end_to_end_pipeline_outputs_and_source_integrity(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    reports_dir = tmp_path / "reports"

    report = run_pipeline(
        raw_csv_path=RAW_CSV,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        reports_dir=reports_dir,
    )

    assert report["total_records"] == 100
    assert report["total_columns"] == 16
    assert report["records_processed"] == 100
    assert report["records_accepted"] == 100
    assert report["records_rejected_or_quarantined"] == 0
    assert report["missing_value_statistics"]["records_with_needs_verification"] == 12
    assert report["total_missing_cells"] == 33

    # Verify Silver output
    silver_csv = silver_dir / "treks_cleaned.csv"
    assert silver_csv.is_file()
    silver_df = pd.read_csv(silver_csv)
    assert len(silver_df) == 100
    # Trek 83 must remain null, NOT fabricated
    trek_83 = silver_df.loc[silver_df["trek_id"] == 83].iloc[0]
    assert pd.isna(trek_83["start_lat"])
    assert pd.isna(trek_83["distance_km"])
    assert pd.isna(trek_83["cost_min_inr"])
    assert bool(trek_83["has_needs_verification"]) is True
    # Negative elevation changes flagged but accepted
    assert report["elevation_analysis"]["count"] == 6
    assert set(report["elevation_analysis"]["trek_ids"]) == {13, 17, 18, 19, 23, 39}

    # Verify Gold outputs
    summary_df = pd.read_csv(gold_dir / "trek_summary.csv")
    total_row = summary_df.loc[summary_df["metric"] == "total_treks", "value"].iloc[0]
    assert int(float(total_row)) == 100

    diff_df = pd.read_csv(gold_dir / "difficulty_analytics.csv")
    assert int(diff_df["trek_count"].sum()) == 100

    season_df = pd.read_csv(gold_dir / "season_analytics.csv")
    # Zero double-counting across mutually exclusive season groups
    assert int(season_df["trek_count"].sum()) == 100

    # Verify reports
    json_path = reports_dir / "data_quality_report.json"
    loaded_json = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded_json["status"] == report["status"]
    assert (reports_dir / "data_quality_summary.csv").is_file()
    assert (reports_dir / "duplicate_candidates.csv").is_file()

    # Original Raw CSV must be completely unchanged
    assert compute_file_sha256(RAW_CSV) == BASELINE_SHA256
