"""Tests for CSV loading and schema validation."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from pipeline.ingestion.csv_loader import compute_file_sha256, load_raw_treks_csv
from pipeline.ingestion.schema_validator import EXPECTED_COLUMNS, validate_schema

PROJECT_ROOT = Path(__file__).resolve().parents[3]
RAW_CSV = PROJECT_ROOT / "pipeline" / "data" / "raw" / "treks" / "Trek_100.csv"
BASELINE_SHA256 = "D90A72141D8AB5EAA710714A3487D9E545CB5560203A9083FB31AC0EE9A6F8B4"


def test_load_raw_treks_csv_reads_100_rows_and_preserves_integrity() -> None:
    df, meta = load_raw_treks_csv(RAW_CSV)
    assert len(df) == 100
    assert len(df.columns) == 16
    assert meta["sha256"] == BASELINE_SHA256
    assert compute_file_sha256(RAW_CSV) == BASELINE_SHA256
    # Values must remain uncoerced strings (needs_verification preserved)
    assert df.loc[df["trek_id"] == "55", "end_lat"].iloc[0] == "needs_verification"


def test_load_raw_treks_csv_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_raw_treks_csv(tmp_path / "does_not_exist.csv")


def test_validate_schema_passes_on_real_dataset() -> None:
    raw_df, _ = load_raw_treks_csv(RAW_CSV)
    std_df, result = validate_schema(raw_df)
    assert result.is_valid is True
    assert list(std_df.columns) == list(EXPECTED_COLUMNS)
    assert result.missing_columns == []
    assert result.unexpected_columns == []
    assert result.errors == []


def test_validate_schema_flags_missing_and_unexpected_columns() -> None:
    df = pd.DataFrame([{"Trek ID": "1", "Trek Name": "Test", "Extra Col": "foo"}])
    std_df, result = validate_schema(df)
    assert result.is_valid is False
    assert "trek_id" in std_df.columns
    assert "category" in result.missing_columns
    assert "extra_col" in result.unexpected_columns


def test_validate_schema_flags_duplicate_and_null_trek_ids() -> None:
    row_base = {col: "x" for col in EXPECTED_COLUMNS}
    df = pd.DataFrame(
        [
            {**row_base, "trek_id": "1"},
            {**row_base, "trek_id": "1"},
            {**row_base, "trek_id": ""},
        ]
    )
    _, result = validate_schema(df)
    assert result.is_valid is False
    assert any("null/missing" in err for err in result.errors)
    assert any("duplicate" in err for err in result.errors)
