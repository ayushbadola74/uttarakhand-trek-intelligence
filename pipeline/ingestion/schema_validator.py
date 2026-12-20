"""Schema standardization and structural validation for Trek_100.csv."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import List, Tuple

import pandas as pd

logger = logging.getLogger(__name__)

EXPECTED_COLUMNS: Tuple[str, ...] = (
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
    "distance_km",
    "duration_days",
    "difficulty",
    "best_season",
    "approx_cost",
)

MISSING_TOKENS = frozenset(
    {"", "needs_verification", "na", "n/a", "null", "none", "nan", "-"}
)

# Standard Uttarakhand geographic bounds (warning check only, not hard rejection)
UK_LAT_MIN, UK_LAT_MAX = 28.7, 31.5
UK_LON_MIN, UK_LON_MAX = 77.5, 81.1


def standardize_column_name(name: str) -> str:
    """Convert raw column headers into clean snake_case identifiers."""
    cleaned = str(name).strip().lstrip("\ufeff").lower()
    cleaned = re.sub(r"[\s\-/]+", "_", cleaned)
    cleaned = re.sub(r"[^a-z0-9_]", "", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned


@dataclass
class SchemaValidationResult:
    """Structured result of schema validation."""

    is_valid: bool
    expected_columns: List[str]
    actual_columns: List[str]
    standardized_columns: List[str]
    missing_columns: List[str] = field(default_factory=list)
    unexpected_columns: List[str] = field(default_factory=list)
    duplicate_columns: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "is_valid": self.is_valid,
            "expected_column_count": len(self.expected_columns),
            "actual_column_count": len(self.actual_columns),
            "expected_columns": self.expected_columns,
            "actual_columns": self.actual_columns,
            "standardized_columns": self.standardized_columns,
            "missing_columns": self.missing_columns,
            "unexpected_columns": self.unexpected_columns,
            "duplicate_columns": self.duplicate_columns,
            "errors": self.errors,
            "warnings": self.warnings,
        }


def is_missing_token(value: object) -> bool:
    """Return True if value is null, blank, or a known missing-value placeholder."""
    if value is None:
        return True
    if isinstance(value, float) and pd.isna(value):
        return True
    text = str(value).strip().lower()
    return text in MISSING_TOKENS


def validate_schema(
    df: pd.DataFrame,
    expected_columns: Tuple[str, ...] = EXPECTED_COLUMNS,
) -> Tuple[pd.DataFrame, SchemaValidationResult]:
    """Standardize column headers and validate required schema contract.

    Returns a copy of ``df`` with standardized column names plus the validation result.
    Raises no exception on schema errors so callers can record the failure in reports
    before deciding whether to abort.
    """
    actual_columns = [str(col) for col in df.columns]
    standardized_columns = [standardize_column_name(col) for col in actual_columns]

    seen: set[str] = set()
    duplicate_columns: List[str] = []
    for col in standardized_columns:
        if col in seen and col not in duplicate_columns:
            duplicate_columns.append(col)
        seen.add(col)

    expected_set = set(expected_columns)
    actual_set = set(standardized_columns)
    missing_columns = [c for c in expected_columns if c not in actual_set]
    unexpected_columns = [c for c in standardized_columns if c not in expected_set]

    errors: List[str] = []
    warnings: List[str] = []

    if missing_columns:
        errors.append(f"Missing required columns: {missing_columns}")
    if duplicate_columns:
        errors.append(f"Duplicate standardized column names: {duplicate_columns}")
    if unexpected_columns:
        warnings.append(f"Unexpected extra columns detected: {unexpected_columns}")
    if actual_columns != standardized_columns:
        warnings.append("Column headers were standardized to snake_case.")

    renamed_df = df.copy()
    renamed_df.columns = standardized_columns

    # Check primary key column presence & basic structural integrity if present
    if "trek_id" in renamed_df.columns and "trek_id" not in duplicate_columns:
        null_ids = renamed_df["trek_id"].map(is_missing_token).sum()
        if null_ids > 0:
            errors.append(f"trek_id contains {int(null_ids)} null/missing values.")

        non_missing_ids = renamed_df.loc[
            ~renamed_df["trek_id"].map(is_missing_token), "trek_id"
        ].map(lambda v: str(v).strip())
        dup_id_count = int(non_missing_ids.duplicated().sum())
        if dup_id_count > 0:
            errors.append(f"trek_id contains {dup_id_count} duplicate values.")

    is_valid = len(errors) == 0
    result = SchemaValidationResult(
        is_valid=is_valid,
        expected_columns=list(expected_columns),
        actual_columns=actual_columns,
        standardized_columns=standardized_columns,
        missing_columns=missing_columns,
        unexpected_columns=unexpected_columns,
        duplicate_columns=duplicate_columns,
        errors=errors,
        warnings=warnings,
    )

    if is_valid:
        logger.info("Schema validation PASSED (%d columns).", len(standardized_columns))
    else:
        logger.error("Schema validation FAILED: %s", "; ".join(errors))

    return renamed_df, result
