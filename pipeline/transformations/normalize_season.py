"""Season string standardizer preserving original range semantics."""

from __future__ import annotations

import re
from typing import Optional

from pipeline.ingestion.schema_validator import is_missing_token

MONTH_ORDER = {
    "jan": ("Jan", 1),
    "january": ("Jan", 1),
    "feb": ("Feb", 2),
    "february": ("Feb", 2),
    "mar": ("Mar", 3),
    "march": ("Mar", 3),
    "apr": ("Apr", 4),
    "april": ("Apr", 4),
    "may": ("May", 5),
    "jun": ("Jun", 6),
    "june": ("Jun", 6),
    "jul": ("Jul", 7),
    "july": ("Jul", 7),
    "aug": ("Aug", 8),
    "august": ("Aug", 8),
    "sep": ("Sep", 9),
    "sept": ("Sep", 9),
    "september": ("Sep", 9),
    "oct": ("Oct", 10),
    "october": ("Oct", 10),
    "nov": ("Nov", 11),
    "november": ("Nov", 11),
    "dec": ("Dec", 12),
    "december": ("Dec", 12),
}

_RANGE_RE = re.compile(r"^\s*([A-Za-z]+)\s*[-–—−]\s*([A-Za-z]+)\s*$")
_SINGLE_RE = re.compile(r"^\s*([A-Za-z]+)\s*$")


def _active_months_count(start_idx: int, end_idx: int) -> int:
    """Count inclusive months in a possibly wrap-around range (e.g., Sep–Jun = 10)."""
    if end_idx >= start_idx:
        return end_idx - start_idx + 1
    return (12 - start_idx + 1) + end_idx


def normalize_season(value: object) -> dict[str, Optional[object]]:
    """Standardize a season string without distorting ranges into unrelated labels.

    Returns a dictionary containing:
        - ``best_season_std``: canonical representation (e.g. ``"Sep–Jun"``, ``"All year"``)
        - ``season_type``: ``"all_year"`` | ``"month_range"`` | ``"single_month"`` | ``"unclassified"`` | ``None``
        - ``season_start_month``: canonical 3-letter month or ``None``
        - ``season_end_month``: canonical 3-letter month or ``None``
        - ``season_active_month_count``: integer count (1–12) or ``None``
        - ``season_error``: error string if unexpected format, else ``None``
    """
    if is_missing_token(value):
        return {
            "best_season_std": None,
            "season_type": None,
            "season_start_month": None,
            "season_end_month": None,
            "season_active_month_count": None,
            "season_error": None,
        }

    text = str(value).strip()
    compact = re.sub(r"\s+", " ", text).lower()

    if compact in {"all year", "all-year", "year round", "year-round", "all seasons"}:
        return {
            "best_season_std": "All year",
            "season_type": "all_year",
            "season_start_month": "Jan",
            "season_end_month": "Dec",
            "season_active_month_count": 12,
            "season_error": None,
        }

    match_range = _RANGE_RE.match(text)
    if match_range:
        start_key = match_range.group(1).lower()
        end_key = match_range.group(2).lower()
        if start_key in MONTH_ORDER and end_key in MONTH_ORDER:
            start_lbl, start_idx = MONTH_ORDER[start_key]
            end_lbl, end_idx = MONTH_ORDER[end_key]
            return {
                "best_season_std": f"{start_lbl}–{end_lbl}",
                "season_type": "month_range",
                "season_start_month": start_lbl,
                "season_end_month": end_lbl,
                "season_active_month_count": _active_months_count(start_idx, end_idx),
                "season_error": None,
            }

    match_single = _SINGLE_RE.match(text)
    if match_single:
        month_key = match_single.group(1).lower()
        if month_key in MONTH_ORDER:
            month_lbl, _ = MONTH_ORDER[month_key]
            return {
                "best_season_std": month_lbl,
                "season_type": "single_month",
                "season_start_month": month_lbl,
                "season_end_month": month_lbl,
                "season_active_month_count": 1,
                "season_error": None,
            }

    return {
        "best_season_std": text,
        "season_type": "unclassified",
        "season_start_month": None,
        "season_end_month": None,
        "season_active_month_count": None,
        "season_error": f"unrecognized_season_format:{text}",
    }
