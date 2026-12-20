"""Tests for duration, cost, and season normalization helpers."""

from __future__ import annotations

import pytest

from pipeline.transformations.normalize_cost import parse_cost_inr
from pipeline.transformations.normalize_duration import parse_duration_days
from pipeline.transformations.normalize_season import normalize_season


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1", (1, 1, None)),
        ("2", (2, 2, None)),
        ("1–2", (1, 2, None)),
        ("11-13", (11, 13, None)),
        ("14–16", (14, 16, None)),
        ("needs_verification", (None, None, None)),
        ("", (None, None, None)),
        ("0", (0, 0, "non_positive_duration")),
        ("-2", (None, None, "unparseable_duration:-2")),
        ("6–4", (6, 4, "duration_min_gt_max")),
    ],
)
def test_parse_duration_days(raw: str, expected: tuple) -> None:
    assert parse_duration_days(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("₹2,500", (2500, 2500, None)),
        ("₹2,500–₹4,000", (2500, 4000, None)),
        ("₹10,000–₹15,000", (10000, 15000, None)),
        ("Rs. 1,500 - 3,000", (1500, 3000, None)),
        ("needs_verification", (None, None, None)),
        ("₹5,000–₹2,000", (5000, 2000, "cost_min_gt_max")),
        ("free maybe?", (None, None, "unparseable_cost:free maybe?")),
    ],
)
def test_parse_cost_inr(raw: str, expected: tuple) -> None:
    assert parse_cost_inr(raw) == expected


def test_normalize_season_all_year() -> None:
    res = normalize_season("All year")
    assert res["best_season_std"] == "All year"
    assert res["season_type"] == "all_year"
    assert res["season_active_month_count"] == 12
    assert res["season_error"] is None


def test_normalize_season_ranges_and_wraparound() -> None:
    may_oct = normalize_season("May-Oct")
    assert may_oct["best_season_std"] == "May–Oct"
    assert may_oct["season_type"] == "month_range"
    assert may_oct["season_active_month_count"] == 6

    sep_jun = normalize_season("Sep–Jun")
    assert sep_jun["best_season_std"] == "Sep–Jun"
    assert sep_jun["season_active_month_count"] == 10


def test_normalize_season_single_and_invalid() -> None:
    single = normalize_season("December")
    assert single["best_season_std"] == "Dec"
    assert single["season_type"] == "single_month"
    assert single["season_active_month_count"] == 1

    unknown = normalize_season("Monsoon Special")
    assert unknown["season_type"] == "unclassified"
    assert unknown["season_error"] is not None
