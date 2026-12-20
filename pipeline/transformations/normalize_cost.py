"""Currency string parser converting INR cost estimates into numeric min/max fields."""

from __future__ import annotations

import re
from typing import Optional, Tuple

from pipeline.ingestion.schema_validator import is_missing_token

_NUMBER_RE = re.compile(r"\d+(?:,\d+)*(?:\.\d+)?")
_DASH_RANGE_RE = re.compile(
    r"^\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*[-–—−]\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*$",
    re.IGNORECASE,
)
_SINGLE_COST_RE = re.compile(
    r"^\s*(?:₹|rs\.?|inr)?\s*(\d+(?:,\d+)*(?:\.\d+)?)\s*$",
    re.IGNORECASE,
)


def _to_int(num_str: str) -> int:
    return int(round(float(num_str.replace(",", ""))))


def parse_cost_inr(value: object) -> Tuple[Optional[int], Optional[int], Optional[str]]:
    """Parse INR cost string into ``(cost_min_inr, cost_max_inr, error_reason)``.

    Examples:
        - ``"₹2,500"`` -> ``(2500, 2500, None)``
        - ``"₹2,500–₹4,000"`` -> ``(2500, 4000, None)``
        - ``"needs_verification"`` -> ``(None, None, None)``
    """
    if is_missing_token(value):
        return None, None, None

    text = str(value).strip()

    match_range = _DASH_RANGE_RE.match(text)
    if match_range:
        cost_min = _to_int(match_range.group(1))
        cost_max = _to_int(match_range.group(2))
        if cost_min < 0 or cost_max < 0:
            return cost_min, cost_max, "negative_cost"
        if cost_min > cost_max:
            return cost_min, cost_max, "cost_min_gt_max"
        return cost_min, cost_max, None

    match_single = _SINGLE_COST_RE.match(text)
    if match_single:
        cost_val = _to_int(match_single.group(1))
        if cost_val < 0:
            return cost_val, cost_val, "negative_cost"
        return cost_val, cost_val, None

    # Defensive rejection for unexpected strings (do not guess/fabricate)
    if _NUMBER_RE.search(text):
        return None, None, f"ambiguous_cost_format:{text}"
    return None, None, f"unparseable_cost:{text}"
