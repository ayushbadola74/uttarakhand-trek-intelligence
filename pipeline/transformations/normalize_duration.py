"""Duration string parser producing structured min/max day columns."""

from __future__ import annotations

import re
from typing import Optional, Tuple

from pipeline.ingestion.schema_validator import is_missing_token

_SINGLE_INT_RE = re.compile(r"^\s*(\d+)\s*(?:days?|d)?\s*$", re.IGNORECASE)
_RANGE_RE = re.compile(
    r"^\s*(\d+)\s*(?:days?|d)?\s*[-–—−to]+\s*(\d+)\s*(?:days?|d)?\s*$",
    re.IGNORECASE,
)


def parse_duration_days(value: object) -> Tuple[Optional[int], Optional[int], Optional[str]]:
    """Parse a raw duration string into ``(min_days, max_days, error_reason)``.

    Examples:
        - ``"1"`` -> ``(1, 1, None)``
        - ``"1–2"`` -> ``(1, 2, None)``
        - ``"11–13"`` -> ``(11, 13, None)``
        - ``"0"`` -> ``(0, 0, "non_positive_duration")``
        - ``"5–3"`` -> ``(5, 3, "duration_min_gt_max")``
        - ``"needs_verification"`` -> ``(None, None, None)``
    """
    if is_missing_token(value):
        return None, None, None

    text = str(value).strip()
    match_single = _SINGLE_INT_RE.match(text)
    if match_single:
        days = int(match_single.group(1))
        if days <= 0:
            return days, days, "non_positive_duration"
        return days, days, None

    match_range = _RANGE_RE.match(text)
    if match_range:
        min_days = int(match_range.group(1))
        max_days = int(match_range.group(2))
        if min_days <= 0 or max_days <= 0:
            return min_days, max_days, "non_positive_duration"
        if min_days > max_days:
            return min_days, max_days, "duration_min_gt_max"
        return min_days, max_days, None

    return None, None, f"unparseable_duration:{text}"
