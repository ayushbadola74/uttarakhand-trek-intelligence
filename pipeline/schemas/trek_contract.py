"""Zero-dependency shared schema contract, domain rules, and helpers.

Imports Python standard library modules ONLY so both the production PySpark
pipeline and the reference Pandas pipeline share identical definitions without
circular imports or pulling Pandas into PySpark jobs.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Iterable

# Canonical 16-column contract for immutable Bronze dataset Trek_100.csv
SOURCE_COLUMNS: tuple[str, ...] = (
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

# 15 non-ID business columns used for exact duplicate checks
BUSINESS_COLUMNS: tuple[str, ...] = (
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

# Recognized missing / placeholder tokens (lowercased, trimmed)
MISSING_TOKENS: frozenset[str] = frozenset(
    {"", "needs_verification", "na", "n/a", "null", "none", "nan", "-"}
)

# Standard Uttarakhand geographic bounds (warning check only, not hard rejection)
UK_LAT_MIN, UK_LAT_MAX = 28.7, 31.5
UK_LON_MIN, UK_LON_MAX = 77.5, 81.1

# Canonical month names & 1-based calendar index for season parsing
MONTH_ORDER: dict[str, tuple[str, int]] = {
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

# Transparent coordinate-bbox regional zone definitions (Trek_100.csv has no region column)
REGION_METHOD = "coordinate_bbox_inferred"
REGION_RULE_DEFINITIONS: list[dict[str, str]] = [
    {
        "region_zone": "Eastern Kumaon (High Himalaya)",
        "rule": "start_lon >= 79.9",
    },
    {
        "region_zone": "Kumaon Hills & Lakes",
        "rule": "start_lat < 29.8 AND start_lon >= 79.3 AND start_lon < 79.9",
    },
    {
        "region_zone": "Garhwal Foothills",
        "rule": "start_lat < 30.0 AND start_lon < 79.3",
    },
    {
        "region_zone": "Central & Upper Garhwal",
        "rule": "start_lon >= 78.8 AND start_lon < 79.9 (not matched above)",
    },
    {
        "region_zone": "Western Garhwal",
        "rule": "start_lon < 78.8 (not matched above)",
    },
]

_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]+")


def standardize_column_name(name: str) -> str:
    """Convert raw column headers into clean snake_case identifiers."""
    cleaned = str(name).strip().lstrip("\ufeff").lower()
    cleaned = re.sub(r"[\s\-/]+", "_", cleaned)
    cleaned = re.sub(r"[^a-z0-9_]", "", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned


def is_missing_token_raw(value: object) -> bool:
    """Return True if value is None, NaN, blank, or a known missing placeholder."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    text = str(value).strip().lower()
    return text in MISSING_TOKENS


def norm_text(value: object) -> str:
    """Normalize text for case-insensitive, punctuation-free route comparison."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return ""
    cleaned = _NON_ALNUM_RE.sub(" ", str(value).lower())
    return " ".join(cleaned.split())


def name_similarity(name_a: str, name_b: str) -> float:
    """Compute trek name similarity combining sequence ratio and token overlap."""
    na, nb = norm_text(name_a), norm_text(name_b)
    if not na or not nb:
        return 0.0
    seq_ratio = SequenceMatcher(None, na, nb).ratio()
    tokens_a, tokens_b = set(na.split()), set(nb.split())
    overlap = len(tokens_a & tokens_b) / min(len(tokens_a), len(tokens_b))
    return round(max(seq_ratio, 0.75 * overlap), 3)


def build_duplicate_group_map(pairs: Iterable[tuple[int, int]]) -> dict[int, str]:
    """Assign deterministic ``DUP_GRP_XX`` labels using union-find over ID pairs."""
    parent: dict[int, int] = {}

    def find(x: int) -> int:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    for id_a, id_b in pairs:
        union(int(id_a), int(id_b))

    roots_sorted = sorted({find(node) for node in parent})
    root_to_label = {
        root: f"DUP_GRP_{idx:02d}" for idx, root in enumerate(roots_sorted, start=1)
    }
    return {node: root_to_label[find(node)] for node in parent}


def round_or_none(value: object, digits: int = 2) -> float | None:
    """Round a numeric value or return None when missing/NaN."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(numeric):
        return None
    return round(numeric, digits)


def compute_file_sha256(path: Path) -> str:
    """Compute uppercase SHA-256 checksum of a file without modifying it."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    """Write formatted UTF-8 JSON creating parent directories if needed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False)


def configure_pipeline_logging(level: int = logging.INFO) -> None:
    """Configure consistent timestamped logging for pipeline CLI entry points."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
