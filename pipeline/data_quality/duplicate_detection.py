"""Exact, primary-key, and near-duplicate route detection (non-destructive)."""

from __future__ import annotations

import logging
import re
from difflib import SequenceMatcher
from typing import Any, List

import pandas as pd

logger = logging.getLogger(__name__)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9\s]+")


def _norm_text(value: object) -> str:
    if value is None or pd.isna(value):
        return ""
    cleaned = _NON_ALNUM_RE.sub(" ", str(value).lower())
    return " ".join(cleaned.split())


def _safe_float(value: object) -> float | None:
    if value is None or pd.isna(value):
        return None
    return float(value)


def _coords_equal(a_lat: object, a_lon: object, b_lat: object, b_lon: object) -> bool:
    vals = (_safe_float(a_lat), _safe_float(a_lon), _safe_float(b_lat), _safe_float(b_lon))
    if any(v is None for v in vals):
        return False
    return abs(vals[0] - vals[2]) < 1e-6 and abs(vals[1] - vals[3]) < 1e-6


def _same_number(a: object, b: object, tol: float = 1e-6) -> bool:
    fa, fb = _safe_float(a), _safe_float(b)
    if fa is None or fb is None:
        return False
    return abs(fa - fb) <= tol


def _name_similarity(name_a: str, name_b: str) -> float:
    na, nb = _norm_text(name_a), _norm_text(name_b)
    if not na or not nb:
        return 0.0
    seq_ratio = SequenceMatcher(None, na, nb).ratio()
    tokens_a, tokens_b = set(na.split()), set(nb.split())
    overlap = len(tokens_a & tokens_b) / min(len(tokens_a), len(tokens_b))
    # Give credit for substring / shared core route tokens (e.g., "Vasuki Tal" in "Kedarnath-Vasuki Tal")
    return round(max(seq_ratio, 0.75 * overlap), 3)


def detect_duplicates(silver_df: pd.DataFrame) -> dict[str, Any]:
    """Detect duplicate IDs, exact duplicate rows, and near-duplicate route candidates.

    Does NOT delete or modify any record. Returns structured findings and a DataFrame
    suitable for ``duplicate_candidates.csv``.
    """
    # 1. Duplicate trek_id
    id_series = silver_df["trek_id"].dropna()
    dup_id_values = sorted(int(v) for v in id_series[id_series.duplicated()].unique().tolist())

    # 2. Exact duplicate records (comparing all source/business columns)
    business_cols = [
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
    ]
    available_biz_cols = [c for c in business_cols if c in silver_df.columns]
    exact_full_dups = int(silver_df.duplicated(subset=["trek_id", *available_biz_cols]).sum())
    exact_non_id_dups = int(silver_df.duplicated(subset=available_biz_cols).sum())

    # 3. Near-duplicate route candidates
    candidates: List[dict[str, Any]] = []
    rows = silver_df.to_dict(orient="records")
    n_rows = len(rows)

    for i in range(n_rows):
        a = rows[i]
        for j in range(i + 1, n_rows):
            b = rows[j]
            reasons: List[str] = []

            same_start_pt = bool(
                _norm_text(a.get("starting_point"))
                and _norm_text(a.get("starting_point")) == _norm_text(b.get("starting_point"))
            )
            same_end_pt = bool(
                _norm_text(a.get("ending_point"))
                and _norm_text(a.get("ending_point")) == _norm_text(b.get("ending_point"))
            )
            same_start_coords = _coords_equal(
                a.get("start_lat"), a.get("start_lon"), b.get("start_lat"), b.get("start_lon")
            )
            same_end_coords = _coords_equal(
                a.get("end_lat"), a.get("end_lon"), b.get("end_lat"), b.get("end_lon")
            )
            same_distance = _same_number(a.get("distance_km"), b.get("distance_km"))
            same_end_elev = _same_number(a.get("end_elevation"), b.get("end_elevation"))
            same_duration = _norm_text(a.get("duration_days")) == _norm_text(
                b.get("duration_days")
            ) and bool(_norm_text(a.get("duration_days")))
            same_cost = _norm_text(a.get("approx_cost")) == _norm_text(
                b.get("approx_cost")
            ) and bool(_norm_text(a.get("approx_cost")))
            name_sim = _name_similarity(str(a.get("trek_name") or ""), str(b.get("trek_name") or ""))

            if same_start_coords and same_end_coords:
                reasons.append("identical_start_and_end_coordinates")
            if same_start_pt and same_end_pt and same_distance:
                reasons.append("identical_start_end_and_distance")
            if same_end_pt and same_end_elev and same_distance and name_sim >= 0.55:
                reasons.append("same_endpoint_elevation_distance_similar_name")

            if not reasons:
                continue

            if same_duration:
                reasons.append("identical_duration")
            if same_cost:
                reasons.append("identical_cost")
            if same_distance and "identical_start_end_and_distance" not in reasons:
                reasons.append("identical_distance_km")

            # Confidence tier based on strength of structural match
            if (
                "identical_start_and_end_coordinates" in reasons
                and same_distance
                and same_end_elev
            ) or (
                "identical_start_end_and_distance" in reasons
                and same_end_elev
                and same_duration
                and same_cost
            ):
                confidence = "high"
            else:
                confidence = "medium"

            candidates.append(
                {
                    "trek_id_a": int(a["trek_id"]) if pd.notna(a["trek_id"]) else None,
                    "trek_name_a": a.get("trek_name"),
                    "trek_id_b": int(b["trek_id"]) if pd.notna(b["trek_id"]) else None,
                    "trek_name_b": b.get("trek_name"),
                    "confidence": confidence,
                    "name_similarity": name_sim,
                    "same_start_point": same_start_pt,
                    "same_end_point": same_end_pt,
                    "same_start_end_coords": same_start_coords and same_end_coords,
                    "same_distance_km": same_distance,
                    "same_end_elevation": same_end_elev,
                    "same_duration": same_duration,
                    "same_cost": same_cost,
                    "reasons": ";".join(reasons),
                }
            )

    cand_columns = [
        "trek_id_a",
        "trek_name_a",
        "trek_id_b",
        "trek_name_b",
        "confidence",
        "name_similarity",
        "same_start_point",
        "same_end_point",
        "same_start_end_coords",
        "same_distance_km",
        "same_end_elevation",
        "same_duration",
        "same_cost",
        "reasons",
    ]
    candidates_df = pd.DataFrame(candidates, columns=cand_columns)

    logger.info(
        "Duplicate check: duplicate_ids=%d, exact_full_dups=%d, near_dup_candidates=%d",
        len(dup_id_values),
        exact_full_dups,
        len(candidates_df),
    )

    return {
        "duplicate_trek_ids": dup_id_values,
        "duplicate_trek_id_count": len(dup_id_values),
        "exact_full_row_duplicates": exact_full_dups,
        "exact_non_id_duplicates": exact_non_id_dups,
        "near_duplicate_candidate_count": int(len(candidates_df)),
        "near_duplicate_pairs": [
            f"{row['trek_id_a']}-{row['trek_id_b']}" for row in candidates
        ],
        "candidates_df": candidates_df,
    }


def assign_duplicate_groups(
    silver_df: pd.DataFrame, candidates_df: pd.DataFrame
) -> pd.DataFrame:
    """Attach non-destructive ``potential_duplicate_group`` labels using union-find."""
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

    for row in candidates_df.to_dict(orient="records"):
        id_a, id_b = row.get("trek_id_a"), row.get("trek_id_b")
        if id_a is not None and id_b is not None:
            union(int(id_a), int(id_b))

    roots_sorted = sorted({find(node) for node in parent})
    group_map = {root: f"DUP_GRP_{idx:02d}" for idx, root in enumerate(roots_sorted, start=1)}

    enriched = silver_df.copy()

    def _label(trek_id: object) -> str | None:
        if pd.isna(trek_id):
            return None
        tid = int(trek_id)
        if tid not in parent:
            return None
        return group_map[find(tid)]

    enriched["potential_duplicate_group"] = enriched["trek_id"].map(_label)
    return enriched
