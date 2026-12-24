"""Gold-layer analytical dataset builders (Trek Summary, Difficulty, Season)."""

from __future__ import annotations

import pandas as pd

from pipeline.schemas.trek_contract import round_or_none


def _round_or_none(value: object, digits: int = 2) -> float | None:
    if value is None or pd.isna(value):
        return None
    return round_or_none(value, digits=digits)


def build_trek_summary(
    silver_df: pd.DataFrame, completeness_pct: float
) -> pd.DataFrame:
    """Build key summary KPIs across the validated Silver trek dataset."""
    total_treks = int(len(silver_df))
    rows: list[dict[str, object]] = [
        {"section": "overview", "metric": "total_treks", "value": total_treks},
        {
            "section": "overview",
            "metric": "completeness_percentage",
            "value": round(float(completeness_pct), 2),
        },
        {
            "section": "overview",
            "metric": "records_with_valid_start_coords",
            "value": int(silver_df["has_valid_start_coords"].sum()),
        },
        {
            "section": "overview",
            "metric": "records_with_valid_end_coords",
            "value": int(silver_df["has_valid_end_coords"].sum()),
        },
        {
            "section": "overview",
            "metric": "records_with_needs_verification",
            "value": int(silver_df["has_needs_verification"].sum()),
        },
        {
            "section": "overview",
            "metric": "negative_elevation_change_count",
            "value": int(silver_df["is_negative_elevation_change"].fillna(False).sum()),
        },
        {
            "section": "distance_km",
            "metric": "avg_distance_km",
            "value": _round_or_none(silver_df["distance_km"].mean()),
        },
        {
            "section": "distance_km",
            "metric": "min_distance_km",
            "value": _round_or_none(silver_df["distance_km"].min()),
        },
        {
            "section": "distance_km",
            "metric": "max_distance_km",
            "value": _round_or_none(silver_df["distance_km"].max()),
        },
        {
            "section": "duration_days",
            "metric": "avg_duration_min_days",
            "value": _round_or_none(silver_df["duration_min_days"].mean()),
        },
        {
            "section": "duration_days",
            "metric": "avg_duration_max_days",
            "value": _round_or_none(silver_df["duration_max_days"].mean()),
        },
        {
            "section": "duration_days",
            "metric": "avg_duration_mid_days",
            "value": _round_or_none(silver_df["duration_mid_days"].mean()),
        },
        {
            "section": "cost_inr",
            "metric": "avg_cost_min_inr",
            "value": _round_or_none(silver_df["cost_min_inr"].mean()),
        },
        {
            "section": "cost_inr",
            "metric": "avg_cost_max_inr",
            "value": _round_or_none(silver_df["cost_max_inr"].mean()),
        },
        {
            "section": "cost_inr",
            "metric": "avg_cost_mid_inr",
            "value": _round_or_none(silver_df["cost_mid_inr"].mean()),
        },
    ]

    for difficulty, count in (
        silver_df["difficulty"].fillna("Unknown").value_counts().sort_index().items()
    ):
        rows.append(
            {
                "section": "by_difficulty",
                "metric": str(difficulty),
                "value": int(count),
            }
        )

    for category, count in (
        silver_df["category"].fillna("Unknown").value_counts().sort_index().items()
    ):
        rows.append(
            {
                "section": "by_category",
                "metric": str(category),
                "value": int(count),
            }
        )

    return pd.DataFrame(rows, columns=["section", "metric", "value"])


def build_difficulty_analytics(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate trek counts and distance/duration/cost stats by difficulty."""
    grouped = silver_df.assign(
        difficulty_key=silver_df["difficulty"].fillna("Unknown")
    ).groupby("difficulty_key", dropna=False, sort=True)

    rows = []
    for difficulty, group in grouped:
        rows.append(
            {
                "difficulty": str(difficulty),
                "trek_count": int(len(group)),
                "avg_distance_km": _round_or_none(group["distance_km"].mean()),
                "min_distance_km": _round_or_none(group["distance_km"].min()),
                "max_distance_km": _round_or_none(group["distance_km"].max()),
                "avg_duration_min_days": _round_or_none(group["duration_min_days"].mean()),
                "avg_duration_max_days": _round_or_none(group["duration_max_days"].mean()),
                "avg_duration_mid_days": _round_or_none(group["duration_mid_days"].mean()),
                "avg_cost_min_inr": _round_or_none(group["cost_min_inr"].mean()),
                "avg_cost_max_inr": _round_or_none(group["cost_max_inr"].mean()),
                "records_with_distance": int(group["distance_km"].notna().sum()),
                "records_with_cost": int(group["cost_min_inr"].notna().sum()),
                "needs_verification_count": int(group["has_needs_verification"].sum()),
            }
        )

    result = pd.DataFrame(rows)
    return result.sort_values(by=["trek_count", "difficulty"], ascending=[False, True]).reset_index(
        drop=True
    )


def build_season_analytics(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate treks by mutually exclusive standardized season group (no double-counting)."""
    grouped = silver_df.assign(
        season_key=silver_df["best_season_std"].fillna("Unknown")
    ).groupby("season_key", dropna=False, sort=True)

    rows = []
    for season_std, group in grouped:
        ordered = group.sort_values("trek_id")
        first = ordered.iloc[0]
        trek_ids = [str(int(v)) for v in ordered["trek_id"].dropna().tolist()]
        trek_names = [str(v) for v in ordered["trek_name"].dropna().tolist()]

        rows.append(
            {
                "season": str(season_std),
                "season_type": first.get("season_type"),
                "start_month": first.get("season_start_month"),
                "end_month": first.get("season_end_month"),
                "active_month_count": (
                    int(first["season_active_month_count"])
                    if pd.notna(first["season_active_month_count"])
                    else None
                ),
                "trek_count": int(len(ordered)),
                "trek_ids": ";".join(trek_ids),
                "trek_names": "; ".join(trek_names),
            }
        )

    result = pd.DataFrame(rows)
    return result.sort_values(by=["trek_count", "season"], ascending=[False, True]).reset_index(
        drop=True
    )
