"""Safe, read-only CSV loader for the immutable Raw Trek dataset."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Tuple

import pandas as pd

from pipeline.schemas.trek_contract import compute_file_sha256

logger = logging.getLogger(__name__)

__all__ = ["compute_file_sha256", "load_raw_treks_csv"]


def load_raw_treks_csv(csv_path: Path) -> Tuple[pd.DataFrame, dict[str, object]]:
    """Load the Raw CSV strictly as strings so no values are silently coerced.

    Args:
        csv_path: Path to the source CSV file.

    Returns:
        Tuple of ``(raw_dataframe, source_metadata)``.

    Raises:
        FileNotFoundError: If ``csv_path`` does not exist.
        ValueError: If the file is empty or unreadable as UTF-8 CSV.
    """
    resolved = Path(csv_path).resolve()
    if not resolved.exists() or not resolved.is_file():
        raise FileNotFoundError(f"Raw trek CSV not found: {resolved}")

    file_size = resolved.stat().st_size
    if file_size == 0:
        raise ValueError(f"Raw trek CSV is empty: {resolved}")

    logger.info("Loading raw CSV: %s (%d bytes)", resolved, file_size)

    try:
        df = pd.read_csv(
            resolved,
            dtype=str,
            keep_default_na=False,
            encoding="utf-8-sig",
        )
    except Exception as exc:
        raise ValueError(f"Failed to read CSV '{resolved}': {exc}") from exc

    if df.empty:
        raise ValueError(f"Raw trek CSV contains header only (0 data rows): {resolved}")

    sha256 = compute_file_sha256(resolved)
    metadata: dict[str, object] = {
        "source_path": str(resolved),
        "file_name": resolved.name,
        "file_size_bytes": file_size,
        "sha256": sha256,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "encoding": "utf-8-sig",
    }

    logger.info(
        "Loaded %d rows x %d columns (SHA-256: %s...)",
        metadata["row_count"],
        metadata["column_count"],
        sha256[:12],
    )
    return df, metadata
