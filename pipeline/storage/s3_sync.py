"""Controlled CLI to preview or sync local Medallion layers with AWS S3.

Defaults to ``--dry-run`` safety: pass ``--execute`` explicitly to perform real AWS
uploads. Never creates buckets, never deletes S3 objects, never uploads ``archive/``
or ``.env`` files.

Example (PowerShell):
    .\\.venv\\Scripts\\python.exe -m pipeline.storage.s3_sync --layer all --dry-run
    .\\.venv\\Scripts\\python.exe -m pipeline.storage.s3_sync --layer raw --execute --verify
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any

from pipeline.config.storage_config import StorageConfig, load_storage_config
from pipeline.schemas.trek_contract import compute_file_sha256, configure_pipeline_logging
from pipeline.storage.s3_storage import S3StorageAdapter, _should_skip_sync_file

logger = logging.getLogger("pipeline.storage.s3_sync")


def build_sync_plan(
    config: StorageConfig,
    layer: str = "all",
) -> list[dict[str, Any]]:
    """Build deterministic list of ``(local_path, s3_key, size_bytes, sha256)`` items."""
    selected = {"raw", "silver", "gold", "reports"} if layer == "all" else {layer}
    items: list[dict[str, Any]] = []

    def _add_file(path: Path, s3_key: str, item_layer: str) -> None:
        if not path.is_file() or _should_skip_sync_file(path):
            return
        items.append(
            {
                "layer": item_layer,
                "local_path": str(path.resolve()),
                "s3_key": s3_key,
                "size_bytes": path.stat().st_size,
                "sha256": compute_file_sha256(path),
            }
        )

    def _add_dir(base_dir: Path, prefix: str, item_layer: str) -> None:
        if not base_dir.is_dir():
            return
        for fp in sorted(p for p in base_dir.rglob("*") if p.is_file()):
            if _should_skip_sync_file(fp):
                continue
            rel = fp.relative_to(base_dir).as_posix()
            _add_file(fp, config.s3_key(prefix, rel), item_layer)

    if "raw" in selected:
        _add_file(config.raw_trek_csv_path, config.raw_trek_csv_s3_key, "raw")
    if "silver" in selected:
        _add_dir(config.local_root / "silver", config.silver_prefix, "silver")
    if "gold" in selected:
        _add_dir(config.local_root / "gold", config.gold_prefix, "gold")
    if "reports" in selected:
        _add_dir(config.reports_root, config.reports_prefix, "reports")

    return items


def run_sync(
    layer: str = "all",
    dry_run: bool = True,
    overwrite: bool = False,
    verify_content: bool = False,
    config: StorageConfig | None = None,
    adapter: S3StorageAdapter | None = None,
) -> dict[str, Any]:
    """Preview (default) or execute a controlled Medallion sync to AWS S3."""
    cfg = config or load_storage_config()
    plan = build_sync_plan(cfg, layer=layer)
    total_bytes = sum(item["size_bytes"] for item in plan)

    if dry_run:
        return {
            "mode": "dry_run",
            "bucket": cfg.s3_bucket or "<not configured>",
            "region": cfg.s3_region or "<not configured>",
            "layer": layer,
            "file_count": len(plan),
            "total_bytes": total_bytes,
            "files": plan,
        }

    s3 = adapter or S3StorageAdapter.from_config(cfg)
    s3.check_bucket_accessible()

    uploaded: list[dict[str, Any]] = []
    for item in plan:
        uploaded.append(
            s3.upload_file(
                local_path=Path(item["local_path"]),
                key=item["s3_key"],
                overwrite=overwrite,
                verify_sha256=True,
                verify_content_download=verify_content,
                dry_run=False,
            )
        )

    return {
        "mode": "execute",
        "bucket": s3.bucket_name,
        "region": s3.region_name or "<default>",
        "layer": layer,
        "file_count": len(uploaded),
        "total_bytes": sum(item["size_bytes"] for item in uploaded),
        "files": uploaded,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Preview (default --dry-run) or sync Medallion layers to AWS S3."
    )
    parser.add_argument(
        "--layer",
        choices=("raw", "silver", "gold", "reports", "all"),
        default="all",
        help="Medallion layer to preview or upload (default: all).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Show upload plan without making AWS calls (default).",
    )
    mode.add_argument(
        "--execute",
        action="store_true",
        help="Perform actual S3 uploads (requires configured bucket & credentials).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow overwriting existing S3 object keys.",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Stream back uploaded objects to verify full byte-level SHA-256 checksum.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    configure_pipeline_logging()
    args = _parse_args(argv)
    dry_run = not args.execute
    try:
        summary = run_sync(
            layer=args.layer,
            dry_run=dry_run,
            overwrite=args.overwrite,
            verify_content=args.verify,
        )
        print(json.dumps(summary, indent=2, default=str))
        return 0
    except Exception as exc:
        logger.error("S3 sync failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
