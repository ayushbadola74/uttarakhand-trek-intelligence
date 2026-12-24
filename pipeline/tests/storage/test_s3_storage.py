"""Mocked unit tests for StorageConfig, S3StorageAdapter, and s3_sync CLI.

Zero real AWS credentials, buckets, or network calls are required.
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import (
    ClientError,
    EndpointConnectionError,
    NoCredentialsError,
)

from pipeline.config.storage_config import load_storage_config
from pipeline.schemas.trek_contract import compute_file_sha256
from pipeline.storage import (
    S3AuthenticationError,
    S3ConfigurationError,
    S3IntegrityError,
    S3NetworkError,
    S3ObjectExistsError,
    S3ObjectNotFoundError,
    S3StorageAdapter,
)
from pipeline.storage.s3_sync import build_sync_plan, run_sync


def _client_error(code: str, status: int = 400, op: str = "HeadObject") -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": f"Mocked {code}"}, "ResponseMetadata": {"HTTPStatusCode": status}},
        op,
    )


def _make_in_memory_s3_mock() -> tuple[MagicMock, dict[str, dict[str, Any]]]:
    """Create a stateful mocked boto3 S3 client supporting head/put/get/list."""
    store: dict[str, dict[str, Any]] = {}
    client = MagicMock()

    def head_bucket(Bucket: str) -> dict[str, Any]:
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def put_object(
        Bucket: str,
        Key: str,
        Body: Any,
        ContentType: str = "application/octet-stream",
        ServerSideEncryption: str | None = None,
        Metadata: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        data = Body.read() if hasattr(Body, "read") else bytes(Body)
        store[Key] = {
            "body": data,
            "ContentLength": len(data),
            "ContentType": ContentType,
            "ETag": '"mock-etag"',
            "ServerSideEncryption": ServerSideEncryption,
            "Metadata": dict(Metadata or {}),
        }
        return {"ETag": '"mock-etag"', "ServerSideEncryption": ServerSideEncryption}

    def head_object(Bucket: str, Key: str) -> dict[str, Any]:
        if Key not in store:
            raise _client_error("404", status=404, op="HeadObject")
        obj = store[Key]
        return {
            "ContentLength": obj["ContentLength"],
            "ContentType": obj["ContentType"],
            "ETag": obj["ETag"],
            "ServerSideEncryption": obj["ServerSideEncryption"],
            "Metadata": dict(obj["Metadata"]),
        }

    def get_object(Bucket: str, Key: str) -> dict[str, Any]:
        if Key not in store:
            raise _client_error("NoSuchKey", status=404, op="GetObject")
        return {"Body": io.BytesIO(store[Key]["body"]), "Metadata": dict(store[Key]["Metadata"])}

    def list_objects_v2(Bucket: str, Prefix: str = "", ContinuationToken: str | None = None) -> dict[str, Any]:
        matches = [
            {"Key": k, "Size": v["ContentLength"], "ETag": v["ETag"]}
            for k, v in sorted(store.items())
            if k.startswith(Prefix)
        ]
        # Simple 2-item pagination test when > 2 objects exist
        if len(matches) > 2 and ContinuationToken is None:
            return {"Contents": matches[:2], "IsTruncated": True, "NextContinuationToken": "page2"}
        if ContinuationToken == "page2":
            return {"Contents": matches[2:], "IsTruncated": False}
        return {"Contents": matches, "IsTruncated": False}

    client.head_bucket.side_effect = head_bucket
    client.put_object.side_effect = put_object
    client.head_object.side_effect = head_object
    client.get_object.side_effect = get_object
    client.list_objects_v2.side_effect = list_objects_v2
    return client, store


def test_local_storage_config_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("STORAGE_BACKEND", "S3_BUCKET_NAME", "AWS_S3_BUCKET", "AWS_REGION", "AWS_DEFAULT_REGION"):
        monkeypatch.delenv(var, raising=False)
    cfg = load_storage_config()
    assert cfg.backend == "local"
    assert cfg.s3_bucket == ""
    assert cfg.s3_region == ""
    assert Path(cfg.silver_uri).name == "silver"
    assert Path(cfg.gold_uri).name == "gold"
    assert Path(cfg.reports_uri).name == "reports"
    assert cfg.raw_trek_csv_path.name == "Trek_100.csv"


def test_s3_storage_config_supports_new_and_legacy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "s3")
    monkeypatch.setenv("S3_BUCKET_NAME", "test-trek-bucket")
    monkeypatch.setenv("AWS_REGION", "ap-south-1")
    monkeypatch.setenv("S3_RAW_PREFIX", "raw/")
    monkeypatch.setenv("S3_SILVER_PREFIX", "/silver/")
    monkeypatch.setenv("S3_GOLD_PREFIX", "gold/")
    monkeypatch.setenv("S3_REPORTS_PREFIX", "reports/")

    cfg = load_storage_config()
    assert cfg.backend == "s3"
    assert cfg.s3_bucket == "test-trek-bucket"
    assert cfg.raw_trek_csv_uri == "s3://test-trek-bucket/raw/treks/Trek_100.csv"
    assert cfg.silver_uri == "s3://test-trek-bucket/silver"
    assert cfg.gold_uri == "s3://test-trek-bucket/gold"
    assert cfg.reports_uri == "s3://test-trek-bucket/reports"

    # Backward-compatible fallback to AWS_S3_BUCKET
    monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
    monkeypatch.setenv("AWS_S3_BUCKET", "legacy-bucket")
    assert load_storage_config().s3_bucket == "legacy-bucket"


def test_s3_missing_bucket_configuration_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "s3")
    monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
    monkeypatch.delenv("AWS_S3_BUCKET", raising=False)
    cfg = load_storage_config()
    with pytest.raises(ValueError, match="S3_BUCKET_NAME"):
        _ = cfg.silver_uri
    with pytest.raises(S3ConfigurationError):
        S3StorageAdapter.from_config(cfg)


def test_missing_aws_credentials_and_auth_errors() -> None:
    client = MagicMock()
    client.head_bucket.side_effect = NoCredentialsError()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", client=client)
    with pytest.raises(S3AuthenticationError, match="credentials missing"):
        adapter.check_bucket_accessible()

    client.head_bucket.side_effect = _client_error("AccessDenied", status=403, op="HeadBucket")
    with pytest.raises(S3AuthenticationError, match="permission denied"):
        adapter.check_bucket_accessible()

    client.head_bucket.side_effect = EndpointConnectionError(endpoint_url="https://s3.amazonaws.com")
    with pytest.raises(S3NetworkError):
        adapter.check_bucket_accessible()


def test_mocked_bucket_access_and_no_delete_method() -> None:
    client, _ = _make_in_memory_s3_mock()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", region_name="ap-south-1", client=client)
    assert adapter.check_bucket_accessible() is True
    assert not hasattr(adapter, "delete_object")
    assert not hasattr(adapter, "delete_file")
    assert not hasattr(adapter, "create_bucket")


def test_mocked_upload_overwrite_guard_and_sha256_verify(tmp_path: Path) -> None:
    src = tmp_path / "Trek_100.csv"
    src.write_text("trek_id,trek_name\n1,Nag Tibba\n", encoding="utf-8")
    expected_sha = compute_file_sha256(src)

    client, store = _make_in_memory_s3_mock()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", client=client)

    res = adapter.upload_file(src, "raw/treks/Trek_100.csv", verify_content_download=True)
    assert res["status"] == "uploaded"
    assert res["verified"] is True
    assert res["server_side_encryption"] == "AES256"
    assert store["raw/treks/Trek_100.csv"]["ServerSideEncryption"] == "AES256"
    assert store["raw/treks/Trek_100.csv"]["Metadata"]["sha256"] == expected_sha

    # Overwrite blocked by default
    with pytest.raises(S3ObjectExistsError):
        adapter.upload_file(src, "raw/treks/Trek_100.csv", overwrite=False)

    # Explicit overwrite succeeds
    res2 = adapter.upload_file(src, "raw/treks/Trek_100.csv", overwrite=True)
    assert res2["status"] == "uploaded"


def test_mocked_download_exists_metadata_and_missing_object(tmp_path: Path) -> None:
    src = tmp_path / "sample.json"
    src.write_text('{"ok": true}\n', encoding="utf-8")

    client, _ = _make_in_memory_s3_mock()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", client=client)

    assert adapter.object_exists("reports/sample.json") is False
    with pytest.raises(S3ObjectNotFoundError):
        adapter.get_object_metadata("reports/sample.json")

    adapter.upload_file(src, "reports/sample.json")
    assert adapter.object_exists("reports/sample.json") is True

    dst = tmp_path / "downloaded.json"
    dl = adapter.download_file("reports/sample.json", dst, verify_sha256=True)
    assert dl["verified"] is True
    assert compute_file_sha256(dst) == compute_file_sha256(src)

    # Integrity failure raised on wrong checksum
    with pytest.raises(S3IntegrityError):
        adapter.download_file(
            "reports/sample.json",
            tmp_path / "bad.json",
            expected_sha256="0" * 64,
        )


def test_mocked_directory_sync_skips_crc_and_paginates_list(tmp_path: Path) -> None:
    pq_dir = tmp_path / "treks_silver.parquet"
    pq_dir.mkdir()
    (pq_dir / "_SUCCESS").write_text("", encoding="utf-8")
    (pq_dir / "._SUCCESS.crc").write_bytes(b"crc")
    (pq_dir / "part-00000.snappy.parquet").write_bytes(b"PAR1-part0")
    (pq_dir / "part-00001.snappy.parquet").write_bytes(b"PAR1-part1")
    (pq_dir / ".part-00000.crc").write_bytes(b"crc")

    client, store = _make_in_memory_s3_mock()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", client=client)

    uploaded = adapter.upload_directory(pq_dir, "silver/treks_silver.parquet")
    assert len(uploaded) == 3  # _SUCCESS + 2 parquet parts; .crc files skipped
    assert all(not key.endswith(".crc") for key in store)

    # Paginated list_objects (>2 objects triggers 2 pages in mock)
    listed = adapter.list_objects("silver/treks_silver.parquet/")
    assert len(listed) == 3

    restore_dir = tmp_path / "restored"
    downloaded = adapter.download_directory("silver/treks_silver.parquet", restore_dir)
    assert len(downloaded) == 3
    assert (restore_dir / "_SUCCESS").is_file()
    assert (restore_dir / "part-00000.snappy.parquet").read_bytes() == b"PAR1-part0"


def test_security_blocks_sensitive_and_archive_uploads(tmp_path: Path) -> None:
    client, _ = _make_in_memory_s3_mock()
    adapter = S3StorageAdapter(bucket_name="mock-bucket", client=client)

    for bad_name in (".env", ".env.local", "secret.pem", "private.key", "aws_credentials.txt"):
        fp = tmp_path / bad_name
        fp.write_text("dummy", encoding="utf-8")
        with pytest.raises(S3ConfigurationError, match="Refusing to upload"):
            adapter.upload_file(fp, f"raw/{bad_name}")

    archive_file = tmp_path / "archive" / "phase2_pandas" / "treks_cleaned.csv"
    archive_file.parent.mkdir(parents=True)
    archive_file.write_text("id\n1\n", encoding="utf-8")
    with pytest.raises(S3ConfigurationError, match="archived"):
        adapter.upload_file(archive_file, "silver/treks_cleaned.csv")


def test_sync_plan_and_dry_run_exclude_archive_and_crc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
    monkeypatch.delenv("AWS_S3_BUCKET", raising=False)
    cfg = load_storage_config()

    plan = build_sync_plan(cfg, layer="all")
    keys = [item["s3_key"] for item in plan]
    assert "raw/treks/Trek_100.csv" in keys
    assert any(k.startswith("silver/treks_silver.parquet/") for k in keys)
    assert any(k.startswith("gold/trek_summary.parquet/") for k in keys)
    assert any(k.startswith("gold/region_analytics.parquet/") for k in keys)
    assert any(k.startswith("reports/") for k in keys)
    assert all("archive" not in k for k in keys)
    assert all(not k.endswith(".crc") for k in keys)

    dry = run_sync(layer="raw", dry_run=True, config=cfg)
    assert dry["mode"] == "dry_run"
    assert dry["file_count"] == 1
    assert dry["files"][0]["s3_key"] == "raw/treks/Trek_100.csv"
