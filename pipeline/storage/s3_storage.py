"""Reusable boto3-based AWS S3 storage adapter (no bucket creation, no object deletion).

Implements safe Medallion-layer uploads, downloads, existence checks, prefix listing,
metadata retrieval, and SHA-256 integrity verification with default SSE-S3 encryption.
Credentials are resolved exclusively through standard AWS SDK chains (IAM roles,
AWS SSO, AWS CLI profile, or standard environment variables) and are never logged.
"""

from __future__ import annotations

import hashlib
import logging
import mimetypes
import os
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    NoCredentialsError,
    PartialCredentialsError,
    ReadTimeoutError,
)

from pipeline.config.storage_config import StorageConfig, load_storage_config
from pipeline.schemas.trek_contract import compute_file_sha256

logger = logging.getLogger(__name__)

# Files excluded from directory sync for cleanliness and security
IGNORED_FILE_NAMES: frozenset[str] = frozenset({".gitkeep"})
IGNORED_SUFFIXES: tuple[str, ...] = (".crc",)
FORBIDDEN_FILE_PATTERNS: tuple[str, ...] = (".env", "aws_credentials")
FORBIDDEN_SUFFIXES: tuple[str, ...] = (".pem", ".key")


class S3StorageError(RuntimeError):
    """Base exception for S3 storage adapter errors."""


class S3ConfigurationError(S3StorageError):
    """Raised when bucket or S3 configuration is missing or invalid."""


class S3AuthenticationError(S3StorageError):
    """Raised when AWS credentials are missing, expired, or lack permission."""


class S3ObjectNotFoundError(S3StorageError):
    """Raised when a requested S3 object does not exist."""


class S3ObjectExistsError(S3StorageError):
    """Raised when uploading to an existing object key with overwrite=False."""


class S3IntegrityError(S3StorageError):
    """Raised when SHA-256 verification fails after upload or download."""


class S3NetworkError(S3StorageError):
    """Raised when connecting to AWS S3 fails due to network or timeout errors."""


def _guess_content_type(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return "text/csv; charset=utf-8"
    if suffix == ".json":
        return "application/json; charset=utf-8"
    if suffix == ".parquet":
        return "application/octet-stream"
    if path.name == "_SUCCESS":
        return "text/plain"
    guessed, _ = mimetypes.guess_type(path.name)
    return guessed or "application/octet-stream"


def _is_forbidden_upload(path: Path) -> str | None:
    """Block accidental upload of credentials, env files, keys, or archive data."""
    name_lower = path.name.lower()
    parts_lower = [part.lower() for part in path.parts]
    if any(name_lower == pat or name_lower.startswith(f"{pat}.") for pat in FORBIDDEN_FILE_PATTERNS):
        return f"Refusing to upload potentially sensitive file: {path.name}"
    if name_lower.endswith(FORBIDDEN_SUFFIXES):
        return f"Refusing to upload private key/certificate file: {path.name}"
    if "archive" in parts_lower:
        return f"Refusing to upload archived dataset to active S3 prefix: {path}"
    return None


def _should_skip_sync_file(path: Path) -> bool:
    """Skip local placeholders (.gitkeep) and Hadoop local CRC checksum files."""
    return path.name in IGNORED_FILE_NAMES or path.name.endswith(IGNORED_SUFFIXES)


def _error_code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code", ""))


def _http_status(exc: ClientError) -> int:
    return int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)


def _compute_stream_sha256(body: Any) -> str:
    digest = hashlib.sha256()
    for chunk in iter(lambda: body.read(65536), b""):
        digest.update(chunk)
    return digest.hexdigest().upper()


class S3StorageAdapter:
    """Safe, reusable S3 adapter bound to a single configured bucket.

    Intentionally does **not** expose bucket-creation or object-deletion methods.
    """

    def __init__(
        self,
        bucket_name: str,
        region_name: str | None = None,
        profile_name: str | None = None,
        client: Any | None = None,
    ) -> None:
        cleaned_bucket = str(bucket_name or "").strip()
        if not cleaned_bucket:
            raise S3ConfigurationError(
                "S3 bucket name is required. Set S3_BUCKET_NAME (or AWS_S3_BUCKET)."
            )
        self.bucket_name = cleaned_bucket
        self.region_name = (region_name or "").strip() or None
        self.profile_name = (profile_name or "").strip() or None

        if client is not None:
            self._client = client
        else:
            session_kwargs: dict[str, Any] = {}
            if self.profile_name:
                session_kwargs["profile_name"] = self.profile_name
            if self.region_name:
                session_kwargs["region_name"] = self.region_name
            session = boto3.Session(**session_kwargs)
            self._client = session.client("s3")

    @classmethod
    def from_config(
        cls,
        config: StorageConfig | None = None,
        client: Any | None = None,
    ) -> "S3StorageAdapter":
        """Construct an adapter from :class:`StorageConfig` and standard AWS profile env."""
        cfg = config or load_storage_config()
        profile = os.getenv("AWS_PROFILE", "").strip() or None
        return cls(
            bucket_name=cfg.s3_bucket,
            region_name=cfg.s3_region or None,
            profile_name=profile,
            client=client,
        )

    def _handle_exception(self, exc: Exception, context: str, key: str | None = None) -> None:
        target = f"s3://{self.bucket_name}/{key}" if key else f"s3://{self.bucket_name}"
        if isinstance(exc, (NoCredentialsError, PartialCredentialsError)):
            raise S3AuthenticationError(
                f"AWS credentials missing or incomplete during {context} ({target}). "
                "Configure an AWS CLI profile, AWS SSO session, or IAM role."
            ) from exc
        if isinstance(exc, ClientError):
            code = _error_code(exc)
            status = _http_status(exc)
            if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                raise S3ObjectNotFoundError(
                    f"S3 object or bucket not found during {context}: {target} (code={code or status})"
                ) from exc
            if code in {"403", "AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken"} or status == 403:
                raise S3AuthenticationError(
                    f"AWS authentication/permission denied during {context}: {target} (code={code or status})"
                ) from exc
            if code == "NoSuchBucket":
                raise S3ConfigurationError(
                    f"Configured S3 bucket does not exist: {self.bucket_name}"
                ) from exc
            raise S3StorageError(
                f"S3 error during {context} ({target}): code={code or status}"
            ) from exc
        if isinstance(exc, (EndpointConnectionError, ConnectTimeoutError, ReadTimeoutError)):
            raise S3NetworkError(
                f"Network/timeout error connecting to S3 during {context} ({target})."
            ) from exc
        if isinstance(exc, BotoCoreError):
            raise S3NetworkError(
                f"AWS transport error during {context} ({target}): {type(exc).__name__}"
            ) from exc
        raise exc

    def check_bucket_accessible(self) -> bool:
        """Check whether the configured bucket exists and is accessible (HeadBucket)."""
        try:
            self._client.head_bucket(Bucket=self.bucket_name)
            logger.info("Verified S3 bucket accessibility: s3://%s", self.bucket_name)
            return True
        except Exception as exc:
            self._handle_exception(exc, "head_bucket")
            return False  # pragma: no cover

    def get_object_metadata(self, key: str) -> dict[str, Any]:
        """Return HeadObject metadata dictionary for ``key``."""
        clean_key = key.lstrip("/")
        try:
            resp = self._client.head_object(Bucket=self.bucket_name, Key=clean_key)
        except Exception as exc:
            self._handle_exception(exc, "head_object", clean_key)
            raise  # pragma: no cover
        return {
            "bucket": self.bucket_name,
            "key": clean_key,
            "content_length": int(resp.get("ContentLength", 0)),
            "content_type": resp.get("ContentType"),
            "etag": str(resp.get("ETag", "")).strip('"'),
            "last_modified": resp.get("LastModified"),
            "server_side_encryption": resp.get("ServerSideEncryption"),
            "metadata": dict(resp.get("Metadata") or {}),
        }

    def object_exists(self, key: str) -> bool:
        """Return True if ``key`` exists in the bucket, False if missing (404)."""
        clean_key = key.lstrip("/")
        try:
            self._client.head_object(Bucket=self.bucket_name, Key=clean_key)
            return True
        except ClientError as exc:
            code = _error_code(exc)
            status = _http_status(exc)
            if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                return False
            self._handle_exception(exc, "object_exists", clean_key)
            return False  # pragma: no cover
        except Exception as exc:
            self._handle_exception(exc, "object_exists", clean_key)
            return False  # pragma: no cover

    def list_objects(self, prefix: str = "") -> list[dict[str, Any]]:
        """List objects under ``prefix`` (paginated)."""
        clean_prefix = prefix.strip().lstrip("/")
        objects: list[dict[str, Any]] = []
        continuation_token: str | None = None

        try:
            while True:
                params: dict[str, Any] = {"Bucket": self.bucket_name, "Prefix": clean_prefix}
                if continuation_token:
                    params["ContinuationToken"] = continuation_token
                resp = self._client.list_objects_v2(**params)
                for item in resp.get("Contents") or []:
                    objects.append(
                        {
                            "key": item["Key"],
                            "size": int(item.get("Size", 0)),
                            "etag": str(item.get("ETag", "")).strip('"'),
                            "last_modified": item.get("LastModified"),
                        }
                    )
                if not resp.get("IsTruncated"):
                    break
                continuation_token = resp.get("NextContinuationToken")
        except Exception as exc:
            self._handle_exception(exc, "list_objects_v2", clean_prefix)

        logger.info("Listed %d objects under s3://%s/%s", len(objects), self.bucket_name, clean_prefix)
        return objects

    def verify_object_sha256(self, key: str, expected_sha256: str) -> bool:
        """Stream an S3 object and verify its SHA-256 matches ``expected_sha256``."""
        clean_key = key.lstrip("/")
        expected = expected_sha256.strip().upper()
        try:
            resp = self._client.get_object(Bucket=self.bucket_name, Key=clean_key)
            body = resp["Body"]
            try:
                actual = _compute_stream_sha256(body)
            finally:
                if hasattr(body, "close"):
                    body.close()
        except Exception as exc:
            self._handle_exception(exc, "verify_object_sha256", clean_key)
            raise  # pragma: no cover

        if actual != expected:
            raise S3IntegrityError(
                f"SHA-256 mismatch for s3://{self.bucket_name}/{clean_key}: "
                f"expected={expected}, actual={actual}"
            )
        return True

    def upload_file(
        self,
        local_path: Path,
        key: str,
        overwrite: bool = False,
        verify_sha256: bool = True,
        verify_content_download: bool = False,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Upload a single local file to S3 with SSE-S3 encryption and SHA-256 metadata.

        Never modifies or deletes the local source file. Raises
        :class:`S3ObjectExistsError` when ``overwrite=False`` and the key already exists.
        """
        src = Path(local_path).resolve()
        if not src.is_file():
            raise FileNotFoundError(f"Local file not found for upload: {src}")

        forbidden_reason = _is_forbidden_upload(src)
        if forbidden_reason:
            raise S3ConfigurationError(forbidden_reason)

        clean_key = key.lstrip("/")
        sha256 = compute_file_sha256(src)
        size_bytes = src.stat().st_size
        content_type = _guess_content_type(src)

        if dry_run:
            logger.info("[DRY RUN] Would upload %s -> s3://%s/%s (%d B)", src, self.bucket_name, clean_key, size_bytes)
            return {
                "bucket": self.bucket_name,
                "key": clean_key,
                "local_path": str(src),
                "size_bytes": size_bytes,
                "sha256": sha256,
                "content_type": content_type,
                "server_side_encryption": "AES256",
                "status": "dry_run",
            }

        if not overwrite and self.object_exists(clean_key):
            raise S3ObjectExistsError(
                f"S3 object already exists (pass overwrite=True to replace): "
                f"s3://{self.bucket_name}/{clean_key}"
            )

        try:
            with src.open("rb") as handle:
                self._client.put_object(
                    Bucket=self.bucket_name,
                    Key=clean_key,
                    Body=handle,
                    ContentType=content_type,
                    ServerSideEncryption="AES256",
                    Metadata={"sha256": sha256},
                )
        except Exception as exc:
            self._handle_exception(exc, "put_object", clean_key)

        verified = False
        if verify_content_download:
            verified = self.verify_object_sha256(clean_key, sha256)
        elif verify_sha256:
            meta = self.get_object_metadata(clean_key)
            remote_sha = str(meta["metadata"].get("sha256", "")).upper()
            if remote_sha != sha256:
                raise S3IntegrityError(
                    f"Uploaded metadata SHA-256 mismatch for s3://{self.bucket_name}/{clean_key}: "
                    f"expected={sha256}, remote={remote_sha}"
                )
            if meta["content_length"] != size_bytes:
                raise S3IntegrityError(
                    f"Uploaded size mismatch for s3://{self.bucket_name}/{clean_key}: "
                    f"expected={size_bytes}, remote={meta['content_length']}"
                )
            verified = True

        logger.info(
            "Uploaded %s -> s3://%s/%s (%d B, sha256=%s..., verified=%s)",
            src.name,
            self.bucket_name,
            clean_key,
            size_bytes,
            sha256[:12],
            verified,
        )
        return {
            "bucket": self.bucket_name,
            "key": clean_key,
            "local_path": str(src),
            "size_bytes": size_bytes,
            "sha256": sha256,
            "content_type": content_type,
            "server_side_encryption": "AES256",
            "verified": verified,
            "status": "uploaded",
        }

    def download_file(
        self,
        key: str,
        local_path: Path,
        expected_sha256: str | None = None,
        verify_sha256: bool = True,
        overwrite: bool = False,
    ) -> dict[str, Any]:
        """Download an S3 object to ``local_path`` and verify SHA-256 integrity."""
        clean_key = key.lstrip("/")
        dst = Path(local_path).resolve()
        if dst.exists() and not overwrite:
            raise FileExistsError(
                f"Local destination already exists (pass overwrite=True to replace): {dst}"
            )

        meta = self.get_object_metadata(clean_key)
        expected = (
            expected_sha256.strip().upper()
            if expected_sha256
            else str(meta["metadata"].get("sha256", "")).strip().upper() or None
        )

        dst.parent.mkdir(parents=True, exist_ok=True)
        try:
            resp = self._client.get_object(Bucket=self.bucket_name, Key=clean_key)
            body = resp["Body"]
            try:
                with dst.open("wb") as handle:
                    for chunk in iter(lambda: body.read(65536), b""):
                        handle.write(chunk)
            finally:
                if hasattr(body, "close"):
                    body.close()
        except Exception as exc:
            self._handle_exception(exc, "get_object", clean_key)

        actual_sha = compute_file_sha256(dst)
        verified = False
        if verify_sha256 and expected:
            if actual_sha != expected:
                raise S3IntegrityError(
                    f"Downloaded SHA-256 mismatch for {dst}: "
                    f"expected={expected}, actual={actual_sha}"
                )
            verified = True

        logger.info(
            "Downloaded s3://%s/%s -> %s (%d B, verified=%s)",
            self.bucket_name,
            clean_key,
            dst.name,
            dst.stat().st_size,
            verified,
        )
        return {
            "bucket": self.bucket_name,
            "key": clean_key,
            "local_path": str(dst),
            "size_bytes": dst.stat().st_size,
            "sha256": actual_sha,
            "expected_sha256": expected,
            "verified": verified,
            "status": "downloaded",
        }

    def upload_directory(
        self,
        local_dir: Path,
        s3_prefix: str,
        overwrite: bool = False,
        verify_sha256: bool = True,
        dry_run: bool = False,
    ) -> list[dict[str, Any]]:
        """Upload all valid files in ``local_dir`` preserving relative structure (e.g. Parquet dirs)."""
        root = Path(local_dir).resolve()
        if not root.is_dir():
            raise FileNotFoundError(f"Local directory not found for upload: {root}")

        prefix = s3_prefix.strip().strip("/")
        results: list[dict[str, Any]] = []
        for file_path in sorted(p for p in root.rglob("*") if p.is_file()):
            if _should_skip_sync_file(file_path):
                continue
            rel_posix = file_path.relative_to(root).as_posix()
            key = f"{prefix}/{rel_posix}" if prefix else rel_posix
            results.append(
                self.upload_file(
                    local_path=file_path,
                    key=key,
                    overwrite=overwrite,
                    verify_sha256=verify_sha256,
                    dry_run=dry_run,
                )
            )
        return results

    def download_directory(
        self,
        s3_prefix: str,
        local_dir: Path,
        overwrite: bool = False,
        verify_sha256: bool = True,
    ) -> list[dict[str, Any]]:
        """Download all objects under ``s3_prefix`` into ``local_dir`` preserving structure."""
        prefix = s3_prefix.strip().strip("/")
        prefix_with_slash = f"{prefix}/" if prefix else ""
        root = Path(local_dir).resolve()
        root.mkdir(parents=True, exist_ok=True)

        objects = self.list_objects(prefix_with_slash)
        results: list[dict[str, Any]] = []
        for obj in objects:
            key = obj["key"]
            rel = key[len(prefix_with_slash) :] if prefix_with_slash and key.startswith(prefix_with_slash) else key
            if not rel or rel.endswith("/"):
                continue
            target = root / rel
            results.append(
                self.download_file(
                    key=key,
                    local_path=target,
                    overwrite=overwrite,
                    verify_sha256=verify_sha256,
                )
            )
        return results
