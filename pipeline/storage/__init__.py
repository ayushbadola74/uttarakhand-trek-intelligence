"""Reusable storage adapters for Uttarakhand Trek Intelligence (local & AWS S3)."""

from pipeline.storage.s3_storage import (
    S3AuthenticationError,
    S3ConfigurationError,
    S3IntegrityError,
    S3NetworkError,
    S3ObjectExistsError,
    S3ObjectNotFoundError,
    S3StorageAdapter,
    S3StorageError,
)

__all__ = [
    "S3AuthenticationError",
    "S3ConfigurationError",
    "S3IntegrityError",
    "S3NetworkError",
    "S3ObjectExistsError",
    "S3ObjectNotFoundError",
    "S3StorageAdapter",
    "S3StorageError",
]
