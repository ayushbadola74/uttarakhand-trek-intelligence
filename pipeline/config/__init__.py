"""Configuration package for the Uttarakhand Trek Intelligence pipeline."""

from pipeline.config.storage_config import StorageConfig, load_storage_config

__all__ = ["StorageConfig", "load_storage_config"]
