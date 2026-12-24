"""Shared SparkSession fixture for Phase 3 PySpark tests."""

from __future__ import annotations

import pytest

from pipeline.pyspark.spark_session import create_spark_session, stop_spark_session


@pytest.fixture(scope="session")
def spark():
    session, _ = create_spark_session(
        app_name="UttarakhandTrekIntelligence-Tests",
        master="local[2]",
        shuffle_partitions=2,
        log_level="ERROR",
    )
    yield session
    stop_spark_session(session)
