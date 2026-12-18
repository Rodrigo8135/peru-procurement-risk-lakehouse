"""Shared pytest fixtures."""

import pytest
from pyspark.sql import SparkSession

from lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """One SparkSession shared by all tests (starting Spark is slow)."""
    session = get_spark(app_name="tests", shuffle_partitions=1)
    yield session
    session.stop()