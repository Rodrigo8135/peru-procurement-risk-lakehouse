"""Spark session factory with Delta Lake enabled."""

from __future__ import annotations

import logging
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

DEFAULT_MASTER = "local[*]"


def get_spark(app_name: str = "lakehouse", shuffle_partitions: int = 8) -> SparkSession:
    """Return a SparkSession configured for Delta Lake.

    The master URL can be overridden with the SPARK_MASTER environment variable.
    """
    master = os.getenv("SPARK_MASTER", DEFAULT_MASTER)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    logger.info("Spark %s started (master=%s, app=%s)", spark.version, master, app_name)
    return spark