"""Spark session factory with Delta Lake enabled."""

from __future__ import annotations

import logging
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

DEFAULT_MASTER = "local[*]"
DEFAULT_DRIVER_MEMORY = "4g"


def get_spark(app_name: str = "lakehouse", shuffle_partitions: int = 8) -> SparkSession:
    """Return a SparkSession configured for Delta Lake.

    SPARK_MASTER and SPARK_DRIVER_MEMORY environment variables override the defaults.
    """
    master = os.getenv("SPARK_MASTER", DEFAULT_MASTER)
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", DEFAULT_DRIVER_MEMORY)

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
        .config("spark.driver.memory", driver_memory)
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    logger.info(
        "Spark %s started (master=%s, app=%s, driver_memory=%s)",
        spark.version, master, app_name, driver_memory,
    )
    return spark