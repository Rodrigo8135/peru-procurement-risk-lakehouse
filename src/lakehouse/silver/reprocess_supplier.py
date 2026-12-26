"""Rebuild the SUNAT supplier history from a given date, replaying the bronze snapshots."""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.bronze.sunat_padron import BRONZE_TABLE
from lakehouse.control import set_watermark
from lakehouse.silver.sunat_supplier import DIM_TABLE, STEP, run_silver
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)


def rewind_dim(dim: DataFrame, from_date: date) -> DataFrame:
    """Return the dimension exactly as it was before the snapshot of from_date was applied."""
    closed_later = F.col("valid_to") >= F.lit(from_date)  # NULL (still open) is not "closed later"
    return (
        dim.filter(F.col("valid_from") < F.lit(from_date))
        .withColumn("is_current", F.col("is_current") | F.coalesce(closed_later, F.lit(False)))
        .withColumn("valid_to", F.when(~F.col("is_current"), F.col("valid_to")))
        .select(*dim.columns)
    )


def check_replayable(dim_dates: set[date], bronze_dates: set[date], from_date: date) -> None:
    """Refuse to delete history that bronze cannot rebuild."""
    if not any(d >= from_date for d in bronze_dates):
        raise ValueError(f"bronze has no snapshots on or after {from_date}")
    missing = sorted(d for d in dim_dates if d >= from_date and d not in bronze_dates)
    if missing:
        raise ValueError(f"bronze is missing snapshots already in the history: {missing}")


def _dates(df: DataFrame, column: str) -> set[date]:
    return {r[0] for r in df.select(column).distinct().collect()}


def reprocess_from(spark: SparkSession, lakehouse_root: Path, from_date: date) -> list[date]:
    """Rewind the dimension to from_date and apply every later bronze snapshot again.

    The end is always the latest snapshot, because each SCD2 version depends on the previous one.
    If it is interrupted, running it again with the same date is safe.
    """
    dim_path = str(lakehouse_root / DIM_TABLE)
    dim = spark.read.format("delta").load(dim_path)
    bronze = spark.read.format("delta").load(str(lakehouse_root / BRONZE_TABLE))
    check_replayable(_dates(dim, "valid_from"), _dates(bronze, "snapshot_date"), from_date)

    rewind_dim(dim, from_date).write.format("delta").mode("overwrite").save(dim_path)
    set_watermark(spark, lakehouse_root, STEP, from_date - timedelta(days=1))
    logger.info("dim_supplier rewound to before %s", from_date)
    return run_silver(spark, lakehouse_root)


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild the supplier history from a date onwards.")
    parser.add_argument("--from-date", type=date.fromisoformat, required=True, help="YYYY-MM-DD")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))

    spark = get_spark("reprocess_dim_supplier")
    try:
        replayed = reprocess_from(spark, lakehouse_root, args.from_date)
        dim = spark.read.format("delta").load(str(lakehouse_root / DIM_TABLE))
        logger.info(
            "Replayed %d snapshots. dim_supplier: %d versions, %d current",
            len(replayed), dim.count(), dim.filter("is_current").count(),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
