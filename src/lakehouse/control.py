"""Control table that remembers the last snapshot processed by each pipeline step."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

WATERMARKS_TABLE = "control/watermarks"


def get_watermark(spark: SparkSession, lakehouse_root: Path, step: str) -> date | None:
    """Return the last snapshot date processed by `step`, or None if it never ran."""
    path = lakehouse_root / WATERMARKS_TABLE
    if not DeltaTable.isDeltaTable(spark, str(path)):
        return None
    rows = spark.read.format("delta").load(str(path)).filter(F.col("step") == step).collect()
    return rows[0]["last_snapshot_date"] if rows else None


def set_watermark(spark: SparkSession, lakehouse_root: Path, step: str, snapshot_date: date) -> None:
    """Record that `step` has processed everything up to `snapshot_date` (upsert by step)."""
    path = lakehouse_root / WATERMARKS_TABLE
    new = spark.createDataFrame(
        [(step, snapshot_date)], "step string, last_snapshot_date date"
    ).withColumn("updated_at", F.current_timestamp())

    if not DeltaTable.isDeltaTable(spark, str(path)):
        new.write.format("delta").save(str(path))
        return

    (
        DeltaTable.forPath(spark, str(path)).alias("t")
        .merge(new.alias("s"), "t.step = s.step")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )