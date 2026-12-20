"""Silver layer for SUNAT suppliers: cleaning and SCD type 2 history."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

TRACKED_COLUMNS = ["razon_social", "estado", "condicion_domicilio", "ubigeo"]
NULL_MARKERS = ["-", ""]
RUC_PATTERN = r"^20\d{9}$"
DIM_COLUMNS = ["ruc", *TRACKED_COLUMNS, "attr_hash"]


def _clean(col_name: str) -> Column:
    """Trim spaces and turn SUNAT's empty markers ('-' or '') into real NULLs."""
    value = F.trim(F.col(col_name))
    return F.when(value.isin(NULL_MARKERS), None).otherwise(value).alias(col_name)


def attr_hash(columns: list[str]) -> Column:
    """Fingerprint of the tracked attributes; NULLs become a fixed marker so they compare safely."""
    parts = [F.coalesce(F.col(c), F.lit("<null>")) for c in columns]
    return F.sha2(F.concat_ws("||", *parts), 256)


def clean_snapshot(bronze_snapshot: DataFrame) -> DataFrame:
    """Return one clean row per company RUC, with a hash of the tracked attributes."""
    cleaned = bronze_snapshot.select(
        F.trim(F.col("ruc")).alias("ruc"),
        *[_clean(c) for c in TRACKED_COLUMNS],
    )
    return (
        cleaned.filter(F.col("ruc").rlike(RUC_PATTERN))
        .dropDuplicates(["ruc"])
        .withColumn("attr_hash", attr_hash(TRACKED_COLUMNS))
    )


def apply_scd2(spark: SparkSession, snapshot: DataFrame, snapshot_date: date, dim_path: Path) -> None:
    """Merge one clean snapshot into the SCD2 dimension, in a single Delta transaction.

    - new RUC                -> insert as current version
    - same RUC, same hash    -> nothing
    - same RUC, new hash     -> close the current version and insert the new one
    """
    snap = snapshot.withColumn("snapshot_date", F.lit(snapshot_date))

    if not DeltaTable.isDeltaTable(spark, str(dim_path)):
        (
            snap.select(
                *DIM_COLUMNS,
                F.col("snapshot_date").alias("valid_from"),
                F.lit(None).cast("date").alias("valid_to"),
                F.lit(True).alias("is_current"),
            )
            .write.format("delta")
            .save(str(dim_path))
        )
        return

    dim = DeltaTable.forPath(spark, str(dim_path))

    current = dim.toDF().filter("is_current").select("ruc", F.col("attr_hash").alias("current_hash"))
    changed = (
        snap.join(current, "ruc")
        .filter(F.col("attr_hash") != F.col("current_hash"))
        .drop("current_hash")
    )

    staged = snap.withColumn("merge_key", F.col("ruc")).unionByName(
        changed.withColumn("merge_key", F.lit(None).cast("string"))
    )

    insert_values = {c: f"s.{c}" for c in DIM_COLUMNS}
    insert_values |= {
        "valid_from": "s.snapshot_date",
        "valid_to": "CAST(NULL AS DATE)",
        "is_current": "true",
    }

    (
        dim.alias("t")
        .merge(staged.alias("s"), "t.ruc = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t.attr_hash <> s.attr_hash",
            set={"is_current": "false", "valid_to": "s.snapshot_date"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )