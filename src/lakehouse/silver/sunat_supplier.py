"""Silver layer for SUNAT suppliers: cleaning and SCD type 2 history."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

TRACKED_COLUMNS = ["razon_social", "estado", "condicion_domicilio", "ubigeo"]
NULL_MARKERS = ["-", ""]
RUC_PATTERN = r"^20\d{9}$"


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