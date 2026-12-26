"""Silver layer for OECE awards: one clean, typed row per award."""

from __future__ import annotations

import logging
import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.bronze.oece import TABLES
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

AWARDS_TABLE = TABLES["com_awards.csv"]
SUPPLIERS_TABLE = TABLES["com_awa_suppliers.csv"]
CONTRACTS_TABLE = TABLES["com_contracts.csv"]
SILVER_TABLE = "silver/oece_award"

AWARD_COLUMNS = [
    "award_id", "ocid", "award_date", "amount", "currency",
    "supplier_id", "supplier_name", "supplier_type",
    "contract_count", "first_signed_date", "source_month",
]


def _local_date(col_name: str) -> Column:
    """Date as written by the source ('2026-10-23T00:00:00-05:00' -> 2026-10-23); invalid -> NULL."""
    return F.substring(F.col(col_name), 1, 10).try_cast("date")


def supplier_type(supplier_id: Column) -> Column:
    """Classify a supplier by the shape of its identifier."""
    return (
        F.when(supplier_id.isNull(), "missing")
        .when(supplier_id.rlike(r"^20\d{9}$"), "company")
        .when(supplier_id.rlike(r"^1[057]\d{9}$"), "natural_person")
        .when(supplier_id.rlike(r"^\d{7}$"), "consortium")
        .when(supplier_id.rlike(r"^L\d+$"), "foreign")
        .otherwise("other")
    )


def latest_per_award(df: DataFrame) -> DataFrame:
    """Keep one row per award id: the one from the most recent release."""
    # `id` is '<ocid>-<release timestamp>', so its descending order puts the newest release first
    newest_first = Window.partitionBy("awards_0_id").orderBy(
        F.col("id").desc(), F.col("source_month").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(newest_first))
        .filter("_rn = 1")
        .drop("_rn")
    )


def summarize_contracts(contracts: DataFrame) -> DataFrame:
    """Reduce contracts to one row per award; copies of a contract are counted once."""
    return contracts.groupBy(F.col("contracts_0_awardID").alias("award_id")).agg(
        F.countDistinct("contracts_0_id").cast("int").alias("contract_count"),
        F.min(_local_date("contracts_0_dateSigned")).alias("first_signed_date"),
    )


def build_awards(awards: DataFrame, suppliers: DataFrame, contracts: DataFrame) -> DataFrame:
    """Join the three bronze tables into one row per award (every input is unique before joining)."""
    clean_awards = latest_per_award(awards.filter("awards_0_id IS NOT NULL")).select(
        F.col("awards_0_id").alias("award_id"),
        "ocid",
        _local_date("awards_0_date").alias("award_date"),
        F.col("awards_0_value_amount").try_cast("decimal(18,2)").alias("amount"),
        F.col("awards_0_value_currency").alias("currency"),
        "source_month",
    )
    clean_suppliers = latest_per_award(suppliers).select(
        F.col("awards_0_id").alias("award_id"),
        F.regexp_replace(F.trim("awards_0_suppliers_0_id"), "^PE-RUC-", "").alias("supplier_id"),
        F.trim("awards_0_suppliers_0_name").alias("supplier_name"),
    )
    return (
        clean_awards.join(clean_suppliers, "award_id", "left")
        .join(summarize_contracts(contracts), "award_id", "left")
        .withColumn("supplier_type", supplier_type(F.col("supplier_id")))
        .withColumn("contract_count", F.coalesce("contract_count", F.lit(0)))
        .select(*AWARD_COLUMNS)
    )


def merge_awards(spark: SparkSession, awards: DataFrame, table_path: Path) -> None:
    """Upsert by award_id: insert new awards and update only the ones that changed."""
    staged = awards.withColumn("updated_at", F.current_timestamp())

    if not DeltaTable.isDeltaTable(spark, str(table_path)):
        staged.write.format("delta").save(str(table_path))
        return

    # <=> is the NULL-safe comparison: NULL <=> NULL is true
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in AWARD_COLUMNS if c != "award_id")
    (
        DeltaTable.forPath(spark, str(table_path)).alias("t")
        .merge(staged.alias("s"), "t.award_id = s.award_id")
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_silver(spark: SparkSession, lakehouse_root: Path) -> None:
    """Build awards from all the OECE bronze months and merge them into silver."""
    awards, suppliers, contracts = (
        spark.read.format("delta").load(str(lakehouse_root / table))
        for table in (AWARDS_TABLE, SUPPLIERS_TABLE, CONTRACTS_TABLE)
    )
    merge_awards(spark, build_awards(awards, suppliers, contracts), lakehouse_root / SILVER_TABLE)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))

    spark = get_spark("silver_oece_award")
    try:
        run_silver(spark, lakehouse_root)
        silver = spark.read.format("delta").load(str(lakehouse_root / SILVER_TABLE))
        by_type = {
            r["supplier_type"]: r["count"]
            for r in silver.groupBy("supplier_type").count().orderBy(F.desc("count")).collect()
        }
        logger.info("oece_award: %d awards, by supplier type: %s", silver.count(), by_type)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
