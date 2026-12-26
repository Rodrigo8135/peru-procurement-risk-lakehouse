"""Gold layer: SUNAT risk signals of each company on the date it won a public award."""

from __future__ import annotations

import logging
import os
from datetime import date
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.control import get_watermark
from lakehouse.silver.oece_award import SILVER_TABLE as AWARD_TABLE
from lakehouse.silver.sunat_supplier import DIM_TABLE, STEP
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

GOLD_TABLE = "gold/award_risk"

GOLD_COLUMNS = [
    "award_id", "award_date", "amount", "currency", "ruc", "supplier_name", "contract_count",
    "estado_at_award", "condicion_at_award", "risk_at_award", "risk_reason",
    "risk_after_award", "first_risk_after_date",
]


def risk_reason(estado: Column, condicion: Column) -> Column:
    """Main tax-status signal, most serious first; NULL means no signal.

    SUNAT publishes several 'NO HALLADO ...' variants (moved, closed, etc.), so they are matched
    by prefix. PENDIENTE, POR VERIFICAR, NO APLICABLE and empty conditions are not a signal.
    """
    return (
        F.when(estado != "ACTIVO", "inactive_ruc")
        .when(condicion == "NO HABIDO", "no_habido")
        .when(condicion.startswith("NO HALLADO"), "no_hallado")
    )


def history_window(spark: SparkSession, lakehouse_root: Path) -> tuple[date, date]:
    """First and last SUNAT snapshots applied: the only dates with a known supplier status."""
    dim_supplier = spark.read.format("delta").load(str(lakehouse_root / DIM_TABLE))
    # The end comes from the watermark: a snapshot without changes adds no rows to the dimension
    last_snapshot = get_watermark(spark, lakehouse_root, STEP)
    if last_snapshot is None:
        raise ValueError("no SUNAT snapshot has been applied yet")
    return dim_supplier.agg(F.min("valid_from")).first()[0], last_snapshot


def eligible_awards(awards: DataFrame, window: tuple[date, date]) -> DataFrame:
    """Company awards dated inside the SUNAT history (both ends included)."""
    return awards.filter(
        (F.col("supplier_type") == "company") & F.col("award_date").between(*window)
    )


def build_award_risk(
    awards: DataFrame, dim_supplier: DataFrame, window: tuple[date, date]
) -> DataFrame:
    """One row per eligible award, with the supplier status of the award date."""
    companies = eligible_awards(awards, window).withColumnRenamed("supplier_id", "ruc")

    versions = dim_supplier.select(
        F.col("ruc").alias("dim_ruc"),
        F.col("estado").alias("estado_at_award"),
        F.col("condicion_domicilio").alias("condicion_at_award"),
        "valid_from",
        "valid_to",
        risk_reason(F.col("estado"), F.col("condicion_domicilio")).alias("risk_reason"),
    )

    # Point-in-time join: the version that was valid on the award date (valid_to is exclusive)
    at_award = companies.join(
        versions,
        (F.col("ruc") == F.col("dim_ruc"))
        & (F.col("valid_from") <= F.col("award_date"))
        & (F.col("valid_to").isNull() | (F.col("award_date") < F.col("valid_to"))),
        "left",
    )

    # First version with a risk signal that started after the award
    later_risk = (
        companies.select("award_id", "award_date", "ruc")
        .join(
            versions.filter("risk_reason IS NOT NULL").select("dim_ruc", "valid_from"),
            (F.col("ruc") == F.col("dim_ruc")) & (F.col("valid_from") > F.col("award_date")),
        )
        .groupBy("award_id")
        .agg(F.min("valid_from").alias("later_risk_date"))
    )

    # A RUC that is not in the dimension has an unknown status: NULL, never "no risk"
    at_award = at_award.withColumn(
        "risk_at_award", F.when(F.col("dim_ruc").isNotNull(), F.col("risk_reason").isNotNull())
    )
    was_clean = F.col("risk_at_award") == F.lit(False)
    return (
        at_award.join(later_risk, "award_id", "left")
        .withColumn("first_risk_after_date", F.when(was_clean, F.col("later_risk_date")))
        .withColumn("risk_after_award", F.col("first_risk_after_date").isNotNull())
        .select(*GOLD_COLUMNS)
    )


def run_gold(spark: SparkSession, lakehouse_root: Path) -> None:
    """Rebuild the whole gold table: it is small and later risk signals can change old awards."""
    awards = spark.read.format("delta").load(str(lakehouse_root / AWARD_TABLE))
    dim_supplier = spark.read.format("delta").load(str(lakehouse_root / DIM_TABLE))
    window = history_window(spark, lakehouse_root)

    (
        build_award_risk(awards, dim_supplier, window)
        .write.format("delta")
        .mode("overwrite")
        .save(str(lakehouse_root / GOLD_TABLE))
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))

    spark = get_spark("gold_award_risk")
    try:
        run_gold(spark, lakehouse_root)
        gold = spark.read.format("delta").load(str(lakehouse_root / GOLD_TABLE))
        totals = gold.agg(
            F.count("*").alias("awards"),
            F.count_if("risk_at_award").alias("at_award"),
            F.count_if("risk_after_award").alias("after_award"),
            F.count_if(F.col("risk_at_award").isNull()).alias("unknown"),
        ).first()
        logger.info(
            "award_risk: %d awards, %d with risk at award, %d with risk after award, %d unknown",
            totals["awards"], totals["at_award"], totals["after_award"], totals["unknown"],
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
