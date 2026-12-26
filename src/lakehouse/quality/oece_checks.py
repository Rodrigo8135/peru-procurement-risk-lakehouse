"""Data quality checks for silver OECE awards, recorded in the shared dq_results table."""

from __future__ import annotations

import logging
import os
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.quality.checks import ERROR, WARN, CheckResult, save_results
from lakehouse.silver.oece_award import AWARDS_TABLE, SILVER_TABLE, SUPPLIERS_TABLE
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

LAYER = "silver"
REQUIRED_COLUMNS = ["award_date", "amount", "currency"]
MAX_MISSING_SUPPLIER_RATE = 0.005  # 0.5 %: observed 62 of 58,698 awards (0.11 %)
MAX_UNKNOWN_SUPPLIER_RATE = 0.005  # 0.5 %: observed 34 of 58,698 awards (0.06 %)


def _zero_check(rule: str, severity: str, bad_rows: int, description: str) -> CheckResult:
    """A rule that passes only when no row breaks it."""
    return CheckResult(rule, LAYER, severity, bad_rows == 0, f"{bad_rows} {description}", "0")


def _rate_check(rule: str, rows: int, total: int, max_rate: float) -> CheckResult:
    """A warning when a kind of row becomes more frequent than usual."""
    rate = rows / total if total else 0.0
    return CheckResult(
        rule, LAYER, WARN, rate <= max_rate, f"{rows} awards ({rate:.2%})", f"<= {max_rate:.2%}"
    )


def check_awards(
    silver: DataFrame, bronze_awards: DataFrame, bronze_suppliers: DataFrame, run_date: date
) -> list[CheckResult]:
    """Compare silver awards with bronze and check that their values make sense."""
    total = silver.count()
    silver_ids = silver.select("award_id")
    bronze_ids = (
        bronze_awards.filter("awards_0_id IS NOT NULL")
        .select(F.col("awards_0_id").alias("award_id"))
        .distinct()
    )

    duplicated = silver.groupBy("award_id").count().filter("count > 1").count()
    lost = bronze_ids.join(silver_ids, "award_id", "left_anti").count()
    stale = silver_ids.join(bronze_ids, "award_id", "left_anti").count()
    incomplete = silver.filter(" OR ".join(f"{c} IS NULL" for c in REQUIRED_COLUMNS)).count()
    future = silver.filter(F.col("award_date") > F.lit(run_date)).count()
    not_positive = silver.filter("amount <= 0").count()
    several_suppliers = (
        bronze_suppliers.groupBy("awards_0_id")
        .agg(F.countDistinct("awards_0_suppliers_0_id").alias("suppliers"))
        .filter("suppliers > 1")
        .count()
    )
    missing = silver.filter("supplier_type = 'missing'").count()
    unknown = silver.filter("supplier_type = 'other'").count()

    return [
        CheckResult("oece_not_empty", LAYER, ERROR, total > 0, str(total), "> 0"),
        _zero_check("oece_unique_award", ERROR, duplicated, "duplicated award ids"),
        _zero_check("oece_no_lost_awards", ERROR, lost, "bronze awards not in silver"),
        _zero_check("oece_required_fields", ERROR, incomplete, "awards without date, amount or currency"),
        _zero_check("oece_stale_awards", WARN, stale, "silver awards no longer in bronze"),
        _zero_check("oece_single_supplier", WARN, several_suppliers, "awards with >1 supplier"),
        _zero_check("oece_no_future_dates", WARN, future, f"awards dated after {run_date}"),
        _zero_check("oece_positive_amount", WARN, not_positive, "awards with amount <= 0"),
        _rate_check("oece_missing_supplier_rate", missing, total, MAX_MISSING_SUPPLIER_RATE),
        _rate_check("oece_unknown_supplier_rate", unknown, total, MAX_UNKNOWN_SUPPLIER_RATE),
    ]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))
    run_date = date.today()

    spark = get_spark("dq_oece")
    try:
        silver, bronze_awards, bronze_suppliers = (
            spark.read.format("delta").load(str(root / table))
            for table in (SILVER_TABLE, AWARDS_TABLE, SUPPLIERS_TABLE)
        )
        results = check_awards(silver, bronze_awards, bronze_suppliers, run_date)
        save_results(spark, root, results, run_date)
    finally:
        spark.stop()

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        logger.info("[%s] %s (%s): observed=%s expected=%s", status, r.rule, r.severity, r.observed, r.expected)

    if any(not r.passed and r.severity == ERROR for r in results):
        logger.error("Data quality errors found in OECE silver; stopping the pipeline")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
