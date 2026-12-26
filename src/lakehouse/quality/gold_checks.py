"""Data quality checks for the gold award risk table, recorded in the shared dq_results table."""

from __future__ import annotations

import logging
import os
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.gold.award_risk import AWARD_TABLE, DIM_TABLE, GOLD_TABLE
from lakehouse.quality.checks import ERROR, WARN, CheckResult, save_results
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

LAYER = "gold"
MAX_RISK_RATE = 0.05  # 5 %: observed 3 of 1,093 awards (0.27 %); a jump suggests a broken join


def check_award_risk(gold: DataFrame, awards: DataFrame, history_start: date) -> list[CheckResult]:
    """Check that gold has exactly the expected company awards and a plausible risk rate."""
    expected = awards.filter(
        (F.col("supplier_type") == "company") & (F.col("award_date") >= F.lit(history_start))
    ).select("award_id")
    gold_ids = gold.select("award_id")

    total = gold.count()
    duplicated = gold.groupBy("award_id").count().filter("count > 1").count()
    lost = expected.join(gold_ids, "award_id", "left_anti").count()
    extra = gold_ids.join(expected, "award_id", "left_anti").count()
    unknown = gold.filter("risk_at_award IS NULL").count()
    risky = gold.filter("risk_at_award").count()
    risk_rate = risky / total if total else 0.0

    return [
        CheckResult("gold_not_empty", LAYER, ERROR, total > 0, str(total), "> 0"),
        CheckResult("gold_unique_award", LAYER, ERROR, duplicated == 0,
                    f"{duplicated} duplicated award ids", "0"),
        CheckResult("gold_matches_silver", LAYER, ERROR, lost == 0 and extra == 0,
                    f"{lost} lost and {extra} unexpected awards", "0 and 0"),
        CheckResult("gold_known_status", LAYER, WARN, unknown == 0,
                    f"{unknown} awards without SUNAT status on the award date", "0"),
        CheckResult("gold_risk_rate", LAYER, WARN, risk_rate <= MAX_RISK_RATE,
                    f"{risky} awards ({risk_rate:.2%})", f"<= {MAX_RISK_RATE:.0%}"),
    ]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))

    spark = get_spark("dq_gold")
    try:
        gold, awards, dim_supplier = (
            spark.read.format("delta").load(str(root / table))
            for table in (GOLD_TABLE, AWARD_TABLE, DIM_TABLE)
        )
        history_start = dim_supplier.agg(F.min("valid_from")).first()[0]
        results = check_award_risk(gold, awards, history_start)
        save_results(spark, root, results, date.today())
    finally:
        spark.stop()

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        logger.info("[%s] %s (%s): observed=%s expected=%s", status, r.rule, r.severity, r.observed, r.expected)

    if any(not r.passed and r.severity == ERROR for r in results):
        logger.error("Data quality errors found in gold; stopping the pipeline")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
