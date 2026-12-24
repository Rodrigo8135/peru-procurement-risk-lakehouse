"""Data quality checks for bronze and silver, recorded in a Delta results table."""

from __future__ import annotations

import argparse
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.bronze.sunat_padron import BRONZE_TABLE, REJECTED_TABLE
from lakehouse.silver.sunat_supplier import DIM_TABLE
from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

DQ_TABLE = "control/dq_results"
ERROR, WARN = "error", "warn"

MAX_DAILY_VOLUME_CHANGE = 0.01   # 1 %: observed daily change has been far below this
MAX_REJECTED_RATE = 0.0001       # 0.01 %: observed 5 of ~2.39 million rows

# Values observed when profiling the RUC 20 rows (SUNAT truncates them to 20 characters)
KNOWN_ESTADOS = [
    "ACTIVO", "BAJA DE OFICIO", "SUSPENSION TEMPORAL", "BAJA NO ACTIV. SISEV",
    "BAJA DEFINITIVA", "INHABILITADO-VENT.UN", "BAJA PROV. POR OFICI",
    "BAJA MULT.INSCR. Y O", "ANULACION - ERROR SU", "BAJA PROVISIONAL",
    "PENDIENTE DE INI. DE", "OTROS OBLIGADOS", "ANUL.PROVI.-ACTO ILI",
    "NUM. INTERNO IDENTIF",
]


@dataclass
class CheckResult:
    rule: str
    layer: str
    severity: str
    passed: bool
    observed: str
    expected: str


def _load(spark: SparkSession, root: Path, table: str):
    return spark.read.format("delta").load(str(root / table))


def check_bronze(spark: SparkSession, root: Path, snapshot_date: date) -> list[CheckResult]:
    """Volume and quarantine checks for one bronze snapshot."""
    bronze = _load(spark, root, BRONZE_TABLE)
    rejected = _load(spark, root, REJECTED_TABLE)
    same_day = F.col("snapshot_date") == F.lit(snapshot_date)

    rows = bronze.filter(same_day).count()
    n_rejected = rejected.filter(same_day).count()
    results = [CheckResult("bronze_not_empty", "bronze", ERROR, rows > 0, str(rows), "> 0")]

    previous = (
        bronze.filter(F.col("snapshot_date") < F.lit(snapshot_date))
        .agg(F.max("snapshot_date"))
        .first()[0]
    )
    if previous is not None:
        prev_rows = bronze.filter(F.col("snapshot_date") == F.lit(previous)).count()
        change = abs(rows - prev_rows) / prev_rows if prev_rows else 1.0
        results.append(CheckResult(
            "bronze_volume_change", "bronze", WARN, change <= MAX_DAILY_VOLUME_CHANGE,
            f"{change:.4%} vs {previous}", f"<= {MAX_DAILY_VOLUME_CHANGE:.0%}",
        ))

    total = rows + n_rejected
    rate = n_rejected / total if total else 0.0
    results.append(CheckResult(
        "bronze_rejected_rate", "bronze", WARN, rate <= MAX_REJECTED_RATE,
        f"{n_rejected} rows ({rate:.4%})", f"<= {MAX_REJECTED_RATE:.2%}",
    ))
    return results


def check_silver(spark: SparkSession, root: Path, snapshot_date: date) -> list[CheckResult]:
    """Consistency checks for the SCD2 supplier dimension after loading `snapshot_date`."""
    dim = _load(spark, root, DIM_TABLE)
    current = dim.filter("is_current")
    bronze_rows = _load(spark, root, BRONZE_TABLE).filter(
        F.col("snapshot_date") == F.lit(snapshot_date)
    ).count()

    duplicated = current.groupBy("ruc").count().filter("count > 1").count()
    current_rucs = current.select("ruc").distinct().count()
    bad_dates = dim.filter(
        F.col("valid_to").isNotNull() & (F.col("valid_to") <= F.col("valid_from"))
    ).count()
    unknown = [
        r["estado"]
        for r in current.filter(F.col("estado").isNull() | ~F.col("estado").isin(KNOWN_ESTADOS))
        .select("estado").distinct().limit(5).collect()
    ]

    return [
        CheckResult("silver_unique_current", "silver", ERROR, duplicated == 0,
                    f"{duplicated} RUCs with >1 current version", "0"),
        CheckResult("silver_current_matches_bronze", "silver", ERROR, current_rucs == bronze_rows,
                    f"{current_rucs} current vs {bronze_rows} in bronze {snapshot_date}", "equal"),
        CheckResult("silver_valid_date_ranges", "silver", ERROR, bad_dates == 0,
                    f"{bad_dates} versions with valid_to <= valid_from", "0"),
        CheckResult("silver_known_estado", "silver", WARN, not unknown,
                    f"unknown: {unknown}" if unknown else "none", "all known"),
    ]


def save_results(spark: SparkSession, root: Path, results: list[CheckResult], snapshot_date: date) -> None:
    """Append one row per check to the dq_results table (an audit log, so never overwritten)."""
    run_id = uuid.uuid4().hex
    rows = [
        (run_id, snapshot_date, r.layer, r.rule, r.severity, r.passed, r.observed, r.expected)
        for r in results
    ]
    schema = (
        "run_id string, snapshot_date date, layer string, rule string, severity string, "
        "passed boolean, observed string, expected string"
    )
    (
        spark.createDataFrame(rows, schema)
        .withColumn("checked_at", F.current_timestamp())
        .write.format("delta").mode("append")
        .save(str(root / DQ_TABLE))
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run data quality checks on the latest snapshot.")
    parser.add_argument("layer", choices=["bronze", "silver"])
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))

    spark = get_spark(f"dq_{args.layer}")
    try:
        latest = _load(spark, root, BRONZE_TABLE).agg(F.max("snapshot_date")).first()[0]
        check = check_bronze if args.layer == "bronze" else check_silver
        results = check(spark, root, latest)
        save_results(spark, root, results, latest)
    finally:
        spark.stop()

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        logger.info("[%s] %s (%s): observed=%s expected=%s", status, r.rule, r.severity, r.observed, r.expected)

    if any(not r.passed and r.severity == ERROR for r in results):
        logger.error("Data quality errors found in %s; stopping the pipeline", args.layer)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
