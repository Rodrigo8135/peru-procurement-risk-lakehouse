"""Export a small subset of silver, without company names, as two Parquet files for Databricks."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from pyspark.sql import DataFrame

from lakehouse.gold.award_risk import AWARD_TABLE, DIM_TABLE, eligible_awards, history_window
from lakehouse.spark import get_spark

# No company names: the demo shows the method, not who the suppliers are
AWARD_COLUMNS = ["award_id", "award_date", "amount", "currency", "supplier_id", "contract_count"]
HISTORY_COLUMNS = ["ruc", "estado", "condicion_domicilio", "valid_from", "valid_to"]


def write_single_parquet(df: DataFrame, target: Path) -> None:
    """Write df as one Parquet file (Spark normally creates a folder with several)."""
    work_dir = target.with_suffix(".tmp")
    df.coalesce(1).write.mode("overwrite").parquet(str(work_dir))
    part = next(work_dir.glob("part-*.parquet"))
    shutil.move(part, target)
    shutil.rmtree(work_dir)


def main() -> None:
    root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))
    out_dir = Path.home() / "data/export"
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = get_spark("export_databricks_demo")
    try:
        window = history_window(spark, root)
        silver_awards = spark.read.format("delta").load(str(root / AWARD_TABLE))
        dim_supplier = spark.read.format("delta").load(str(root / DIM_TABLE))

        awards = (
            eligible_awards(silver_awards, window)
            .select(*AWARD_COLUMNS)
            .withColumnRenamed("supplier_id", "ruc")
        )
        history = dim_supplier.join(awards.select("ruc").distinct(), "ruc", "left_semi").select(
            *HISTORY_COLUMNS
        )

        for name, df in {"demo_awards": awards, "demo_supplier_history": history}.items():
            target = out_dir / f"{name}.parquet"
            write_single_parquet(df, target)
            rows = spark.read.parquet(str(target)).count()
            print(f"EXPORTED {target}: {rows} rows")
        print(f"WINDOW {window[0]} to {window[1]}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
