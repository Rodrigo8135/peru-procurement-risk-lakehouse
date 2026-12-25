"""Bronze ingestion for OECE public procurement data (OCDS monthly bulk files, SEACE v3)."""

from __future__ import annotations

import argparse
import logging
import os
import shutil
import time
import urllib.error
import urllib.request
import uuid
import zipfile
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

BASE_URL = "https://contratacionesabiertas.oece.gob.pe/api/v1/file/seace_v3/csv/{year}/{month:02d}"
USER_AGENT = "peru-procurement-risk-lakehouse/0.1 (+https://github.com/Rodrigo8135)"
# A monthly file keeps receiving awards long after its month: up to 11 months later in the 2026 data
DEFAULT_LOOKBACK_MONTHS = 12

# CSV file inside each monthly ZIP -> bronze table
TABLES = {
    "releases.csv": "bronze/oece_releases",
    "com_awards.csv": "bronze/oece_awards",
    "com_awa_suppliers.csv": "bronze/oece_award_suppliers",
    "com_contracts.csv": "bronze/oece_contracts",
}


def months_to_refresh(today: date, lookback: int) -> list[tuple[int, int]]:
    """Return (year, month) for the current month and the previous lookback-1 months, oldest first."""
    months = []
    year, month = today.year, today.month
    for _ in range(lookback):
        months.append((year, month))
        month -= 1
        if month == 0:
            year, month = year - 1, 12
    return sorted(months)


def download_month(year: int, month: int, landing_dir: Path, retries: int = 3) -> Path:
    """Download one monthly ZIP to a .part file and rename it only when it is complete and valid."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    target = landing_dir / f"seace_v3_csv_{year}-{month:02d}_downloaded_{date.today().isoformat()}.zip"
    if target.exists() and target.stat().st_size > 0:
        logger.info("%s already downloaded today, skipping download", target.name)
        return target

    url = BASE_URL.format(year=year, month=month)
    part = landing_dir / f"{target.name}.part"
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(request, timeout=300) as response, part.open("wb") as out:
                shutil.copyfileobj(response, out, length=1024 * 1024)
            break
        except (urllib.error.URLError, TimeoutError) as exc:
            logger.warning("Download of %s failed (attempt %d/%d): %s", url, attempt, retries, exc)
            if attempt == retries:
                raise
            time.sleep(60)

    if not zipfile.is_zipfile(part):
        part.unlink(missing_ok=True)
        raise ValueError(f"{url} did not return a ZIP file")
    part.rename(target)
    logger.info("Downloaded %s", target.name)
    return target


def normalize_columns(df: DataFrame) -> DataFrame:
    """Rename flattened OCDS headers: drop 'compiledRelease/' and replace '/' with '_'."""
    return df.select(*[
        F.col(f"`{c}`").alias(c.removeprefix("compiledRelease/").replace("/", "_"))
        for c in df.columns
    ])


def read_ocds_csv(spark: SparkSession, path: Path) -> DataFrame:
    """Read an OCDS CSV as raw strings; multiLine keeps quoted text that contains line breaks."""
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .csv(str(path))
    )


def ingest_month_zip(
    spark: SparkSession, zip_path: Path, source_month: str, lakehouse_root: Path, tmp_dir: Path
) -> dict[str, int]:
    """Load the needed CSVs of one monthly ZIP into bronze, replacing only that month's partition."""
    batch_id = uuid.uuid4().hex
    work_dir = tmp_dir / f"oece_{source_month}_{batch_id}"
    work_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    try:
        with zipfile.ZipFile(zip_path) as zf:
            missing = set(TABLES) - set(zf.namelist())
            if missing:
                raise ValueError(f"{zip_path.name} is missing {sorted(missing)}")
            for csv_name in TABLES:
                zf.extract(csv_name, work_dir)

        for csv_name, table in TABLES.items():
            df = (
                normalize_columns(read_ocds_csv(spark, work_dir / csv_name))
                .withColumn("source_month", F.lit(source_month))
                .withColumn("_source_file", F.lit(zip_path.name))
                .withColumn("_ingested_at", F.current_timestamp())
                .withColumn("_batch_id", F.lit(batch_id))
            )
            (
                df.write.format("delta")
                .mode("overwrite")
                .partitionBy("source_month")
                .option("replaceWhere", f"source_month = '{source_month}'")
                .option("mergeSchema", "true")
                .save(str(lakehouse_root / table))
            )
            counts[table] = (
                spark.read.format("delta").load(str(lakehouse_root / table))
                .filter(F.col("source_month") == source_month)
                .count()
            )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)

    logger.info("OECE %s loaded into bronze: %s", source_month, counts)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Download OECE monthly OCDS files and load them into bronze.")
    parser.add_argument("--year", type=int, help="Backfill every month of this year (up to the current month)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))
    tmp_dir = Path(os.getenv("LAKEHOUSE_TMP", str(Path.home() / "data/tmp")))
    landing_dir = Path(os.getenv("OECE_LANDING", str(Path.home() / "data/landing/oece")))

    today = date.today()
    if args.year:
        last_month = today.month if args.year == today.year else 12
        months = [(args.year, m) for m in range(1, last_month + 1)]
    else:
        lookback = int(os.getenv("OECE_LOOKBACK_MONTHS", str(DEFAULT_LOOKBACK_MONTHS)))
        months = months_to_refresh(today, lookback)

    spark = get_spark("bronze_oece")
    try:
        for year, month in months:
            zip_path = download_month(year, month, landing_dir)
            ingest_month_zip(spark, zip_path, f"{year}-{month:02d}", lakehouse_root, tmp_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
