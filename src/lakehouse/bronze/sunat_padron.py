"""Bronze ingestion for the SUNAT reduced taxpayer registry (padron reducido)."""

from __future__ import annotations

import argparse
import io
import logging
import os
import shutil
import uuid
import zipfile
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.spark import get_spark

logger = logging.getLogger(__name__)

SOURCE_ENCODING = "ISO-8859-1"
TXT_NAME = "padron_reducido_ruc.txt"

COLUMNS = [
    "ruc", "razon_social", "estado", "condicion_domicilio", "ubigeo",
    "tipo_via", "nombre_via", "codigo_zona", "tipo_zona", "numero",
    "interior", "lote", "departamento", "manzana", "kilometro",
]
EXPECTED_FIELDS = len(COLUMNS) + 1  # every line ends with a trailing "|"
COMPANY_RUC_PREFIX = "20"

BRONZE_TABLE = "bronze/sunat_padron"
REJECTED_TABLE = "bronze/sunat_padron_rejected"


def extract_to_utf8(zip_path: Path, out_dir: Path) -> tuple[Path, date]:
    """Extract the padron TXT from the ZIP, re-encoded as UTF-8.

    Returns the path of the UTF-8 file and the snapshot date, taken from the
    modification date that SUNAT stored inside the ZIP.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{zip_path.stem}.utf8.txt"

    with zipfile.ZipFile(zip_path) as zf:
        try:
            info = zf.getinfo(TXT_NAME)
        except KeyError as exc:
            raise ValueError(f"{zip_path.name} does not contain {TXT_NAME}") from exc

        snapshot_date = date(*info.date_time[:3])

        with zf.open(info) as src, out_path.open("w", encoding="utf-8", newline="") as dst:
            text = io.TextIOWrapper(src, encoding=SOURCE_ENCODING, newline="")
            shutil.copyfileobj(text, dst, length=1024 * 1024)

    logger.info("Extracted %s (snapshot %s) to %s", zip_path.name, snapshot_date, out_path)
    return out_path, snapshot_date


def parse_padron(spark: SparkSession, txt_path: Path) -> tuple[DataFrame, DataFrame]:
    """Split padron lines into valid company rows and rejected (malformed) rows.

    Only company RUCs (prefix "20") are kept; the header line never matches.
    All values stay as raw strings: typing and cleaning happen in silver.
    """
    lines = (
        spark.read.text(str(txt_path))
        .filter(F.col("value").startswith(COMPANY_RUC_PREFIX))
        .withColumn("parts", F.split(F.col("value"), r"\|", -1))
        .withColumn("n_fields", F.size("parts"))
    )

    valid = lines.filter(F.col("n_fields") == EXPECTED_FIELDS).select(
        *[F.col("parts")[i].alias(name) for i, name in enumerate(COLUMNS)]
    )

    rejected = lines.filter(F.col("n_fields") != EXPECTED_FIELDS).select(
        F.col("value").alias("raw_line"),
        "n_fields",
        F.format_string(
            "expected %d fields, found %d", F.lit(EXPECTED_FIELDS), F.col("n_fields")
        ).alias("reject_reason"),
    )
    return valid, rejected


def add_metadata(df: DataFrame, snapshot_date: date, source_file: str, batch_id: str) -> DataFrame:
    """Append lineage columns: which snapshot, which file, when and in which run."""
    return (
        df.withColumn("snapshot_date", F.lit(snapshot_date))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def write_snapshot(df: DataFrame, path: Path, snapshot_date: date) -> None:
    """Write one snapshot, replacing only its own partition, so re-runs never duplicate."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("snapshot_date")
        .option("replaceWhere", f"snapshot_date = '{snapshot_date.isoformat()}'")
        .save(str(path))
    )


def ingest_snapshot(
    spark: SparkSession, zip_path: Path, lakehouse_root: Path, tmp_dir: Path
) -> dict[str, object]:
    """Load one SUNAT ZIP into the bronze table and its quarantine table."""
    batch_id = uuid.uuid4().hex
    bronze_path = lakehouse_root / BRONZE_TABLE
    rejected_path = lakehouse_root / REJECTED_TABLE

    txt_path, snapshot_date = extract_to_utf8(zip_path, tmp_dir)
    try:
        valid, rejected = parse_padron(spark, txt_path)
        write_snapshot(add_metadata(valid, snapshot_date, zip_path.name, batch_id), bronze_path, snapshot_date)
        write_snapshot(add_metadata(rejected, snapshot_date, zip_path.name, batch_id), rejected_path, snapshot_date)
    finally:
        txt_path.unlink(missing_ok=True)

    same_day = F.col("snapshot_date") == F.lit(snapshot_date)
    result = {
        "snapshot_date": snapshot_date.isoformat(),
        "valid": spark.read.format("delta").load(str(bronze_path)).filter(same_day).count(),
        "rejected": spark.read.format("delta").load(str(rejected_path)).filter(same_day).count(),
        "batch_id": batch_id,
    }
    logger.info("Bronze load finished: %s", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Load SUNAT padron ZIP snapshots into bronze.")
    parser.add_argument("zips", nargs="+", type=Path, help="One or more padron ZIP files")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", str(Path.home() / "data/lakehouse")))
    tmp_dir = Path(os.getenv("LAKEHOUSE_TMP", str(Path.home() / "data/tmp")))

    spark = get_spark("bronze_sunat_padron")
    try:
        for zip_path in sorted(args.zips):
            ingest_snapshot(spark, zip_path, lakehouse_root, tmp_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()