"""Bronze ingestion for the SUNAT reduced taxpayer registry (padron reducido)."""

from __future__ import annotations

import io
import logging
import shutil
import zipfile
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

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