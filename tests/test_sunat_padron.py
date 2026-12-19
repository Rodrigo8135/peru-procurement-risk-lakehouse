"""Tests for SUNAT padron bronze ingestion."""

import zipfile
from datetime import date

import pytest

from lakehouse.bronze.sunat_padron import (
    BRONZE_TABLE,
    COLUMNS,
    REJECTED_TABLE,
    TXT_NAME,
    extract_to_utf8,
    ingest_snapshot,
    parse_padron,
)


def make_zip(path, content: str, date_time=(2026, 12, 18, 2, 38, 0), name=TXT_NAME):
    """Create a tiny padron-like ZIP encoded in Latin-1, like SUNAT's."""
    info = zipfile.ZipInfo(name, date_time=date_time)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(info, content.encode("ISO-8859-1"))
    return path


def padron_line(*values: str) -> str:
    """Build a padron line the way SUNAT writes it: fields joined by '|' plus a trailing '|'."""
    return "|".join(values) + "|"


FILLER = ["-"] * (len(COLUMNS) - 4)
SAMPLE_LINES = [
    padron_line("RUC", "NOMBRE O RAZÓN SOCIAL", "ESTADO", "CONDICIÓN", *FILLER),
    padron_line("10452159428", "PERSONA NATURAL", "ACTIVO", "HABIDO", *FILLER),
    padron_line("20123456789", "EMPRESA UNO SAC", "ACTIVO", "HABIDO", *FILLER),
    padron_line("20111111111", "EMPRESA TRES SAC", "BAJA DE OFICIO", "NO HABIDO", *FILLER),
    padron_line("20987654321", "EMPRESA", "DOS SAC", "ACTIVO", "HABIDO", *FILLER),
]


def test_extract_converts_latin1_to_utf8(tmp_path):
    content = "RUC|NOMBRE O RAZÓN SOCIAL|\n20123456789|CONSTRUCCIÓN ÑANDÚ SAC|\n"
    zip_path = make_zip(tmp_path / "padron.zip", content)

    out_path, _ = extract_to_utf8(zip_path, tmp_path / "out")

    assert out_path.read_text(encoding="utf-8") == content


def test_extract_reads_snapshot_date_from_zip(tmp_path):
    zip_path = make_zip(tmp_path / "padron.zip", "RUC|\n", date_time=(2026, 12, 17, 2, 38, 0))

    _, snapshot_date = extract_to_utf8(zip_path, tmp_path / "out")

    assert snapshot_date == date(2026, 12, 17)


def test_extract_fails_clearly_when_txt_is_missing(tmp_path):
    zip_path = make_zip(tmp_path / "padron.zip", "x", name="otro_archivo.txt")

    with pytest.raises(ValueError, match="does not contain"):
        extract_to_utf8(zip_path, tmp_path / "out")


def test_parse_padron_keeps_companies_and_quarantines_broken_rows(spark, tmp_path):
    txt = tmp_path / "padron.txt"
    txt.write_text("\n".join(SAMPLE_LINES) + "\n", encoding="utf-8")

    valid, rejected = parse_padron(spark, txt)

    rucs = sorted(row["ruc"] for row in valid.collect())
    assert rucs == ["20111111111", "20123456789"]

    bad = rejected.collect()
    assert len(bad) == 1
    assert bad[0]["n_fields"] == len(COLUMNS) + 2


def test_ingest_snapshot_writes_delta_and_is_idempotent(spark, tmp_path):
    zip_path = make_zip(tmp_path / "padron.zip", "\n".join(SAMPLE_LINES) + "\n")
    root, tmp_dir = tmp_path / "lakehouse", tmp_path / "tmp"

    first = ingest_snapshot(spark, zip_path, root, tmp_dir)
    second = ingest_snapshot(spark, zip_path, root, tmp_dir)  # same file loaded again

    assert first["valid"] == second["valid"] == 2
    assert first["rejected"] == second["rejected"] == 1

    bronze = spark.read.format("delta").load(str(root / BRONZE_TABLE))
    assert bronze.count() == 2  # not 4: the re-run replaced the partition
    assert {"snapshot_date", "_source_file", "_ingested_at", "_batch_id"} <= set(bronze.columns)
    assert spark.read.format("delta").load(str(root / REJECTED_TABLE)).count() == 1
    assert list(tmp_dir.iterdir()) == []  # temporary TXT was cleaned up