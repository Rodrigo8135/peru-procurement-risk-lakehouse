"""Tests for SUNAT padron bronze ingestion."""

import zipfile
from datetime import date

import pytest

from lakehouse.bronze.sunat_padron import COLUMNS, TXT_NAME, extract_to_utf8, parse_padron


def make_zip(path, content: str, date_time=(2026, 12, 18, 2, 38, 0), name=TXT_NAME):
    """Create a tiny padron-like ZIP encoded in Latin-1, like SUNAT's."""
    info = zipfile.ZipInfo(name, date_time=date_time)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(info, content.encode("ISO-8859-1"))
    return path


def padron_line(*values: str) -> str:
    """Build a padron line the way SUNAT writes it: fields joined by '|' plus a trailing '|'."""
    return "|".join(values) + "|"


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
    filler = ["-"] * (len(COLUMNS) - 4)
    lines = [
        padron_line("RUC", "NOMBRE O RAZÓN SOCIAL", "ESTADO", "CONDICIÓN", *filler),
        padron_line("10452159428", "PERSONA NATURAL", "ACTIVO", "HABIDO", *filler),
        padron_line("20123456789", "EMPRESA UNO SAC", "ACTIVO", "HABIDO", *filler),
        padron_line("20987654321", "EMPRESA", "DOS SAC", "ACTIVO", "HABIDO", *filler),
    ]
    txt = tmp_path / "padron.txt"
    txt.write_text("\n".join(lines) + "\n", encoding="utf-8")

    valid, rejected = parse_padron(spark, txt)

    rows = valid.collect()
    assert len(rows) == 1
    assert rows[0]["ruc"] == "20123456789"
    assert rows[0]["razon_social"] == "EMPRESA UNO SAC"

    bad = rejected.collect()
    assert len(bad) == 1
    assert bad[0]["n_fields"] == len(COLUMNS) + 2