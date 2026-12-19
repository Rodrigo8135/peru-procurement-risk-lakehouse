"""Tests for SUNAT padron bronze extraction."""

import zipfile
from datetime import date

import pytest

from lakehouse.bronze.sunat_padron import TXT_NAME, extract_to_utf8


def make_zip(path, content: str, date_time=(2026, 12, 18, 2, 38, 0), name=TXT_NAME):
    """Create a tiny padron-like ZIP encoded in Latin-1, like SUNAT's."""
    info = zipfile.ZipInfo(name, date_time=date_time)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(info, content.encode("ISO-8859-1"))
    return path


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