"""Tests for OECE bronze ingestion (no network access needed)."""

import zipfile
from datetime import date

import pytest

from lakehouse.bronze.oece import (
    DEFAULT_LOOKBACK_MONTHS,
    TABLES,
    ingest_month_zip,
    months_to_refresh,
    normalize_columns,
)

SAMPLE_FILES = {
    "releases.csv": "ocid,releases/0/date\nocds-1,2026-12-23T10:00:00-05:00\n",
    "com_awards.csv": (
        "ocid,compiledRelease/awards/0/id,compiledRelease/awards/0/value/amount\n"
        "ocds-1,1-20123456789,100.0\n"
    ),
    "com_awa_suppliers.csv": (
        "ocid,compiledRelease/awards/0/id,compiledRelease/awards/0/suppliers/0/id\n"
        "ocds-1,1-20123456789,PE-RUC-20123456789\n"
    ),
    "com_contracts.csv": (
        "ocid,compiledRelease/contracts/0/id,compiledRelease/contracts/0/description\n"
        'ocds-1,99,"ORDEN DE\nSERVICIO"\n'
    ),
}


def make_month_zip(path, files=SAMPLE_FILES):
    with zipfile.ZipFile(path, "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return path


def test_months_to_refresh_crosses_year_boundary():
    assert months_to_refresh(date(2027, 1, 15), 3) == [(2026, 11), (2026, 12), (2027, 1)]


def test_default_lookback_covers_awards_made_eleven_months_later():
    months = months_to_refresh(date(2026, 12, 25), DEFAULT_LOOKBACK_MONTHS)

    assert (2026, 1) in months


def test_normalize_columns_removes_prefix_and_slashes(spark):
    df = spark.createDataFrame([("x", "1")], ["ocid", "compiledRelease/awards/0/value/amount"])

    assert normalize_columns(df).columns == ["ocid", "awards_0_value_amount"]


def test_ingest_month_zip_is_idempotent_and_keeps_multiline_text(spark, tmp_path):
    zip_path = make_month_zip(tmp_path / "month.zip")
    root, tmp_dir = tmp_path / "lakehouse", tmp_path / "tmp"

    first = ingest_month_zip(spark, zip_path, "2026-12", root, tmp_dir)
    second = ingest_month_zip(spark, zip_path, "2026-12", root, tmp_dir)  # same month again

    assert first == second
    assert all(count == 1 for count in second.values())  # no duplicates after the re-run
    contracts = spark.read.format("delta").load(str(root / TABLES["com_contracts.csv"]))
    assert contracts.collect()[0]["contracts_0_description"] == "ORDEN DE\nSERVICIO"
    assert list(tmp_dir.iterdir()) == []  # extracted CSVs were cleaned up


def test_ingest_month_zip_fails_clearly_when_a_file_is_missing(spark, tmp_path):
    files = {k: v for k, v in SAMPLE_FILES.items() if k != "com_contracts.csv"}
    zip_path = make_month_zip(tmp_path / "month.zip", files)

    with pytest.raises(ValueError, match="missing"):
        ingest_month_zip(spark, zip_path, "2026-12", tmp_path / "lakehouse", tmp_path / "tmp")
