"""Tests for the SUNAT supplier silver layer."""

from datetime import date

from lakehouse.silver.sunat_supplier import apply_scd2, clean_snapshot

BRONZE_COLS = ["ruc", "razon_social", "estado", "condicion_domicilio", "ubigeo"]
DAY_1 = date(2026, 12, 18)
DAY_2 = date(2026, 12, 20)


def test_clean_snapshot_trims_and_turns_dash_into_null(spark):
    df = spark.createDataFrame(
        [("20123456789", " EMPRESA UNO SAC ", "ACTIVO", "-", "")], BRONZE_COLS
    )

    row = clean_snapshot(df).collect()[0]

    assert row["razon_social"] == "EMPRESA UNO SAC"
    assert row["condicion_domicilio"] is None
    assert row["ubigeo"] is None


def test_clean_snapshot_drops_invalid_ruc_and_duplicates(spark):
    df = spark.createDataFrame(
        [
            ("20123456789", "EMPRESA UNO SAC", "ACTIVO", "HABIDO", "150101"),
            ("20123456789", "EMPRESA UNO SAC", "ACTIVO", "HABIDO", "150101"),
            ("2012345", "RUC CORTO SAC", "ACTIVO", "HABIDO", "150101"),
            ("20ABCDEFGHI", "RUC CON LETRAS SAC", "ACTIVO", "HABIDO", "150101"),
        ],
        BRONZE_COLS,
    )

    rucs = [r["ruc"] for r in clean_snapshot(df).collect()]

    assert rucs == ["20123456789"]


def test_attr_hash_detects_change_from_null_to_value(spark):
    before = spark.createDataFrame(
        [("20123456789", "EMPRESA UNO SAC", "ACTIVO", "-", "150101")], BRONZE_COLS
    )
    after = spark.createDataFrame(
        [("20123456789", "EMPRESA UNO SAC", "ACTIVO", "HABIDO", "150101")], BRONZE_COLS
    )

    hash_before = clean_snapshot(before).collect()[0]["attr_hash"]
    hash_after = clean_snapshot(after).collect()[0]["attr_hash"]

    assert hash_before != hash_after


def test_apply_scd2_tracks_history_and_is_idempotent(spark, tmp_path):
    dim_path = tmp_path / "dim_supplier"
    day_1 = spark.createDataFrame(
        [
            ("20000000001", "EMPRESA A SAC", "ACTIVO", "HABIDO", "150101"),
            ("20000000002", "EMPRESA B SAC", "ACTIVO", "HABIDO", "150101"),
            ("20000000003", "EMPRESA C SAC", "ACTIVO", "HABIDO", "150101"),
        ],
        BRONZE_COLS,
    )
    day_2 = spark.createDataFrame(
        [
            ("20000000001", "EMPRESA A SAC", "ACTIVO", "HABIDO", "150101"),      # unchanged
            ("20000000002", "EMPRESA B SAC", "ACTIVO", "NO HALLADO", "150101"),  # changed
            ("20000000004", "EMPRESA D SAC", "ACTIVO", "HABIDO", "150101"),      # new
        ],
        BRONZE_COLS,
    )

    apply_scd2(spark, clean_snapshot(day_1), DAY_1, dim_path)
    apply_scd2(spark, clean_snapshot(day_2), DAY_2, dim_path)
    apply_scd2(spark, clean_snapshot(day_2), DAY_2, dim_path)  # same snapshot again

    dim = spark.read.format("delta").load(str(dim_path))
    assert dim.count() == 5  # A, B old, B new, C, D (no duplicates from the re-run)
    assert dim.filter("is_current").count() == 4  # A, B new, C, D

    b_versions = {
        r["condicion_domicilio"]: r
        for r in dim.filter("ruc = '20000000002'").collect()
    }
    assert b_versions["HABIDO"]["valid_from"] == DAY_1
    assert b_versions["HABIDO"]["valid_to"] == DAY_2
    assert b_versions["HABIDO"]["is_current"] is False
    assert b_versions["NO HALLADO"]["valid_from"] == DAY_2
    assert b_versions["NO HALLADO"]["valid_to"] is None
    assert b_versions["NO HALLADO"]["is_current"] is True