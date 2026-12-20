"""Tests for the SUNAT supplier silver layer."""

from lakehouse.silver.sunat_supplier import clean_snapshot

BRONZE_COLS = ["ruc", "razon_social", "estado", "condicion_domicilio", "ubigeo"]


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