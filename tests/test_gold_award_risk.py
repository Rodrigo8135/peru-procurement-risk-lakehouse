"""Tests for the gold award risk table."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakehouse.control import set_watermark
from lakehouse.gold.award_risk import (
    AWARD_TABLE,
    DIM_TABLE,
    GOLD_TABLE,
    STEP,
    build_award_risk,
    risk_reason,
    run_gold,
)

AWARD_SCHEMA = (
    "award_id string, award_date date, amount decimal(18,2), currency string, supplier_id string, "
    "supplier_name string, supplier_type string, contract_count int"
)
DIM_SCHEMA = "ruc string, estado string, condicion_domicilio string, valid_from date, valid_to date"
RUC = "20123456789"


def day(number):
    return date(2026, 12, number)


def award(award_day, award_id="a", ruc=RUC, kind="company"):
    return (award_id, day(award_day), Decimal("100.00"), "PEN", ruc, "EMPRESA UNO SAC", kind, 0)


def version(condicion, start, end=None, estado="ACTIVO"):
    return (RUC, estado, condicion, day(start), day(end) if end else None)


def build(spark, awards, versions):
    rows = build_award_risk(
        spark.createDataFrame(awards, AWARD_SCHEMA),
        spark.createDataFrame(versions, DIM_SCHEMA),
        window=(day(16), day(26)),
    ).collect()
    return {r["award_id"]: r for r in rows}


@pytest.mark.parametrize(
    ("estado", "condicion", "expected"),
    [
        ("ACTIVO", "HABIDO", None),
        ("ACTIVO", "PENDIENTE", None),
        ("ACTIVO", None, None),
        ("ACTIVO", "NO HABIDO", "no_habido"),
        ("ACTIVO", "NO HALLADO", "no_hallado"),
        ("ACTIVO", "NO HALLADO SE MUDO D", "no_hallado"),
        ("BAJA DE OFICIO", "HABIDO", "inactive_ruc"),
        ("BAJA DE OFICIO", "NO HABIDO", "inactive_ruc"),  # the most serious one wins
    ],
)
def test_risk_reason(spark, estado, condicion, expected):
    df = spark.createDataFrame([(estado, condicion)], "estado string, condicion string")

    assert df.select(risk_reason(F.col("estado"), F.col("condicion"))).first()[0] == expected


def test_later_problem_is_not_risk_at_award(spark):
    versions = [version("HABIDO", 16, 22), version("NO HABIDO", 22)]

    row = build(spark, [award(20)], versions)["a"]

    assert row["condicion_at_award"] == "HABIDO"
    assert row["risk_at_award"] is False
    assert row["risk_after_award"] is True
    assert row["first_risk_after_date"] == day(22)


def test_problem_fixed_later_is_still_risk_at_award(spark):
    versions = [version("NO HALLADO", 16, 18), version("HABIDO", 18)]

    row = build(spark, [award(16)], versions)["a"]

    assert row["risk_at_award"] is True
    assert row["risk_reason"] == "no_hallado"
    assert row["risk_after_award"] is False


def test_award_on_the_day_of_the_change_uses_the_new_version(spark):
    versions = [version("HABIDO", 16, 20), version("NO HABIDO", 20)]

    rows = build(spark, [award(20)], versions)

    assert len(rows) == 1
    assert rows["a"]["risk_reason"] == "no_habido"


def test_only_company_awards_inside_the_history_are_kept(spark):
    awards = [
        award(15, "too_old"),
        award(16, "first_day"),
        award(26, "last_day"),
        award(28, "future"),  # its SUNAT status is not known yet
        award(20, "consortium", "1860246", "consortium"),
    ]

    assert set(build(spark, awards, [version("HABIDO", 16)])) == {"first_day", "last_day"}


def test_unknown_ruc_is_null_and_not_reported_as_clean(spark):
    row = build(spark, [award(20, ruc="20999999999")], [version("HABIDO", 16)])["a"]

    assert row["risk_at_award"] is None
    assert row["risk_after_award"] is False


def test_run_gold_is_idempotent_and_stops_at_the_last_snapshot(spark, tmp_path):
    awards = spark.createDataFrame([award(26, "today"), award(28, "future")], AWARD_SCHEMA)
    versions = spark.createDataFrame([version("NO HABIDO", 16)], DIM_SCHEMA)
    awards.write.format("delta").save(str(tmp_path / AWARD_TABLE))
    versions.write.format("delta").save(str(tmp_path / DIM_TABLE))
    set_watermark(spark, tmp_path, STEP, day(26))  # day 26 had no changes, so only this knows it

    run_gold(spark, tmp_path)
    run_gold(spark, tmp_path)

    rows = spark.read.format("delta").load(str(tmp_path / GOLD_TABLE)).collect()
    assert [(r["award_id"], r["risk_reason"]) for r in rows] == [("today", "no_habido")]
