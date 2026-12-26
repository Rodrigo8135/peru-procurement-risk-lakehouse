"""Tests for the OECE award silver layer."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from lakehouse.silver.oece_award import (
    AWARDS_TABLE,
    CONTRACTS_TABLE,
    SILVER_TABLE,
    SUPPLIERS_TABLE,
    build_awards,
    run_silver,
    supplier_type,
)

AWARD_SCHEMA = (
    "ocid string, id string, awards_0_id string, awards_0_value_amount string, "
    "awards_0_value_currency string, awards_0_date string, source_month string"
)
SUPPLIER_SCHEMA = (
    "id string, awards_0_id string, awards_0_suppliers_0_id string, "
    "awards_0_suppliers_0_name string, source_month string"
)
CONTRACT_SCHEMA = "contracts_0_id string, contracts_0_awardID string, contracts_0_dateSigned string"

RELEASE_1 = "ocds-1-2026-12-24T10:00:00-05:00"
RELEASE_2 = "ocds-1-2026-12-25T10:00:00-05:00"
RUC = "20123456789"
AWARD = f"1-{RUC}"


def award_row(award_id=AWARD, amount="100.0", release=RELEASE_1):
    return ("ocds-1", release, award_id, amount, "PEN", "2026-10-23T00:00:00-05:00", "2026-05")


def supplier_row(award_id=AWARD, code=RUC, release=RELEASE_1):
    return (release, award_id, f"PE-RUC-{code}", " EMPRESA UNO SAC ", "2026-05")


def make_inputs(spark, awards, suppliers=(), contracts=()):
    return (
        spark.createDataFrame(list(awards), AWARD_SCHEMA),
        spark.createDataFrame(list(suppliers), SUPPLIER_SCHEMA),
        spark.createDataFrame(list(contracts), CONTRACT_SCHEMA),
    )


def write_bronze(root, awards, suppliers, contracts):
    tables = {AWARDS_TABLE: awards, SUPPLIERS_TABLE: suppliers, CONTRACTS_TABLE: contracts}
    for table, df in tables.items():
        df.write.format("delta").mode("overwrite").save(str(root / table))


def test_build_awards_cleans_and_types_the_columns(spark):
    inputs = make_inputs(spark, [award_row(amount="1241214.8900000001")], [supplier_row()])

    row = build_awards(*inputs).collect()[0]

    assert row["award_date"] == date(2026, 10, 23)
    assert row["amount"] == Decimal("1241214.89")
    assert row["supplier_id"] == RUC
    assert row["supplier_name"] == "EMPRESA UNO SAC"
    assert row["supplier_type"] == "company"
    assert row["contract_count"] == 0
    assert row["first_signed_date"] is None


def test_build_awards_removes_copies_and_does_not_multiply_rows(spark):
    contracts = [
        ("c1", AWARD, "2026-11-10T00:00:00-05:00"),
        ("c1", AWARD, "2026-11-10T00:00:00-05:00"),  # copy
        ("c2", AWARD, "2026-11-05T00:00:00-05:00"),
    ]
    inputs = make_inputs(spark, [award_row()] * 2, [supplier_row()] * 2, contracts)

    rows = build_awards(*inputs).collect()

    assert len(rows) == 1
    assert rows[0]["contract_count"] == 2
    assert rows[0]["first_signed_date"] == date(2026, 11, 5)


def test_build_awards_keeps_the_most_recent_release(spark):
    awards = [award_row(amount="100.0", release=RELEASE_1), award_row(amount="250.0", release=RELEASE_2)]

    rows = build_awards(*make_inputs(spark, awards, [supplier_row()])).collect()

    assert [r["amount"] for r in rows] == [Decimal("250.00")]


def test_build_awards_keeps_awards_without_supplier(spark):
    inputs = make_inputs(spark, [award_row(award_id="1-99999999999")])

    row = build_awards(*inputs).collect()[0]

    assert row["supplier_id"] is None
    assert row["supplier_type"] == "missing"


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("20123456789", "company"),
        ("10310091974", "natural_person"),
        ("1860246", "consortium"),
        ("L9000032993", "foreign"),
        ("99000001234", "other"),
        (None, "missing"),
    ],
)
def test_supplier_type(spark, code, expected):
    df = spark.createDataFrame([(code,)], "code string")

    assert df.select(supplier_type(F.col("code"))).collect()[0][0] == expected


def test_run_silver_updates_inserts_and_is_idempotent(spark, tmp_path):
    root = tmp_path / "lakehouse"
    other = "2-20999999999"

    def read_silver():
        rows = spark.read.format("delta").load(str(root / SILVER_TABLE)).collect()
        return {r["award_id"]: r for r in rows}

    write_bronze(root, *make_inputs(spark, [award_row(), award_row(other)], [supplier_row()]))
    run_silver(spark, root)
    first = read_silver()

    run_silver(spark, root)  # same bronze again: nothing changes
    assert read_silver() == first

    # next day: AWARD gets a contract, `other` stays the same and a new award appears
    new = "3-20888888888"
    contracts = [("c1", AWARD, "2026-12-26T00:00:00-05:00")]
    awards = [award_row(), award_row(other), award_row(new)]
    write_bronze(root, *make_inputs(spark, awards, [supplier_row()], contracts))
    run_silver(spark, root)
    second = read_silver()

    assert set(second) == {AWARD, other, new}
    assert second[AWARD]["contract_count"] == 1
    assert second[AWARD]["updated_at"] > first[AWARD]["updated_at"]
    assert second[other] == first[other]  # unchanged rows are not rewritten
