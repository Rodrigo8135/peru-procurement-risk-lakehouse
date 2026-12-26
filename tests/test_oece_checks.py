"""Tests for the OECE data quality checks."""

from datetime import date
from decimal import Decimal

import pytest

from lakehouse.quality.checks import ERROR, WARN
from lakehouse.quality.oece_checks import check_awards

RUN_DATE = date(2026, 12, 25)
SILVER_SCHEMA = (
    "award_id string, award_date date, amount decimal(18,2), currency string, supplier_type string"
)


def silver_row(award_id, day=date(2026, 12, 20), amount="100.00", currency="PEN", kind="company"):
    return (award_id, day, Decimal(amount), currency, kind)


def failed_rules(spark, silver, bronze_ids=("a", "b"), suppliers=(("a", "s1"), ("b", "s2"))):
    """Run the checks and return {rule: severity} for the ones that failed."""
    results = check_awards(
        spark.createDataFrame(list(silver), SILVER_SCHEMA),
        spark.createDataFrame([(i,) for i in bronze_ids], "awards_0_id string"),
        spark.createDataFrame(list(suppliers), "awards_0_id string, awards_0_suppliers_0_id string"),
        RUN_DATE,
    )
    return {r.rule: r.severity for r in results if not r.passed}


def test_healthy_data_passes_every_check(spark):
    silver = [silver_row("a"), silver_row("b")]

    # "a" is repeated in bronze on purpose: copies there are normal and must not fail
    assert failed_rules(spark, silver, bronze_ids=("a", "a", "b")) == {}


@pytest.mark.parametrize(
    ("silver", "expected"),
    [
        ([silver_row("a"), silver_row("a"), silver_row("b")], {"oece_unique_award": ERROR}),
        ([silver_row("a")], {"oece_no_lost_awards": ERROR}),
        ([silver_row("a"), silver_row("b", currency=None)], {"oece_required_fields": ERROR}),
        ([silver_row("a"), silver_row("b"), silver_row("c")], {"oece_stale_awards": WARN}),
        ([silver_row("a"), silver_row("b", day=date(2027, 1, 1))], {"oece_no_future_dates": WARN}),
        ([silver_row("a"), silver_row("b", amount="0.00")], {"oece_positive_amount": WARN}),
        ([silver_row("a"), silver_row("b", kind="missing")], {"oece_missing_supplier_rate": WARN}),
        ([silver_row("a"), silver_row("b", kind="other")], {"oece_unknown_supplier_rate": WARN}),
    ],
)
def test_each_problem_is_caught_by_its_own_rule(spark, silver, expected):
    assert failed_rules(spark, silver) == expected


def test_award_with_two_suppliers_is_reported(spark):
    silver = [silver_row("a"), silver_row("b")]
    suppliers = [("a", "s1"), ("a", "s9"), ("b", "s2")]

    assert failed_rules(spark, silver, suppliers=suppliers) == {"oece_single_supplier": WARN}


def test_empty_tables_are_an_error(spark):
    assert failed_rules(spark, [], bronze_ids=(), suppliers=()) == {"oece_not_empty": ERROR}
