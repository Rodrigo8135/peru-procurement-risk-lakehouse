"""Tests for the gold data quality checks."""

from datetime import date

import pytest

from lakehouse.quality.checks import ERROR, WARN
from lakehouse.quality.gold_checks import check_award_risk

WINDOW = (date(2026, 12, 16), date(2026, 12, 26))
IN_HISTORY = date(2026, 12, 20)

# Gold must contain only "a" and "b": the others are outside the history or not a company
SILVER_AWARDS = [
    ("a", IN_HISTORY, "company"),
    ("b", IN_HISTORY, "company"),
    ("old", date(2026, 12, 15), "company"),
    ("future", date(2026, 12, 28), "company"),
    ("c", IN_HISTORY, "consortium"),
]


def failed_rules(spark, gold, awards=SILVER_AWARDS):
    """Run the checks and return {rule: severity} for the ones that failed."""
    results = check_award_risk(
        spark.createDataFrame(gold, "award_id string, risk_at_award boolean"),
        spark.createDataFrame(awards, "award_id string, award_date date, supplier_type string"),
        WINDOW,
    )
    return {r.rule: r.severity for r in results if not r.passed}


@pytest.mark.parametrize(
    ("gold", "expected"),
    [
        ([("a", False), ("b", False)], {}),
        ([("a", False), ("a", False), ("b", False)], {"gold_unique_award": ERROR}),
        ([("a", False)], {"gold_matches_silver": ERROR}),
        ([("a", False), ("b", False), ("old", False)], {"gold_matches_silver": ERROR}),
        ([("a", False), ("b", False), ("future", False)], {"gold_matches_silver": ERROR}),
        ([("a", False), ("b", None)], {"gold_known_status": WARN}),
        ([("a", False), ("b", True)], {"gold_risk_rate": WARN}),  # 50 % is not plausible
    ],
)
def test_each_problem_is_caught_by_its_own_rule(spark, gold, expected):
    assert failed_rules(spark, gold) == expected


def test_empty_gold_is_an_error(spark):
    assert failed_rules(spark, [], awards=[]) == {"gold_not_empty": ERROR}
