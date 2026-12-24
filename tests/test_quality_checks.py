"""Tests for the data quality checks."""

from datetime import date

from lakehouse.bronze.sunat_padron import BRONZE_TABLE, REJECTED_TABLE
from lakehouse.quality.checks import check_bronze, check_silver
from lakehouse.silver.sunat_supplier import DIM_TABLE

DAY_1 = date(2026, 12, 18)
DAY_2 = date(2026, 12, 20)


def test_bronze_checks_flag_volume_drop_and_high_rejection(spark, tmp_path):
    rows = [(f"200000000{i:02d}", DAY_1) for i in range(10)]
    rows += [(f"200000000{i:02d}", DAY_2) for i in range(5)]  # half the companies vanished
    spark.createDataFrame(rows, "ruc string, snapshot_date date") \
        .write.format("delta").save(str(tmp_path / BRONZE_TABLE))
    spark.createDataFrame([("bad|line", DAY_2)], "raw_line string, snapshot_date date") \
        .write.format("delta").save(str(tmp_path / REJECTED_TABLE))

    results = {r.rule: r for r in check_bronze(spark, tmp_path, DAY_2)}

    assert results["bronze_not_empty"].passed
    assert not results["bronze_volume_change"].passed  # 10 -> 5 rows is a 50 % drop
    assert not results["bronze_rejected_rate"].passed  # 1 of 6 rows rejected


def test_silver_checks_detect_broken_history(spark, tmp_path):
    spark.createDataFrame(
        [("20000000001", DAY_2), ("20000000002", DAY_2)], "ruc string, snapshot_date date"
    ).write.format("delta").save(str(tmp_path / BRONZE_TABLE))
    spark.createDataFrame(
        [
            ("20000000001", "ACTIVO", DAY_1, None, True),
            ("20000000001", "ACTIVO", DAY_2, None, True),            # two current versions
            ("20000000002", "ACTIVO", DAY_2, DAY_1, False),          # ends before it starts
        ],
        "ruc string, estado string, valid_from date, valid_to date, is_current boolean",
    ).write.format("delta").save(str(tmp_path / DIM_TABLE))

    results = {r.rule: r for r in check_silver(spark, tmp_path, DAY_2)}

    assert not results["silver_unique_current"].passed
    assert not results["silver_current_matches_bronze"].passed  # 1 current RUC vs 2 in bronze
    assert not results["silver_valid_date_ranges"].passed
    assert results["silver_known_estado"].passed
