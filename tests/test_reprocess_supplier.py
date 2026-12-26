"""Tests for rebuilding the supplier history from a date."""

from datetime import date

import pytest

from lakehouse.bronze.sunat_padron import BRONZE_TABLE
from lakehouse.silver.reprocess_supplier import check_replayable, reprocess_from, rewind_dim
from lakehouse.silver.sunat_supplier import DIM_TABLE, run_silver

DAY_1, DAY_2, DAY_3 = date(2026, 12, 18), date(2026, 12, 20), date(2026, 12, 21)
DIM_SCHEMA = "ruc string, valid_from date, valid_to date, is_current boolean"
BRONZE_SCHEMA = (
    "ruc string, razon_social string, estado string, condicion_domicilio string, "
    "ubigeo string, snapshot_date date"
)
RUC_A, RUC_B, RUC_C = "20000000001", "20000000002", "20000000003"


def test_rewind_dim_undoes_everything_from_the_date(spark):
    dim = spark.createDataFrame(
        [
            ("closed_before", DAY_1, DAY_2, False),  # closed before DAY_3: untouched
            ("closed_before", DAY_2, None, True),
            ("closed_on_day", DAY_1, DAY_3, False),  # closed on DAY_3: must be open again
            ("closed_on_day", DAY_3, None, True),  # created on DAY_3: must disappear
            ("new_on_day", DAY_3, None, True),
        ],
        DIM_SCHEMA,
    )

    rows = {tuple(r) for r in rewind_dim(dim, DAY_3).collect()}

    assert rows == {
        ("closed_before", DAY_1, DAY_2, False),
        ("closed_before", DAY_2, None, True),
        ("closed_on_day", DAY_1, None, True),
    }


def test_check_replayable_refuses_to_lose_history():
    check_replayable({DAY_1, DAY_2}, {DAY_1, DAY_2, DAY_3}, DAY_2)  # everything can be rebuilt

    with pytest.raises(ValueError, match="missing"):
        check_replayable({DAY_1, DAY_2, DAY_3}, {DAY_1, DAY_3}, DAY_2)
    with pytest.raises(ValueError, match="no snapshots"):
        check_replayable({DAY_1}, {DAY_1}, DAY_2)


def write_bronze(spark, root, condition_a_on_day_2):
    """Three snapshots: A changes on day 2, B changes on day 3 and C appears on day 2."""
    def row(ruc, condition, day):
        return (ruc, f"EMPRESA {ruc}", "ACTIVO", condition, "150101", day)

    rows = [
        row(RUC_A, "HABIDO", DAY_1), row(RUC_B, "HABIDO", DAY_1),
        row(RUC_A, condition_a_on_day_2, DAY_2), row(RUC_B, "HABIDO", DAY_2), row(RUC_C, "HABIDO", DAY_2),
        row(RUC_A, "HABIDO", DAY_3), row(RUC_B, "NO HABIDO", DAY_3), row(RUC_C, "HABIDO", DAY_3),
    ]
    (
        spark.createDataFrame(rows, BRONZE_SCHEMA)
        .write.format("delta").mode("overwrite").partitionBy("snapshot_date")
        .save(str(root / BRONZE_TABLE))
    )


def read_dim(spark, root):
    dim = spark.read.format("delta").load(str(root / DIM_TABLE))
    columns = ["ruc", "valid_from", "condicion_domicilio", "valid_to", "is_current"]
    return sorted(tuple(r) for r in dim.select(*columns).collect())


@pytest.mark.parametrize("from_date", [DAY_1, DAY_2])
def test_reprocess_gives_the_same_result_as_a_full_rebuild(spark, tmp_path, from_date):
    fixed, rebuilt = tmp_path / "fixed", tmp_path / "rebuilt"

    write_bronze(spark, fixed, condition_a_on_day_2="WRONG VALUE")
    run_silver(spark, fixed)
    write_bronze(spark, fixed, condition_a_on_day_2="NO HALLADO")  # the error is corrected in bronze
    replayed = reprocess_from(spark, fixed, from_date)

    write_bronze(spark, rebuilt, condition_a_on_day_2="NO HALLADO")
    run_silver(spark, rebuilt)

    assert replayed == [d for d in (DAY_1, DAY_2, DAY_3) if d >= from_date]
    assert read_dim(spark, fixed) == read_dim(spark, rebuilt)
