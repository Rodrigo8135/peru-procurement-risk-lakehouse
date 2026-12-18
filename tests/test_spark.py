"""Tests for the Spark session factory."""

from pyspark.sql import SparkSession


def test_spark_session_starts(spark: SparkSession) -> None:
    assert spark.version.startswith("4.")


def test_delta_write_and_read_roundtrip(spark: SparkSession, tmp_path) -> None:
    path = str(tmp_path / "delta_table")
    df = spark.createDataFrame([(1, "ACTIVO"), (2, "BAJA")], ["id", "estado"])

    df.write.format("delta").save(path)
    result = spark.read.format("delta").load(path)

    assert result.count() == 2
    assert sorted(result.columns) == ["estado", "id"]