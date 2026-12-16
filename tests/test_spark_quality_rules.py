from datetime import datetime
import os
import sys

import pytest
from pyspark.sql import SparkSession

from src.validation.spark_rules import (
    deduplicate_source_rows,
    out_of_period_condition,
    valid_timestamp_condition,
)


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[1]")
        .appName("MetroPulseQualityTests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_duplicate_source_hashes_are_reduced_to_one_row(spark):
    rows = [
        ("hash-a", datetime(2024, 1, 1, 10, 0)),
        ("hash-a", datetime(2024, 1, 1, 10, 0)),
        ("hash-b", datetime(2024, 1, 1, 11, 0)),
    ]
    dataframe = spark.createDataFrame(rows, ["source_record_hash", "pickup_datetime"])

    result = deduplicate_source_rows(dataframe)

    assert result.count() == 2
    assert result.select("source_record_hash").distinct().count() == 2


def test_invalid_or_missing_timestamps_are_rejected(spark):
    rows = [
        (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 10, 15)),
        (datetime(2024, 1, 1, 10, 15), datetime(2024, 1, 1, 10, 0)),
        (None, datetime(2024, 1, 1, 10, 0)),
        (datetime(2024, 1, 1, 10, 0), None),
    ]
    dataframe = spark.createDataFrame(rows, ["pickup_datetime", "dropoff_datetime"])

    valid = dataframe.filter(
        valid_timestamp_condition("pickup_datetime", "dropoff_datetime")
    )

    assert valid.count() == 1


def test_out_of_period_trips_are_flagged_but_not_lost(spark):
    rows = [
        (datetime(2024, 1, 15, 10, 0),),
        (datetime(2024, 2, 1, 12, 0),),
        (None,),
    ]
    dataframe = spark.createDataFrame(rows, ["pickup_datetime"])

    out_of_period = dataframe.filter(
        out_of_period_condition("pickup_datetime", "2024-01")
    )

    assert dataframe.count() == 3
    assert out_of_period.count() == 1
    assert out_of_period.first()["pickup_datetime"] == datetime(2024, 2, 1, 12, 0)
