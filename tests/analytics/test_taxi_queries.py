
import os

import pytest

os.environ.setdefault(
    "JAVA_HOME",
    r"C:\Program Files\Java\jdk-17.0.9",
)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.analytics.taxi_queries import (
    load_taxi_data,
    taxi_by_pickup_hour,
    taxi_by_payment_type,
    taxi_by_pickup_location,
    taxi_by_distance_band,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("TrafficFlow-Taxi-Analytics-Tests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            "spark.hadoop.fs.defaultFS",
            "hdfs://localhost:9000",
        )
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true",
        )
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("WARN")

    yield session

    session.stop()


@pytest.fixture
def taxi_df(spark):
    rows = [
        (
            "2024-01-01 08:15:00",
            "2024-01-01 08:30:00",
            1, 2.5, 1, 10.0, 2.0, 15.0, 15.0, 100,
        ),
        (
            "2024-01-01 08:45:00",
            "2024-01-01 09:05:00",
            2, 4.0, 2, 20.0, 0.0, 25.0, 20.0, 100,
        ),
        (
            "2024-01-01 17:10:00",
            "2024-01-01 17:40:00",
            1, 12.0, 1, 50.0, 10.0, 65.0, 30.0, 200,
        ),
    ]

    columns = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "trip_duration_minutes",
        "PULocationID",
    ]

    df = spark.createDataFrame(rows, columns)

    return (
        df.withColumn(
            "tpep_pickup_datetime",
            F.to_timestamp("tpep_pickup_datetime"),
        )
        .withColumn(
            "tpep_dropoff_datetime",
            F.to_timestamp("tpep_dropoff_datetime"),
        )
    )


def test_load_actual_taxi_dataset(spark):
    path = (
        "file:///D:/Big Data/TrafficFlow/"
        "data/processed/silver/taxi_cleaned.parquet"
    )

    df = load_taxi_data(spark, path)

    assert df.count() == 2_962_151
    assert "PULocationID" in df.columns
    assert "trip_duration_minutes" in df.columns


def test_taxi_by_pickup_hour(taxi_df):
    result = taxi_by_pickup_hour(taxi_df).collect()

    assert len(result) == 2
    assert result[0]["pickup_hour"] == 8
    assert result[0]["trip_count"] == 2
    assert result[1]["pickup_hour"] == 17
    assert result[1]["trip_count"] == 1


def test_taxi_by_payment_type(taxi_df):
    result = taxi_by_payment_type(taxi_df).collect()

    assert len(result) == 2
    assert result[0]["payment_type"] == 1
    assert result[0]["trip_count"] == 2
    assert result[1]["payment_type"] == 2
    assert result[1]["trip_count"] == 1


def test_taxi_by_pickup_location(taxi_df):
    result = taxi_by_pickup_location(taxi_df).collect()

    assert len(result) == 2
    assert result[0]["PULocationID"] == 100
    assert result[0]["trip_count"] == 2
    assert result[1]["PULocationID"] == 200
    assert result[1]["trip_count"] == 1


def test_taxi_by_distance_band(taxi_df):
    result = taxi_by_distance_band(taxi_df).collect()

    assert len(result) == 3

    counts = {
        row["distance_band"]: row["trip_count"]
        for row in result
    }

    assert counts["1-3 miles"] == 1
    assert counts["3-5 miles"] == 1
    assert counts["10+ miles"] == 1
