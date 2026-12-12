

import os

import pytest

os.environ.setdefault(
    "JAVA_HOME",
    r"C:\Program Files\Java\jdk-17.0.9",
)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.analytics.traffic_queries import (
    HDFS_FEATURES_PATH,
    REQUIRED_COLUMNS,
    load_traffic_features,
    traffic_by_hour,
    traffic_by_weekday,
    traffic_by_level,
    traffic_by_weather,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("TrafficFlow-Analytics-Tests")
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

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def sample_df(spark):
    rows = [
        (
            "2024-01-01 07:00:00",
            4500, 7, 0, "Monday", False, True,
            "high", "Clouds", 0.2,
        ),
        (
            "2024-01-01 07:30:00",
            3500, 7, 0, "Monday", False, True,
            "medium", "Clouds", 0.4,
        ),
        (
            "2024-01-02 10:00:00",
            1000, 10, 1, "Tuesday", False, False,
            "low", "Rain", 1.0,
        ),
    ]

    columns = [
        "date_time",
        "traffic_volume",
        "hour",
        "day_of_week",
        "day_name",
        "is_weekend",
        "is_rush_hour",
        "traffic_level",
        "weather_main",
        "precipitation_mm",
    ]

    return (
        spark.createDataFrame(rows, columns)
        .withColumn(
            "date_time",
            F.to_timestamp("date_time"),
        )
    )


def test_load_traffic_features(spark):
    loaded_df = load_traffic_features(
        spark,
        HDFS_FEATURES_PATH,
    )

    assert loaded_df.count() == 48187
    assert REQUIRED_COLUMNS.issubset(set(loaded_df.columns))


def test_traffic_by_hour(sample_df):
    results = {
        row["hour"]: row
        for row in traffic_by_hour(sample_df).collect()
    }

    morning = results[7]

    assert morning["observation_count"] == 2
    assert morning["total_traffic"] == 8000
    assert morning["average_traffic"] == pytest.approx(4000.0)
    assert morning["rush_hour_percentage"] == pytest.approx(100.0)

    non_rush = results[10]

    assert non_rush["observation_count"] == 1
    assert non_rush["rush_hour_percentage"] == pytest.approx(0.0)


def test_traffic_by_weekday(sample_df):
    results = {
        row["day_name"]: row
        for row in traffic_by_weekday(sample_df).collect()
    }

    assert results["Monday"]["observation_count"] == 2
    assert results["Monday"]["total_traffic"] == 8000
    assert results["Tuesday"]["observation_count"] == 1
    assert results["Tuesday"]["total_traffic"] == 1000


def test_traffic_by_level(sample_df):
    results = {
        row["traffic_level"]: row
        for row in traffic_by_level(sample_df).collect()
    }

    assert results["high"]["observation_count"] == 1
    assert results["medium"]["observation_count"] == 1
    assert results["low"]["observation_count"] == 1

    assert results["high"]["maximum_traffic"] == 4500
    assert results["low"]["minimum_traffic"] == 1000


def test_traffic_by_weather(sample_df):
    results = {
        row["weather_main"]: row
        for row in traffic_by_weather(sample_df).collect()
    }

    clouds = results["Clouds"]

    assert clouds["observation_count"] == 2
    assert clouds["average_traffic"] == pytest.approx(4000.0)
    assert clouds["average_precipitation_mm"] == pytest.approx(0.3)

    rain = results["Rain"]

    assert rain["observation_count"] == 1
    assert rain["average_precipitation_mm"] == pytest.approx(1.0)
