from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, call, patch

import pytest

from src.visualisation import data_access as access


FIXED_NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)


def test_weather_columns_match_traffic_contract_fields():
    feature_contract_columns = {
        "date_time", "weather_main", "weather_description",
        "temp", "temperature_c", "rain_1h", "rain_mm",
        "snow_1h", "snowfall_cm", "precipitation_mm",
        "relative_humidity_pct", "clouds_all", "cloud_cover_pct",
        "wind_speed_kmh", "weather_code",
    }
    hourly_contract_columns = {
        "date_time", "weather_main", "weather_description",
        "avg_temp", "avg_temperature_c", "avg_rain_1h",
        "avg_rain_mm", "avg_snow_1h", "avg_snowfall_cm",
        "avg_precipitation_mm", "avg_relative_humidity_pct",
        "avg_clouds_all", "avg_cloud_cover_pct",
        "avg_wind_speed_kmh", "weather_code",
    }

    assert set(access.WEATHER_FEATURE_COLUMNS) == feature_contract_columns
    assert set(access.WEATHER_HOURLY_COLUMNS) == hourly_contract_columns


def test_create_spark_session_uses_configured_hdfs_values(monkeypatch):
    monkeypatch.setattr(access, "HDFS_URI", "hdfs://localhost:9000")
    monkeypatch.setattr(access, "HDFS_DATANODE_HOST", "localhost")

    builder = MagicMock()
    builder.appName.return_value = builder
    builder.config.return_value = builder
    builder.getOrCreate.return_value = "spark-session"

    with patch.object(access.SparkSession, "builder", builder):
        result = access.create_spark_session("dashboard-tests")

    assert result == "spark-session"
    builder.appName.assert_called_once_with("dashboard-tests")
    assert call("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000") in (
        builder.config.call_args_list
    )
    assert call("spark.hadoop.dfs.datanode.hostname", "localhost") in (
        builder.config.call_args_list
    )


def test_loaders_use_configured_product_paths():
    spark = MagicMock()
    spark.read.parquet.side_effect = lambda path: path

    assert access.load_traffic_features(spark) == access.TRAFFIC_FEATURES_PATH
    assert access.load_traffic_hourly(spark) == access.TRAFFIC_HOURLY_PATH

    taxi = access.load_taxi_aggregates(spark)
    assert set(taxi) == {
        "pickup_hour", "payment_type",
        "pickup_location", "distance_band",
    }
    assert spark.read.parquet.call_count == 6


def test_taxi_paths_match_existing_hdfs_directories():
    assert access.TAXI_AGGREGATE_PATHS == {
        "pickup_hour": (
            f"{access.HDFS_URI}/trafficflow/analytics/spark/"
            "taxi_by_pickup_hour_v1"
        ),
        "payment_type": (
            f"{access.HDFS_URI}/trafficflow/analytics/spark/"
            "taxi_by_payment_type_v1"
        ),
        "pickup_location": (
            f"{access.HDFS_URI}/trafficflow/analytics/spark/"
            "taxi_by_pickup_location_v1"
        ),
        "distance_band": (
            f"{access.HDFS_URI}/trafficflow/analytics/spark/"
            "taxi_by_distance_band_v1"
        ),
    }


@pytest.mark.parametrize(
    ("exists", "entries", "latest_window_end", "expected_status"),
    [
        (False, [], None, "missing"),
        (True, [], None, "missing"),
        (
            True,
            [{"type": "FILE", "pathSuffix": "part-000.parquet"}],
            None,
            "missing",
        ),
        (
            True,
            [{"type": "FILE", "pathSuffix": "part-000.parquet"}],
            FIXED_NOW - timedelta(minutes=30),
            "stale",
        ),
        (
            True,
            [{"type": "FILE", "pathSuffix": "part-000.parquet"}],
            FIXED_NOW - timedelta(minutes=2),
            "fresh",
        ),
    ],
)
def test_streaming_status_cases(
    exists, entries, latest_window_end, expected_status
):
    client = MagicMock()
    client.exists.return_value = exists
    client.list_directory.return_value = entries

    spark = MagicMock()
    spark.read.option.return_value.parquet.return_value = spark
    spark.agg.return_value.first.return_value = {
        "latest_window_end": latest_window_end,
    }

    max_expression = MagicMock()
    max_expression.alias.return_value = max_expression

    with patch.object(access, "HDFSClient", return_value=client), patch.object(
        access.F, "max", return_value=max_expression
    ), patch.object(access, "datetime") as datetime_mock:
        datetime_mock.now.return_value = FIXED_NOW
        datetime_mock.fromtimestamp.side_effect = datetime.fromtimestamp
        datetime_mock.timezone = timezone
        result = access.get_streaming_status(spark)

    assert result["status"] == expected_status
    client.close.assert_called_once()


def test_streaming_status_does_not_close_injected_client():
    client = MagicMock()
    client.exists.return_value = False

    with patch.object(access, "HDFSClient") as client_factory:
        result = access.get_streaming_status(MagicMock(), client=client)

    assert result["status"] == "missing"
    client.close.assert_not_called()
    client_factory.assert_not_called()


def test_streaming_status_rejects_negative_staleness_threshold():
    with pytest.raises(ValueError, match="cannot be negative"):
        access.get_streaming_status(MagicMock(), stale_after_minutes=-1)
