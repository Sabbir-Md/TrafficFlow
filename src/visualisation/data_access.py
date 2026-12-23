"""Read-only access to TrafficFlow dashboard datasets."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.storage.hdfs_client import HDFSClient


HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:9000").rstrip("/")
HDFS_NAMENODE_HOST = os.getenv("HDFS_NAMENODE_HOST", "namenode")
HDFS_WEBHDFS_URL = os.getenv(
    "HDFS_WEBHDFS_URL",
    f"http://{HDFS_NAMENODE_HOST}:9870",
)
HDFS_DATANODE_HOST = os.getenv("HDFS_DATANODE_HOST", "datanode")

GOLD_DIRECTORY = "/trafficflow/products/gold"
TAXI_ANALYTICS_DIRECTORY = "/trafficflow/analytics/spark"

TRAFFIC_FEATURES_PATH = (
    f"{HDFS_URI}{GOLD_DIRECTORY}/traffic_features_v1.parquet"
)
TRAFFIC_HOURLY_PATH = (
    f"{HDFS_URI}{GOLD_DIRECTORY}/traffic_hourly_v1.parquet"
)
STREAMING_METRICS_PATH = (
    f"{HDFS_URI}{GOLD_DIRECTORY}/traffic_window_metrics_v1"
)

TAXI_AGGREGATE_PATHS = {
    "pickup_hour": (
        f"{HDFS_URI}{TAXI_ANALYTICS_DIRECTORY}/"
        "taxi_by_pickup_hour_v1"
    ),
    "payment_type": (
        f"{HDFS_URI}{TAXI_ANALYTICS_DIRECTORY}/"
        "taxi_by_payment_type_v1"
    ),
    "pickup_location": (
        f"{HDFS_URI}{TAXI_ANALYTICS_DIRECTORY}/"
        "taxi_by_pickup_location_v1"
    ),
    "distance_band": (
        f"{HDFS_URI}{TAXI_ANALYTICS_DIRECTORY}/"
        "taxi_by_distance_band_v1"
    ),
}

WEATHER_FEATURE_COLUMNS = [
    "date_time",
    "weather_main",
    "weather_description",
    "temp",
    "temperature_c",
    "rain_1h",
    "rain_mm",
    "snow_1h",
    "snowfall_cm",
    "precipitation_mm",
    "relative_humidity_pct",
    "clouds_all",
    "cloud_cover_pct",
    "wind_speed_kmh",
    "weather_code",
]

WEATHER_HOURLY_COLUMNS = [
    "date_time",
    "weather_main",
    "weather_description",
    "avg_temp",
    "avg_temperature_c",
    "avg_rain_1h",
    "avg_rain_mm",
    "avg_snow_1h",
    "avg_snowfall_cm",
    "avg_precipitation_mm",
    "avg_relative_humidity_pct",
    "avg_clouds_all",
    "avg_cloud_cover_pct",
    "avg_wind_speed_kmh",
    "weather_code",
]


def create_spark_session(
    app_name: str = "TrafficFlow-Dashboard",
) -> SparkSession:
    """Create a Spark session configured to read the configured HDFS."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.hadoop.fs.defaultFS", HDFS_URI)
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true",
        )
        .config(
            "spark.hadoop.dfs.datanode.hostname",
            HDFS_DATANODE_HOST,
        )
        .getOrCreate()
    )


def load_traffic_features(
    spark: SparkSession,
    path: str | None = None,
) -> DataFrame:
    """Read the traffic_features_v1 Gold Parquet product."""
    return spark.read.parquet(path or TRAFFIC_FEATURES_PATH)


def load_traffic_hourly(
    spark: SparkSession,
    path: str | None = None,
) -> DataFrame:
    """Read the traffic_hourly_v1 Gold Parquet product."""
    return spark.read.parquet(path or TRAFFIC_HOURLY_PATH)


def load_weather_features(spark: SparkSession) -> DataFrame:
    """Select weather fields from traffic_features_v1."""
    return load_traffic_features(spark).select(*WEATHER_FEATURE_COLUMNS)


def load_weather_hourly(spark: SparkSession) -> DataFrame:
    """Select aggregated weather fields from traffic_hourly_v1."""
    return load_traffic_hourly(spark).select(*WEATHER_HOURLY_COLUMNS)


def load_taxi_aggregates(
    spark: SparkSession,
) -> dict[str, DataFrame]:
    """Read existing published taxi aggregates without regenerating them."""
    return {
        name: spark.read.parquet(path)
        for name, path in TAXI_AGGREGATE_PATHS.items()
    }


def load_streaming_metrics(
    spark: SparkSession,
    path: str | None = None,
) -> DataFrame:
    """Read committed streaming Parquet files, including nested output dirs."""
    return (
        spark.read
        .option("recursiveFileLookup", "true")
        .parquet(path or STREAMING_METRICS_PATH)
    )


def _hdfs_path(uri_or_path: str) -> str:
    """Convert an HDFS URI or absolute path to a WebHDFS path."""
    parsed = urlsplit(uri_or_path)
    return parsed.path if parsed.scheme else uri_or_path


def _list_parquet_files(
    client: HDFSClient,
    directory: str,
) -> list[dict[str, Any]]:
    """List Parquet files under one target directory, recursively."""
    pending = [directory]
    parquet_files: list[dict[str, Any]] = []

    while pending:
        current = pending.pop()

        for entry in client.list_directory(current):
            suffix = entry.get("pathSuffix", "")
            entry_path = f"{current.rstrip('/')}/{suffix}"

            if entry.get("type") == "DIRECTORY":
                pending.append(entry_path)
            elif (
                entry.get("type") == "FILE"
                and suffix.endswith(".parquet")
            ):
                parquet_files.append(entry)

    return parquet_files


def get_streaming_status(
    spark: SparkSession,
    stale_after_minutes: int = 15,
    client: HDFSClient | None = None,
) -> dict[str, Any]:
    """Report missing, stale, or fresh streaming metrics.

    Freshness is based on the latest metric window_end in UTC. The newest
    Parquet-file modification time is included as diagnostic metadata.
    """
    if stale_after_minutes < 0:
        raise ValueError("stale_after_minutes cannot be negative")

    owns_client = client is None
    hdfs = client or HDFSClient(
        namenode_url=HDFS_WEBHDFS_URL,
        datanode_host=HDFS_DATANODE_HOST,
    )
    hdfs_path = _hdfs_path(STREAMING_METRICS_PATH)

    try:
        if not hdfs.exists(hdfs_path):
            return {
                "status": "missing",
                "reason": "Streaming metrics path does not exist.",
                "latest_window_end": None,
                "age_seconds": None,
                "latest_file_modified_utc": None,
            }

        parquet_files = _list_parquet_files(hdfs, hdfs_path)

        if not parquet_files:
            return {
                "status": "missing",
                "reason": "No Parquet part files were found.",
                "latest_window_end": None,
                "age_seconds": None,
                "latest_file_modified_utc": None,
            }

        modified_ms = [
            item["modificationTime"]
            for item in parquet_files
            if item.get("modificationTime") is not None
        ]
        latest_file_modified = (
            datetime.fromtimestamp(
                max(modified_ms) / 1000,
                tz=timezone.utc,
            )
            if modified_ms
            else None
        )

        metrics = load_streaming_metrics(spark)
        latest_window_end = (
            metrics.agg(F.max("window_end").alias("latest_window_end"))
            .first()["latest_window_end"]
        )

        if latest_window_end is None:
            return {
                "status": "missing",
                "reason": "Parquet files contain no metric rows.",
                "latest_window_end": None,
                "age_seconds": None,
                "latest_file_modified_utc": latest_file_modified,
            }

        if latest_window_end.tzinfo is None:
            latest_window_end = latest_window_end.replace(
                tzinfo=timezone.utc
            )
        else:
            latest_window_end = latest_window_end.astimezone(
                timezone.utc
            )

        now = datetime.now(timezone.utc)
        age_seconds = (now - latest_window_end).total_seconds()
        stale_limit = timedelta(minutes=stale_after_minutes)

        return {
            "status": (
                "stale"
                if age_seconds > stale_limit.total_seconds()
                else "fresh"
            ),
            "reason": (
                "Latest metric window exceeds the configured age limit."
                if age_seconds > stale_limit.total_seconds()
                else "Latest metric window is within the configured age limit."
            ),
            "latest_window_end": latest_window_end,
            "age_seconds": age_seconds,
            "latest_file_modified_utc": latest_file_modified,
        }
    finally:
        if owns_client:
            hdfs.close()
