
"""Distributed traffic analytics using PySpark DataFrames."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


HDFS_FEATURES_PATH = (
    "hdfs://localhost:9000/trafficflow/products/gold/"
    "traffic_features_v1.parquet"
)

REQUIRED_COLUMNS = {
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
}


def load_traffic_features(
    spark: SparkSession,
    path: str = HDFS_FEATURES_PATH,
) -> DataFrame:
    """Load and validate traffic features from HDFS."""

    df = spark.read.parquet(path)

    missing = REQUIRED_COLUMNS.difference(df.columns)

    if missing:
        raise ValueError(
            f"Traffic features are missing required columns: "
            f"{sorted(missing)}"
        )

    if df.limit(1).count() == 0:
        raise ValueError("Traffic features dataset is empty.")

    return df


def traffic_by_hour(df: DataFrame) -> DataFrame:
    """Calculate traffic statistics for each hour of the day."""

    return (
        df.groupBy("hour")
        .agg(
            F.count("*").alias("observation_count"),
            F.sum("traffic_volume").alias("total_traffic"),
            F.round(
                F.avg("traffic_volume"), 2
            ).alias("average_traffic"),
            F.round(
                F.avg(F.col("is_rush_hour").cast("double")) * 100,
                2,
            ).alias("rush_hour_percentage"),
        )
        .orderBy("hour")
    )


def traffic_by_weekday(df: DataFrame) -> DataFrame:
    """Calculate traffic statistics for each weekday."""

    return (
        df.groupBy("day_of_week", "day_name")
        .agg(
            F.count("*").alias("observation_count"),
            F.sum("traffic_volume").alias("total_traffic"),
            F.round(
                F.avg("traffic_volume"), 2
            ).alias("average_traffic"),
        )
        .orderBy("day_of_week")
    )


def traffic_by_level(df: DataFrame) -> DataFrame:
    """Summarize observations by traffic level."""

    return (
        df.groupBy("traffic_level")
        .agg(
            F.count("*").alias("observation_count"),
            F.round(
                F.avg("traffic_volume"), 2
            ).alias("average_traffic"),
            F.max("traffic_volume").alias("maximum_traffic"),
            F.min("traffic_volume").alias("minimum_traffic"),
        )
        .orderBy("traffic_level")
    )


def traffic_by_weather(df: DataFrame) -> DataFrame:
    """Analyze traffic volume across weather conditions."""

    return (
        df.groupBy("weather_main")
        .agg(
            F.count("*").alias("observation_count"),
            F.round(
                F.avg("traffic_volume"), 2
            ).alias("average_traffic"),
            F.round(
                F.avg("precipitation_mm"), 2
            ).alias("average_precipitation_mm"),
        )
        .orderBy(F.desc("observation_count"))
    )


def run_traffic_analytics(
    spark: SparkSession,
    path: str = HDFS_FEATURES_PATH,
) -> dict[str, DataFrame]:
    """Load traffic features and execute all analytical queries."""

    df = load_traffic_features(spark, path)

    return {
        "traffic_by_hour": traffic_by_hour(df),
        "traffic_by_weekday": traffic_by_weekday(df),
        "traffic_by_level": traffic_by_level(df),
        "traffic_by_weather": traffic_by_weather(df),
    }


if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("TrafficFlow-Distributed-Traffic-Analytics")
        .master("local[*]")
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

    spark.sparkContext.setLogLevel("WARN")

    try:
        results = run_traffic_analytics(spark)

        for name, result in results.items():
            print(f"\n{name}")
            print("=" * 60)
            result.show(30, truncate=False)

    finally:
        spark.stop()
