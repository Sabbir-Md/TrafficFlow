
"""Distributed NYC Taxi analytics using PySpark DataFrames."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


TAXI_CLEANED_PATH = (
    "file:///D:/Big Data/TrafficFlow/"
    "data/processed/silver/taxi_cleaned.parquet"
)

REQUIRED_COLUMNS = {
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
}


def load_taxi_data(
    spark: SparkSession,
    path: str = TAXI_CLEANED_PATH,
) -> DataFrame:
    """Load and validate the cleaned NYC Taxi dataset."""

    df = spark.read.parquet(path)

    missing = REQUIRED_COLUMNS.difference(df.columns)

    if missing:
        raise ValueError(
            f"Taxi dataset is missing required columns: "
            f"{sorted(missing)}"
        )

    if df.limit(1).count() == 0:
        raise ValueError("Taxi dataset is empty.")

    return df


def taxi_by_pickup_hour(df: DataFrame) -> DataFrame:
    """Analyze taxi demand and trip metrics by pickup hour."""

    return (
        df.withColumn(
            "pickup_hour",
            F.hour("tpep_pickup_datetime"),
        )
        .groupBy("pickup_hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(
                F.avg("trip_duration_minutes"), 2
            ).alias("average_duration_minutes"),
            F.round(
                F.avg("trip_distance"), 2
            ).alias("average_distance"),
            F.round(
                F.avg("fare_amount"), 2
            ).alias("average_fare"),
            F.round(
                F.avg("total_amount"), 2
            ).alias("average_total_amount"),
        )
        .orderBy("pickup_hour")
    )


def taxi_by_payment_type(df: DataFrame) -> DataFrame:
    """Summarize trips and payment amounts by payment type."""

    return (
        df.groupBy("payment_type")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(
                F.avg("fare_amount"), 2
            ).alias("average_fare"),
            F.round(
                F.avg("tip_amount"), 2
            ).alias("average_tip"),
            F.round(
                F.avg("total_amount"), 2
            ).alias("average_total_amount"),
        )
        .orderBy(F.desc("trip_count"))
    )


def taxi_by_pickup_location(df: DataFrame) -> DataFrame:
    """Identify the busiest taxi pickup locations."""

    return (
        df.groupBy("PULocationID")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(
                F.avg("trip_distance"), 2
            ).alias("average_distance"),
            F.round(
                F.avg("total_amount"), 2
            ).alias("average_total_amount"),
        )
        .orderBy(F.desc("trip_count"))
        .limit(20)
    )


def taxi_by_distance_band(df: DataFrame) -> DataFrame:
    """Analyze taxi trips across distance categories."""

    distance_band = (
        F.when(F.col("trip_distance") < 1, "Under 1 mile")
        .when(F.col("trip_distance") < 3, "1-3 miles")
        .when(F.col("trip_distance") < 5, "3-5 miles")
        .when(F.col("trip_distance") < 10, "5-10 miles")
        .otherwise("10+ miles")
    )

    return (
        df.withColumn("distance_band", distance_band)
        .groupBy("distance_band")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(
                F.avg("trip_duration_minutes"), 2
            ).alias("average_duration_minutes"),
            F.round(
                F.avg("fare_amount"), 2
            ).alias("average_fare"),
            F.round(
                F.avg("total_amount"), 2
            ).alias("average_total_amount"),
        )
        .orderBy("distance_band")
    )


def run_taxi_analytics(
    spark: SparkSession,
    path: str = TAXI_CLEANED_PATH,
) -> dict[str, DataFrame]:
    """Load taxi data and execute all analytical queries."""

    df = load_taxi_data(spark, path)

    return {
        "taxi_by_pickup_hour": taxi_by_pickup_hour(df),
        "taxi_by_payment_type": taxi_by_payment_type(df),
        "taxi_by_pickup_location": taxi_by_pickup_location(df),
        "taxi_by_distance_band": taxi_by_distance_band(df),
    }


if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("TrafficFlow-Distributed-Taxi-Analytics")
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
        results = run_taxi_analytics(spark)

        for name, result in results.items():
            print(f"\n{name}")
            print("=" * 70)
            result.show(30, truncate=False)

    finally:
        spark.stop()
