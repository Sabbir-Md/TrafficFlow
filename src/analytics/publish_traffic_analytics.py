
"""Publish Spark traffic analytics results to HDFS."""

from pyspark.sql import SparkSession

from src.analytics.traffic_queries import run_traffic_analytics


HDFS_OUTPUT_BASE = (
    "hdfs://localhost:9000/trafficflow/analytics/spark"
)


def publish_traffic_analytics(
    spark: SparkSession,
    output_base_path: str = HDFS_OUTPUT_BASE,
) -> dict[str, str]:
    """Generate traffic analytics and publish each result to HDFS."""

    results = run_traffic_analytics(spark)

    published_paths = {}

    for name, df in results.items():
        product_name = f"{name}_v1"
        output_path = f"{output_base_path}/{product_name}"

        (
            df.write
            .mode("overwrite")
            .parquet(output_path)
        )

        published_paths[product_name] = output_path

        print(
            f"Published {product_name}: "
            f"{df.count()} rows -> {output_path}"
        )

    return published_paths


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficFlow-Publish-Traffic-Analytics")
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
        published = publish_traffic_analytics(spark)

        print("\nAll analytical datasets published successfully.")

        for name, path in published.items():
            print(f"{name}: {path}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
