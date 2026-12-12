
"""Compare unpartitioned and partitioned Parquet storage in HDFS."""

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


PROJECT_ROOT = Path(__file__).resolve().parents[2]

TAXI_CLEANED_PATH = (
    "file:///D:/Big Data/TrafficFlow/"
    "data/processed/silver/taxi_cleaned.parquet"
)

HDFS_OUTPUT_BASE = (
    "hdfs://localhost:9000/trafficflow/benchmarks/"
    "partitioning/taxi_sample_10pct"
)

REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "benchmarks"
    / "partition_benchmark.json"
)

SAMPLE_FRACTION = 0.10
SAMPLE_SEED = 42
TARGET_HOUR = 17


def create_spark_session():
    """Create a Spark session configured for HDFS."""

    os.environ.setdefault(
        "JAVA_HOME",
        r"C:\Program Files\Java\jdk-17.0.9",
    )

    return (
        SparkSession.builder
        .appName("TrafficFlow-Partition-Benchmark")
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


def get_hdfs_size_bytes(spark, path):
    """Return the total file size of an HDFS directory."""

    jvm = spark.sparkContext._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

    hdfs_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hdfs_path.getFileSystem(hadoop_conf)

    return filesystem.getContentSummary(hdfs_path).getLength()


def measure_query(dataframe, filter_hour=None):
    """Measure a full scan or a single-hour filtered query."""

    query_df = dataframe

    if filter_hour is not None:
        query_df = query_df.filter(
            F.col("pickup_hour") == filter_hour
        )

    start = time.perf_counter()
    row_count = query_df.count()
    elapsed = time.perf_counter() - start

    return row_count, round(elapsed, 3)


def has_partition_pruning(dataframe, filter_hour):
    """Check whether Spark's physical plan includes partition filters."""

    filtered_df = dataframe.filter(
        F.col("pickup_hour") == filter_hour
    )

    plan = (
        filtered_df
        ._jdf
        .queryExecution()
        .executedPlan()
        .toString()
    )

    # Spark reports partition pruning in the FileScan node.
    return (
        "PartitionFilters:" in plan
        and "PartitionFilters: []" not in plan
    )


def benchmark_layout(
    spark,
    name,
    output_path,
    partitioned,
    expected_rows,
):
    """Write, read, and benchmark one Parquet layout."""

    print(f"\nBenchmarking: {name}")

    # Recreate the dataset from the same cached sample.
    source_df = spark.read.parquet(
        f"{HDFS_OUTPUT_BASE}/sample_source"
    )

    start = time.perf_counter()

    writer = source_df.write.mode("overwrite")

    if partitioned:
        writer.partitionBy("pickup_hour").parquet(output_path)
    else:
        writer.parquet(output_path)

    write_seconds = round(
        time.perf_counter() - start,
        3,
    )

    size_bytes = get_hdfs_size_bytes(spark, output_path)

    # Read the written Parquet dataset.
    read_df = spark.read.parquet(output_path)

    # Verify the complete dataset.
    full_scan_rows, full_scan_seconds = measure_query(read_df)

    # Verify and measure a query for one pickup hour.
    filtered_rows, filtered_seconds = measure_query(
        read_df,
        TARGET_HOUR,
    )

    pruning_detected = has_partition_pruning(
        read_df,
        TARGET_HOUR,
    )

    if full_scan_rows != expected_rows:
        raise AssertionError(
            f"{name}: expected {expected_rows} rows, "
            f"received {full_scan_rows}"
        )

    if filtered_rows <= 0:
        raise AssertionError(
            f"{name}: no records found for pickup hour {TARGET_HOUR}"
        )

    result = {
        "layout": name,
        "partition_column": "pickup_hour" if partitioned else None,
        "row_count": full_scan_rows,
        "size_bytes": size_bytes,
        "size_mb": round(size_bytes / (1024 * 1024), 3),
        "write_seconds": write_seconds,
        "full_scan_seconds": full_scan_seconds,
        "filtered_query": {
            "pickup_hour": TARGET_HOUR,
            "row_count": filtered_rows,
            "query_seconds": filtered_seconds,
        },
        "partition_pruning_detected": pruning_detected,
        "output_path": output_path,
    }

    print(f"Rows: {full_scan_rows:,}")
    print(f"Size: {result['size_mb']} MB")
    print(f"Write time: {write_seconds} seconds")
    print(f"Full scan: {full_scan_seconds} seconds")
    print(
        f"Hour {TARGET_HOUR} query: "
        f"{filtered_rows:,} rows in {filtered_seconds} seconds"
    )
    print(f"Partition pruning detected: {pruning_detected}")

    return result


def run_benchmark(spark):
    """Run both layouts using one deterministic sample."""

    print("Loading cleaned Taxi dataset...")

    taxi_df = spark.read.parquet(TAXI_CLEANED_PATH)

    source_rows = taxi_df.count()

    print(f"Source rows: {source_rows:,}")

    required_columns = {
        "tpep_pickup_datetime",
    }

    missing = required_columns - set(taxi_df.columns)

    if missing:
        raise ValueError(
            f"Missing required Taxi columns: {sorted(missing)}"
        )

    # Generate a deterministic sample and derive the partition column.
    sample_df = (
        taxi_df
        .sample(
            withReplacement=False,
            fraction=SAMPLE_FRACTION,
            seed=SAMPLE_SEED,
        )
        .withColumn(
            "pickup_hour",
            F.hour(F.col("tpep_pickup_datetime")),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    try:
        sample_rows = sample_df.count()

        if sample_rows == 0:
            raise ValueError("The Taxi sample is empty.")

        print(f"Sample rows: {sample_rows:,}")

        # Persist the sample in HDFS so both layouts use exactly
        # the same rows and partition column.
        sample_source_path = f"{HDFS_OUTPUT_BASE}/sample_source"

        (
            sample_df.write
            .mode("overwrite")
            .parquet(sample_source_path)
        )

        sample_df.unpersist()

        layouts = [
            {
                "name": "unpartitioned",
                "path": f"{HDFS_OUTPUT_BASE}/unpartitioned",
                "partitioned": False,
            },
            {
                "name": "partitioned_by_pickup_hour",
                "path": f"{HDFS_OUTPUT_BASE}/partitioned_by_pickup_hour",
                "partitioned": True,
            },
        ]

        results = []

        for layout in layouts:
            result = benchmark_layout(
                spark=spark,
                name=layout["name"],
                output_path=layout["path"],
                partitioned=layout["partitioned"],
                expected_rows=sample_rows,
            )
            results.append(result)

        # Both layouts must return the same number of records
        # for the selected hour.
        unpartitioned_filtered = (
            results[0]["filtered_query"]["row_count"]
        )
        partitioned_filtered = (
            results[1]["filtered_query"]["row_count"]
        )

        if unpartitioned_filtered != partitioned_filtered:
            raise AssertionError(
                "Filtered query row counts differ between layouts."
            )

        if not results[1]["partition_pruning_detected"]:
            raise AssertionError(
                "Spark did not report partition pruning "
                "for the partitioned dataset."
            )

        report = {
            "benchmark": "TrafficFlow Parquet partitioning comparison",
            "source_dataset": "taxi_cleaned.parquet",
            "source_rows": source_rows,
            "sample_fraction": SAMPLE_FRACTION,
            "sample_seed": SAMPLE_SEED,
            "sample_rows": sample_rows,
            "partition_column": "pickup_hour",
            "filtered_query_hour": TARGET_HOUR,
            "layouts": results,
            "notes": [
                "Both layouts use the same deterministic sample.",
                "Both datasets are stored in HDFS.",
                "Existing Silver and Gold products are not modified.",
                "The filtered query selects one pickup hour.",
                "Partition pruning is checked in Spark's physical plan.",
                "Results are specific to this local Spark and HDFS setup.",
                "Each measurement is based on one benchmark run.",
            ],
        }

        REPORT_PATH.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        REPORT_PATH.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8",
        )

        print("\nPartition benchmark completed successfully.")
        print(f"Report saved to: {REPORT_PATH}")

        return report

    finally:
        sample_df.unpersist()


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_benchmark(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
