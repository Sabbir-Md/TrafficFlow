
"""Compare Parquet, CSV, and JSON storage formats using Spark and HDFS."""

import json
import os
import time
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]

TAXI_DATA_PATH = (
    "file:///D:/Big Data/TrafficFlow/"
    "data/processed/silver/taxi_cleaned.parquet"
)

HDFS_OUTPUT_BASE = (
    "hdfs://localhost:9000/trafficflow/benchmarks/"
    "storage_formats/taxi_sample_10pct"
)

REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "benchmarks"
    / "storage_format_benchmark.json"
)

SAMPLE_FRACTION = 0.10
SAMPLE_SEED = 42

FORMATS = ("parquet", "csv", "json")


def create_spark_session():
    """Create a Spark session configured for the project's HDFS."""

    os.environ.setdefault(
        "JAVA_HOME",
        r"C:\Program Files\Java\jdk-17.0.9",
    )

    return (
        SparkSession.builder
        .appName("TrafficFlow-Storage-Format-Benchmark")
        .master("local[*]")
        .config(
            "spark.hadoop.fs.defaultFS",
            "hdfs://localhost:9000",
        )
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true",
        )
        .config(
            "spark.sql.jsonGenerator.ignoreNullFields",
            "false",
        )
        .getOrCreate()
    )


def get_hdfs_size_bytes(spark, path):
    """Return the total size of files in an HDFS directory."""

    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    hdfs_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hdfs_path.getFileSystem(hadoop_conf)

    return int(filesystem.getContentSummary(hdfs_path).getLength())


def write_dataset(df, file_format, output_path):
    """Write a DataFrame to HDFS and return elapsed seconds."""

    writer = df.write.mode("overwrite").format(file_format)

    if file_format == "csv":
        writer = writer.option("header", "true")

    if file_format == "json":
        writer = writer.option("ignoreNullFields", "false")

    start = time.perf_counter()
    writer.save(output_path)
    elapsed = time.perf_counter() - start

    return elapsed


def read_dataset(spark, file_format, input_path):
    """Read a benchmark dataset using its corresponding format."""

    reader = spark.read.format(file_format)

    if file_format == "csv":
        reader = (
            reader
            .option("header", "true")
            .option("inferSchema", "true")
        )

    elif file_format == "json":
        reader = reader.option("inferSchema", "true")

    return reader.load(input_path)


def benchmark_format(spark, df, file_format, expected_rows):
    """Benchmark one storage format."""

    output_path = f"{HDFS_OUTPUT_BASE}/{file_format}"

    print(f"\nBenchmarking {file_format.upper()}...")
    print(f"Output: {output_path}")

    write_seconds = write_dataset(
        df,
        file_format,
        output_path,
    )

    size_bytes = get_hdfs_size_bytes(
        spark,
        output_path,
    )

    start = time.perf_counter()

    read_df = read_dataset(
        spark,
        file_format,
        output_path,
    )

    actual_rows = read_df.count()

    read_seconds = time.perf_counter() - start

    if actual_rows != expected_rows:
        raise RuntimeError(
            f"{file_format} row-count mismatch: "
            f"expected {expected_rows}, got {actual_rows}"
        )

    result = {
        "format": file_format,
        "row_count": actual_rows,
        "size_bytes": size_bytes,
        "size_mb": round(size_bytes / (1024 * 1024), 3),
        "write_seconds": round(write_seconds, 3),
        "read_seconds": round(read_seconds, 3),
        "output_path": output_path,
    }

    print(
        f"Rows: {actual_rows:,} | "
        f"Size: {result['size_mb']} MB | "
        f"Write: {result['write_seconds']} s | "
        f"Read: {result['read_seconds']} s"
    )

    return result


def run_benchmark(spark):
    """Run the storage format comparison."""

    print("Loading cleaned Taxi dataset...")

    source_df = spark.read.parquet(TAXI_DATA_PATH)

    source_rows = source_df.count()

    print(f"Source rows: {source_rows:,}")

    print(
        f"\nCreating deterministic "
        f"{SAMPLE_FRACTION:.0%} sample..."
    )

    sample_df = (
        source_df
        .sample(
            withReplacement=False,
            fraction=SAMPLE_FRACTION,
            seed=SAMPLE_SEED,
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    try:
        sample_rows = sample_df.count()

        if sample_rows == 0:
            raise RuntimeError("Benchmark sample is empty.")

        print(f"Sample rows: {sample_rows:,}")

        results = []

        for file_format in FORMATS:
            result = benchmark_format(
                spark,
                sample_df,
                file_format,
                sample_rows,
            )
            results.append(result)

        report = {
            "benchmark": "TrafficFlow storage format comparison",
            "source_dataset": "taxi_cleaned.parquet",
            "source_rows": source_rows,
            "sample_fraction": SAMPLE_FRACTION,
            "sample_seed": SAMPLE_SEED,
            "sample_rows": sample_rows,
            "formats": results,
            "notes": [
                "All formats use the same deterministic sample.",
                "All benchmark outputs are stored in HDFS.",
                "Existing Gold and Silver products are not modified.",
                "CSV and JSON read measurements include schema inference.",
                "Results are specific to this local Spark and HDFS setup.",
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

        print("\n" + "=" * 65)
        print("STORAGE FORMAT BENCHMARK SUMMARY")
        print("=" * 65)

        for result in results:
            print(
                f"{result['format'].upper():<10} "
                f"{result['size_mb']:>10.3f} MB | "
                f"Write: {result['write_seconds']:>8.3f} s | "
                f"Read: {result['read_seconds']:>8.3f} s"
            )

        print(f"\nReport saved to: {REPORT_PATH}")
        print("\nStorage format benchmark PASSED.")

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
