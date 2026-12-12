
import os

from pyspark.sql import SparkSession


def main():
    os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk-17.0.9"

    spark = (
        SparkSession.builder
        .appName("TrafficFlow-Spark-HDFS-Connection-Test")
        .master("local[*]")
        .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.hadoop.dfs.datanode.hostname", "datanode")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        hdfs_path = (
            "hdfs://localhost:9000/trafficflow/products/gold/"
            "traffic_hourly_v1.parquet"
        )

        print("\nReading:", hdfs_path)

        df = spark.read.parquet(hdfs_path)

        print("\nSchema:")
        df.printSchema()

        print("\nRow count:", df.count())

        print("\nSample records:")
        df.show(5, truncate=False)

        print("\nSpark-HDFS connection test PASSED.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
