import os
import sys

import pytest

os.environ.setdefault(
    "JAVA_HOME",
    r"C:\Program Files\Java\jdk-17.0.9",
)

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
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

    session.sparkContext.setLogLevel("WARN")

    yield session

    session.stop()