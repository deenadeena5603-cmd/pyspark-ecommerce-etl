import os
import sys

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "EcommerceSalesETL") -> SparkSession:
    """Create or reuse a local SparkSession configured for beginner/local development."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
