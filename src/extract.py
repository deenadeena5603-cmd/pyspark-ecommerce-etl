from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("name", StringType(), nullable=False),
    StructField("city", StringType(), nullable=True),
    StructField("segment", StringType(), nullable=True),
])

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("product", StringType(), nullable=False),
    StructField("category", StringType(), nullable=False),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("order_date", StringType(), nullable=True),
    StructField("status", StringType(), nullable=False),
])


def read_customers(spark: SparkSession, path: str) -> DataFrame:
    """Read raw customers CSV using an explicit schema."""
    return (
        spark.read
        .option("header", "true")
        .schema(CUSTOMERS_SCHEMA)
        .csv(path)
    )


def read_orders(spark: SparkSession, path: str) -> DataFrame:
    """Read raw orders CSV using an explicit schema."""
    return (
        spark.read
        .option("header", "true")
        .schema(ORDERS_SCHEMA)
        .csv(path)
    )
