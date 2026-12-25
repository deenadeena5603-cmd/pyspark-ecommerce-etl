import os
import sys

import pytest
from pyspark.sql import SparkSession

from src.extract import CUSTOMERS_SCHEMA, ORDERS_SCHEMA
from src.transform import (
    build_category_summary,
    build_customer_summary,
    clean_orders,
)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Provide a shared local SparkSession for unit tests."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    session = (
        SparkSession.builder
        .appName("PySparkETLTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_clean_orders_filters_and_deduplicates(spark: SparkSession) -> None:
    """Verify cancelled, null-quantity, and duplicate orders are removed."""
    rows = [
        ("O1", "C1", "Mouse", "Electronics", 2, 500.0, "2026-12-01", "completed"),
        ("O1", "C1", "Mouse", "Electronics", 2, 500.0, "2026-12-01", "completed"),
        ("O2", "C1", "Chair", "Furniture", 1, 2000.0, "2026-12-02", "cancelled"),
        ("O3", "C2", "Lamp", "Furniture", None, 900.0, "2026-12-03", "completed"),
    ]
    df = spark.createDataFrame(rows, schema=ORDERS_SCHEMA)
    cleaned = clean_orders(df).collect()

    assert len(cleaned) == 1
    assert cleaned[0]["order_id"] == "O1"
    assert cleaned[0]["total_amount"] == 1000.0


def test_build_customer_and_category_summaries(spark: SparkSession) -> None:
    """Verify customer join and category revenue aggregations."""
    customers = spark.createDataFrame(
        [("C1", "Aarav", "Bengaluru", "Consumer")],
        schema=CUSTOMERS_SCHEMA,
    )
    orders = clean_orders(
        spark.createDataFrame(
            [
                ("O1", "C1", "Mouse", "Electronics", 2, 500.0, "2026-12-01", "completed"),
                ("O2", "C1", "Hub", "Electronics", 1, 1500.0, "2026-12-02", "completed"),
            ],
            schema=ORDERS_SCHEMA,
        )
    )

    cust_summary = build_customer_summary(orders, customers).collect()
    assert len(cust_summary) == 1
    assert cust_summary[0]["total_orders"] == 2
    assert cust_summary[0]["total_items"] == 3
    assert cust_summary[0]["total_revenue"] == 2500.0

    cat_summary = build_category_summary(orders).collect()
    assert len(cat_summary) == 1
    assert cat_summary[0]["category"] == "Electronics"
    assert cat_summary[0]["total_revenue"] == 2500.0
