from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_orders(orders_df: DataFrame) -> DataFrame:
    """Deduplicate orders, drop cancelled/invalid rows, and compute total_amount."""
    return (
        orders_df
        .dropDuplicates(["order_id"])
        .filter(F.col("status") == "completed")
        .filter(
            F.col("quantity").isNotNull()
            & (F.col("quantity") > 0)
            & F.col("unit_price").isNotNull()
            & (F.col("unit_price") > 0)
        )
        .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )


def build_customer_summary(orders_df: DataFrame, customers_df: DataFrame) -> DataFrame:
    """Join cleaned orders with customers and aggregate revenue metrics per customer."""
    return (
        orders_df
        .join(customers_df, on="customer_id", how="inner")
        .groupBy("customer_id", "name", "city", "segment")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_items"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy(F.col("total_revenue").desc())
    )


def build_category_summary(orders_df: DataFrame) -> DataFrame:
    """Aggregate order count and revenue by product category."""
    return (
        orders_df
        .groupBy("category")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_items"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy(F.col("total_revenue").desc())
    )
