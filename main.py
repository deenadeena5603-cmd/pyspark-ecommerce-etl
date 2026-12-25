import argparse
from pathlib import Path

from src.extract import read_customers, read_orders
from src.load import write_csv, write_parquet
from src.spark_session import get_spark_session
from src.transform import (
    build_category_summary,
    build_customer_summary,
    clean_orders,
)


def run_pipeline(keep_ui: bool = False) -> None:
    """Run the end-to-end E-Commerce Sales PySpark ETL pipeline."""
    base_dir = Path(__file__).resolve().parent
    raw_dir = base_dir / "data" / "raw"
    processed_dir = base_dir / "data" / "processed"

    spark = get_spark_session()
    try:
        ui_url = spark.sparkContext.uiWebUrl
        if ui_url:
            print(f"Spark Web UI running at: {ui_url}")

        print("=== 1. EXTRACT: Reading raw CSV files ===")
        customers_df = read_customers(spark, str(raw_dir / "customers.csv"))
        orders_df = read_orders(spark, str(raw_dir / "orders.csv"))
        print(f"Raw customers: {customers_df.count()} | Raw orders: {orders_df.count()}")

        print("\n=== 2. TRANSFORM: Cleaning orders & building summaries ===")
        cleaned_orders_df = clean_orders(orders_df)
        print(f"Cleaned orders: {cleaned_orders_df.count()}")
        cleaned_orders_df.show(truncate=False)

        customer_summary_df = build_customer_summary(cleaned_orders_df, customers_df)
        print("Customer Revenue Summary:")
        customer_summary_df.show(truncate=False)

        category_summary_df = build_category_summary(cleaned_orders_df)
        print("Category Revenue Summary:")
        category_summary_df.show(truncate=False)

        print("\n=== 3. LOAD: Writing outputs to data/processed/ ===")
        write_parquet(cleaned_orders_df, str(processed_dir / "cleaned_orders_parquet"))
        write_parquet(customer_summary_df, str(processed_dir / "customer_summary_parquet"))
        write_csv(customer_summary_df, str(processed_dir / "customer_summary_csv"))
        write_csv(category_summary_df, str(processed_dir / "category_summary_csv"))
        print("Pipeline completed successfully!")

        if keep_ui:
            print(f"\nSpark Dashboard is live at: {ui_url or 'http://localhost:4040'}")
            input("Press Enter to stop Spark and close the dashboard...")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the E-Commerce Sales PySpark ETL pipeline.")
    parser.add_argument(
        "--keep-ui",
        action="store_true",
        help="Keep the Spark Web UI alive after the pipeline finishes until Enter is pressed.",
    )
    args = parser.parse_args()
    run_pipeline(keep_ui=args.keep_ui)
