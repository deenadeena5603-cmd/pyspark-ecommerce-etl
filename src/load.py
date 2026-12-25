from pyspark.sql import DataFrame


def write_parquet(df: DataFrame, output_path: str) -> None:
    """Write a DataFrame to Parquet format (overwriting existing output)."""
    df.write.mode("overwrite").parquet(output_path)


def write_csv(df: DataFrame, output_path: str) -> None:
    """Write a single-file CSV with headers for easy inspection."""
    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(output_path)
    )
