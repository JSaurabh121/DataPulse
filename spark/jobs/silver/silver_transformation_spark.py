
from pathlib import Path
import shutil
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    TimestampType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_DIR = PROJECT_ROOT / "data" / "lake" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver_spark"
QUARANTINE_DIR = PROJECT_ROOT / "data" / "lake" / "quarantine_spark"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

TABLE_KEYS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "product_category_name_translation": ["product_category_name"],
}

INTEGER_COLUMNS = {
    "order_items": ["order_item_id"],
    "order_payments": ["payment_sequential", "payment_installments"],
    "order_reviews": ["review_score"],
    "products": [
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ],
}

DOUBLE_COLUMNS = {
    "order_items": ["price", "freight_value"],
    "order_payments": ["payment_value"],
    "geolocation": [
        "geolocation_lat",
        "geolocation_lng",
    ],
}

TIMESTAMP_COLUMNS = {
    "orders": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],
    "order_items": ["shipping_limit_date"],
    "order_reviews": [
        "review_creation_date",
        "review_answer_timestamp",
    ],
}


def create_spark_session():
    return (
        SparkSession.builder
        .appName("DataPulse-Silver-Transformation")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def clean_strings(df):
    for column, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                column,
                F.when(
                    F.trim(F.col(column)) == "",
                    F.lit(None),
                ).otherwise(F.trim(F.col(column)))
            )
    return df


def cast_columns(df, table_name):
    for column in INTEGER_COLUMNS.get(table_name, []):
        if column in df.columns:
            df = df.withColumn(
                column,
                F.col(column).cast(IntegerType())
            )

    for column in DOUBLE_COLUMNS.get(table_name, []):
        if column in df.columns:
            df = df.withColumn(
                column,
                F.col(column).cast(DoubleType())
            )

    for column in TIMESTAMP_COLUMNS.get(table_name, []):
        if column in df.columns:
            df = df.withColumn(
                column,
                F.to_timestamp(F.col(column))
            )

    return df


def process_table(spark, table_name):
    source_path = BRONZE_DIR / table_name / "data.parquet"

    if not source_path.exists():
        raise FileNotFoundError(
            f"Bronze dataset not found: {source_path}"
        )

    logging.info("Processing table: %s", table_name)

    df = spark.read.parquet(str(source_path))

    source_count = df.count()

    df = clean_strings(df)
    df = cast_columns(df, table_name)

    keys = TABLE_KEYS.get(table_name, [])

    if keys:
        valid_condition = None

        for key in keys:
            condition = F.col(key).isNotNull()
            valid_condition = (
                condition if valid_condition is None
                else valid_condition & condition
            )

        valid_df = df.filter(valid_condition)
        invalid_df = df.filter(~valid_condition)

        invalid_count = invalid_df.count()

        quarantine_path = QUARANTINE_DIR / table_name

        if invalid_count > 0:
            invalid_df.write.mode("overwrite").parquet(
                str(quarantine_path)
            )

        df = valid_df.dropDuplicates(keys)

    else:
        invalid_count = 0

    output_count = df.count()

    output_path = SILVER_DIR / table_name

    df.write.mode("overwrite").parquet(
        str(output_path)
    )

    logging.info(
        "%s | source=%s | output=%s | quarantined=%s",
        table_name,
        source_count,
        output_count,
        invalid_count,
    )

    return {
        "table": table_name,
        "source_rows": source_count,
        "silver_rows": output_count,
        "quarantined_rows": invalid_count,
    }


def main():
    SILVER_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session()

    results = []

    tables = [
        "customers",
        "orders",
        "order_items",
        "order_payments",
        "order_reviews",
        "products",
        "sellers",
        "geolocation",
        "product_category_name_translation",
    ]

    try:
        for table in tables:
            results.append(process_table(spark, table))

        print("\n========== DATAPULSE SPARK SILVER SUMMARY ==========")

        for result in results:
            print(result)

        print("\nTotal Silver rows:", sum(
            r["silver_rows"] for r in results
        ))

        print("====================================================")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
