
import logging
import os
import platform
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(
    os.getenv(
        "DATAPULSE_PROJECT_ROOT",
        str(Path(__file__).resolve().parents[3]),
    )
)

LAKE_DIR = PROJECT_ROOT / "data" / "lake"

BRONZE_DIR = LAKE_DIR / "bronze"
SILVER_DIR = LAKE_DIR / "silver"
QUARANTINE_DIR = LAKE_DIR / "quarantine"

HADOOP_HOME = os.getenv(
    "HADOOP_HOME",
    r"D:\hadoop-3.4.1\hadoop-3.4.1",
)

APP_NAME = "DataPulse-Silver-Pipeline"

CHUNK_SIZE = 50_000


# ============================================================
# 2. LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger("datapulse.silver")


# ============================================================
# 3. OLIST TABLE CONFIGURATION
# ============================================================

TABLE_KEYS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "geolocation": [],
    "product_category_translation": [
        "product_category_name"
    ],
}


# ============================================================
# 4. NUMERIC COLUMN CONFIGURATION
# ============================================================

NUMERIC_COLUMNS = {
    "customers": [
        "customer_zip_code_prefix",
    ],

    "orders": [],

    "order_items": [
        "order_item_id",
        "price",
        "freight_value",
    ],

    "order_payments": [
        "payment_sequential",
        "payment_installments",
        "payment_value",
    ],

    "order_reviews": [
        "review_score",
    ],

    "products": [
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ],

    "sellers": [
        "seller_zip_code_prefix",
    ],

    "geolocation": [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
    ],

    "product_category_translation": [],
}


# ============================================================
# 5. DATETIME COLUMN CONFIGURATION
# ============================================================

DATETIME_COLUMNS = {
    "customers": [],

    "orders": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],

    "order_items": [
        "shipping_limit_date",
    ],

    "order_payments": [],

    "order_reviews": [
        "review_creation_date",
        "review_answer_timestamp",
    ],

    "products": [],

    "sellers": [],

    "geolocation": [],

    "product_category_translation": [],
}


# ============================================================
# 6. SPARK SESSION
# ============================================================

def create_spark_session():

    logger.info("Creating Spark session")

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .config(
            "spark.sql.shuffle.partitions",
            "8",
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC",
        )
        .config(
            "spark.driver.memory",
            "2g",
        )
        .config(
            "spark.sql.execution.arrow.pyspark.enabled",
            "true",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "Spark version: %s",
        spark.version,
    )

    return spark


# ============================================================
# 7. WINDOWS HADOOP VALIDATION
# ============================================================

def validate_hadoop_environment():

    if platform.system() == "Windows":

        winutils_path = (
            Path(HADOOP_HOME)
            / "bin"
            / "winutils.exe"
        )

        if not winutils_path.exists():

            raise FileNotFoundError(
                f"winutils.exe not found: {winutils_path}"
            )

        logger.info(
            "Windows Hadoop binary validated"
        )

    else:

        logger.info(
            "Linux environment detected. "
            "Skipping Windows winutils.exe validation."
        )


# ============================================================
# 8. DIRECTORY SETUP
# ============================================================

def create_directories():

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    QUARANTINE_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    logger.info("Silver directories ready")


# ============================================================
# 9. BRONZE SOURCE RESOLUTION
# ============================================================

def get_bronze_path(table_name):

    table_directory = BRONZE_DIR / table_name

    candidates = [
        table_directory / "data.parquet",
        table_directory,
    ]

    for candidate in candidates:

        if candidate.exists():

            return candidate

    raise FileNotFoundError(
        f"Bronze data not found for table: {table_name}. "
        f"Checked: {candidates}"
    )


# ============================================================
# 10. READ BRONZE DATA
# ============================================================

def read_bronze_table(spark, table_name):

    source_path = get_bronze_path(table_name)

    logger.info(
        "Reading Bronze table: %s",
        table_name,
    )

    logger.info(
        "Source path: %s",
        source_path,
    )

    df = spark.read.parquet(
        str(source_path)
    )

    original_count = df.count()

    logger.info(
        "%s Bronze records: %s",
        table_name,
        original_count,
    )

    return df, original_count


# ============================================================
# 11. CLEAN STRING COLUMNS
# ============================================================

def clean_string_columns(df):

    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            column_name = field.name

            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None),
                ).otherwise(
                    F.trim(F.col(column_name))
                ),
            )

    return df


# ============================================================
# 12. CLEAN NUMERIC COLUMNS
# ============================================================

def clean_numeric_columns(
    df,
    table_name,
):

    columns = NUMERIC_COLUMNS.get(
        table_name,
        [],
    )

    for column_name in columns:

        if column_name in df.columns:

            df = df.withColumn(
                column_name,
                F.col(column_name).cast("double"),
            )

    return df


# ============================================================
# 13. CLEAN DATETIME COLUMNS
# ============================================================

def clean_datetime_columns(
    df,
    table_name,
):

    columns = DATETIME_COLUMNS.get(
        table_name,
        [],
    )

    for column_name in columns:

        if column_name in df.columns:

            df = df.withColumn(
                column_name,
                F.to_timestamp(
                    F.col(column_name)
                ),
            )

    return df


# ============================================================
# 14. BUSINESS KEY VALIDATION
# ============================================================

def split_valid_and_invalid_rows(
    df,
    table_name,
):

    key_columns = TABLE_KEYS.get(
        table_name,
        [],
    )

    if not key_columns:

        logger.info(
            "%s has no configured business key. "
            "Using exact duplicate removal.",
            table_name,
        )

        valid_df = df.dropDuplicates()

        invalid_df = df.limit(0)

        return valid_df, invalid_df

    missing_columns = [
        column_name
        for column_name in key_columns
        if column_name not in df.columns
    ]

    if missing_columns:

        raise ValueError(
            f"Missing business key columns in "
            f"{table_name}: {missing_columns}"
        )

    invalid_condition = None

    for column_name in key_columns:

        condition = (
            F.col(column_name).isNull()
        )

        if invalid_condition is None:

            invalid_condition = condition

        else:

            invalid_condition = (
                invalid_condition | condition
            )

    invalid_df = (
        df.filter(invalid_condition)
        .withColumn(
            "quarantine_reason",
            F.lit("MISSING_BUSINESS_KEY"),
        )
        .withColumn(
            "quarantined_at",
            F.current_timestamp(),
        )
    )

    valid_df = df.filter(
        ~invalid_condition
    )

    return valid_df, invalid_df


# ============================================================
# 15. REMOVE DUPLICATES
# ============================================================

def remove_duplicates(
    df,
    table_name,
):

    key_columns = TABLE_KEYS.get(
        table_name,
        [],
    )

    before_count = df.count()

    if key_columns:

        df = df.dropDuplicates(
            key_columns
        )

    else:

        df = df.dropDuplicates()

    after_count = df.count()

    duplicates_removed = (
        before_count - after_count
    )

    logger.info(
        "%s duplicates removed: %s",
        table_name,
        duplicates_removed,
    )

    return df, duplicates_removed


# ============================================================
# 16. ADD SILVER METADATA
# ============================================================

def add_silver_metadata(
    df,
    table_name,
):

    df = (
        df
        .withColumn(
            "silver_processed_at",
            F.current_timestamp(),
        )
        .withColumn(
            "source_table",
            F.lit(table_name),
        )
    )

    return df


# ============================================================
# 17. WRITE SILVER DATA
# ============================================================

def write_silver_table(
    df,
    table_name,
):

    output_path = (
        SILVER_DIR / table_name / "data.parquet"
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logger.info(
        "Writing Silver table: %s",
        table_name,
    )

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    logger.info(
        "Silver output written: %s",
        output_path,
    )

# ============================================================
# 18. WRITE QUARANTINE DATA
# ============================================================

def write_quarantine_table(
    df,
    table_name,
    invalid_count,
):

    output_path = (
        QUARANTINE_DIR / table_name
    )

    if invalid_count == 0:

        if output_path.exists():

            shutil.rmtree(output_path)

        logger.info(
            "%s has no quarantined records",
            table_name,
        )

        return

    logger.warning(
        "%s quarantined records: %s",
        table_name,
        invalid_count,
    )

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )


# ============================================================
# 19. PROCESS INDIVIDUAL TABLE
# ============================================================

def process_table(
    spark,
    table_name,
):

    logger.info("=" * 60)

    logger.info(
        "Processing Silver table: %s",
        table_name,
    )

    # Read Bronze
    df, original_count = read_bronze_table(
        spark,
        table_name,
    )

    # Clean strings
    df = clean_string_columns(df)

    # Clean numeric fields
    df = clean_numeric_columns(
        df,
        table_name,
    )

    # Clean datetime fields
    df = clean_datetime_columns(
        df,
        table_name,
    )

    # Validate business keys
    valid_df, invalid_df = split_valid_and_invalid_rows(
        df,
        table_name,
    )

    invalid_count = invalid_df.count()

    # Remove duplicates
    valid_df, duplicates_removed = remove_duplicates(
        valid_df,
        table_name,
    )

    # Add metadata
    valid_df = add_silver_metadata(
        valid_df,
        table_name,
    )

    # Count final records
    final_count = valid_df.count()

    # Write Silver output
    write_silver_table(
        valid_df,
        table_name,
    )

    # Write quarantine output
    write_quarantine_table(
        invalid_df,
        table_name,
        invalid_count,
    )

    result = {
        "table": table_name,
        "original_rows": original_count,
        "invalid_rows": invalid_count,
        "duplicates_removed": duplicates_removed,
        "silver_rows": final_count,
    }

    logger.info(
        "Completed table: %s",
        table_name,
    )

    logger.info(
        "Original rows: %s",
        original_count,
    )

    logger.info(
        "Invalid rows: %s",
        invalid_count,
    )

    logger.info(
        "Duplicates removed: %s",
        duplicates_removed,
    )

    logger.info(
        "Silver rows: %s",
        final_count,
    )

    return result


# ============================================================
# 20. SILVER PIPELINE SUMMARY
# ============================================================

def print_pipeline_summary(results):

    logger.info("=" * 60)

    logger.info(
        "DATAPULSE SILVER PIPELINE SUMMARY"
    )

    total_original = sum(
        result["original_rows"]
        for result in results
    )

    total_invalid = sum(
        result["invalid_rows"]
        for result in results
    )

    total_duplicates = sum(
        result["duplicates_removed"]
        for result in results
    )

    total_silver = sum(
        result["silver_rows"]
        for result in results
    )

    for result in results:

        logger.info(
            "%s | Bronze: %s | Invalid: %s | "
            "Duplicates: %s | Silver: %s",

            result["table"],
            result["original_rows"],
            result["invalid_rows"],
            result["duplicates_removed"],
            result["silver_rows"],
        )

    logger.info("-" * 60)

    logger.info(
        "Total Bronze rows: %s",
        total_original,
    )

    logger.info(
        "Total invalid rows: %s",
        total_invalid,
    )

    logger.info(
        "Total duplicates removed: %s",
        total_duplicates,
    )

    logger.info(
        "Total Silver rows: %s",
        total_silver,
    )

    logger.info("=" * 60)


# ============================================================
# 21. MAIN PIPELINE
# ============================================================

def main():

    logger.info(
        "Starting DataPulse Silver Spark pipeline"
    )

    validate_hadoop_environment()

    create_directories()

    spark = create_spark_session()

    results = []

    try:

        for table_name in TABLE_KEYS:

            result = process_table(
                spark,
                table_name,
            )

            results.append(result)

        print_pipeline_summary(results)

        logger.info(
            "DataPulse Silver Spark pipeline completed successfully"
        )

    except Exception:

        logger.exception(
            "Silver Spark pipeline failed"
        )

        raise

    finally:

        spark.stop()

        logger.info(
            "Spark session stopped"
        )


# ============================================================
# 22. ENTRY POINT
# ============================================================

if __name__ == "__main__":

    main()
