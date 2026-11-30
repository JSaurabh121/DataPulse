
import os
import logging
from pathlib import Path

# ============================================================
# 1. WINDOWS HADOOP CONFIGURATION
# IMPORTANT: Must execute before importing PySpark
# ============================================================

HADOOP_HOME = r"D:\hadoop-3.4.1\hadoop-3.4.1"

os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["hadoop.home.dir"] = HADOOP_HOME
os.environ["PATH"] = (
    os.path.join(HADOOP_HOME, "bin")
    + os.pathsep
    + os.environ.get("PATH", "")
)

PYTHON_EXECUTABLE = os.sys.executable

os.environ["PYSPARK_PYTHON"] = PYTHON_EXECUTABLE
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_EXECUTABLE

# ============================================================
# 2. IMPORT PYSPARK
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    TimestampType,
)

# ============================================================
# 3. PROJECT PATHS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

BRONZE_DIR = PROJECT_ROOT / "data" / "lake" / "bronze"
SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver_spark"
QUARANTINE_DIR = (
    PROJECT_ROOT / "data" / "lake" / "quarantine_spark"
)

# ============================================================
# 4. LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)

# ============================================================
# 5. TABLE CONFIGURATION
# ============================================================

TABLE_KEYS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "product_category_translation": ["product_category_name"],
    "geolocation": [],
}

INTEGER_COLUMNS = {
    "order_items": [
        "order_item_id",
    ],
    "order_payments": [
        "payment_sequential",
        "payment_installments",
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
}

DOUBLE_COLUMNS = {
    "order_items": [
        "price",
        "freight_value",
    ],
    "order_payments": [
        "payment_value",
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
    "order_reviews": [
        "review_creation_date",
        "review_answer_timestamp",
    ],
}

# ============================================================
# 6. CREATE SPARK SESSION
# ============================================================


def create_spark_session():

    logger.info("Starting DataPulse Spark session")

    spark = (
        SparkSession.builder
        .appName("DataPulse-Silver-Transformation")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.driver.maxResultSize", "1g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.fs.file.impl",
                "org.apache.hadoop.fs.LocalFileSystem")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark session created successfully")

    return spark


# ============================================================
# 7. LOAD BRONZE DATA
# ============================================================

def load_bronze_table(spark, table_name):

    source_path = BRONZE_DIR / table_name

    if not source_path.exists():
        raise FileNotFoundError(
            f"Bronze table not found: {source_path}"
        )

    logger.info("Reading Bronze table: %s", table_name)

    return spark.read.parquet(str(source_path))


# ============================================================
# 8. NORMALIZE STRING COLUMNS
# ============================================================

def normalize_strings(df):

    for field in df.schema.fields:

        if field.dataType.simpleString() == "string":

            df = df.withColumn(
                field.name,
                F.trim(F.col(field.name)),
            )

    return df


# ============================================================
# 9. CONVERT DATA TYPES
# ============================================================

def convert_data_types(df, table_name):

    for column in INTEGER_COLUMNS.get(table_name, []):

        if column in df.columns:

            df = df.withColumn(
                column,
                F.col(column).cast(IntegerType()),
            )

    for column in DOUBLE_COLUMNS.get(table_name, []):

        if column in df.columns:

            df = df.withColumn(
                column,
                F.col(column).cast(DoubleType()),
            )

    for column in TIMESTAMP_COLUMNS.get(table_name, []):

        if column in df.columns:

            df = df.withColumn(
                column,
                F.to_timestamp(F.col(column)),
            )

    return df


# ============================================================
# 10. REMOVE INVALID RECORDS
# ============================================================

def separate_invalid_records(df, table_name):

    primary_keys = TABLE_KEYS.get(table_name, [])

    if not primary_keys:

        return df, df.limit(0)

    invalid_condition = None

    for key in primary_keys:

        condition = (
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

        if invalid_condition is None:
            invalid_condition = condition
        else:
            invalid_condition = invalid_condition | condition

    invalid_df = df.filter(invalid_condition)

    valid_df = df.filter(~invalid_condition)

    return valid_df, invalid_df


# ============================================================
# 11. WRITE PARQUET OUTPUT
# ============================================================

def write_parquet(df, output_path):

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    df.write.mode("overwrite").parquet(
        str(output_path)
    )


# ============================================================
# 12. PROCESS INDIVIDUAL TABLE
# ============================================================

def process_table(spark, table_name):

    logger.info("=" * 60)
    logger.info("Processing table: %s", table_name)

    df = load_bronze_table(
        spark,
        table_name,
    )

    original_count = df.count()

    logger.info(
        "%s original rows: %s",
        table_name,
        original_count,
    )

    # Normalize strings
    df = normalize_strings(df)

    # Convert data types
    df = convert_data_types(
        df,
        table_name,
    )

    # Separate invalid records
    valid_df, invalid_df = separate_invalid_records(
        df,
        table_name,
    )

    invalid_count = invalid_df.count()

    # Save invalid records separately
    if invalid_count > 0:

        quarantine_path = (
            QUARANTINE_DIR
            / table_name
            / "data.parquet"
        )

        write_parquet(
            invalid_df,
            quarantine_path,
        )

        logger.warning(
            "%s invalid rows quarantined: %s",
            table_name,
            invalid_count,
        )

    # Remove duplicate business keys
    primary_keys = TABLE_KEYS.get(
        table_name,
        [],
    )

    if primary_keys:

        valid_df = valid_df.dropDuplicates(
            primary_keys
        )

    final_count = valid_df.count()

    # Save Silver data
    output_path = (
        SILVER_DIR
        / table_name
        / "data.parquet"
    )

    write_parquet(
        valid_df,
        output_path,
    )

    logger.info(
        "%s completed | Original: %s | Invalid: %s | Silver: %s",
        table_name,
        original_count,
        invalid_count,
        final_count,
    )

    return {
        "table": table_name,
        "original_rows": original_count,
        "invalid_rows": invalid_count,
        "silver_rows": final_count,
    }


# ============================================================
# 13. MAIN PIPELINE
# ============================================================

def main():

    logger.info("Starting DataPulse Silver Spark pipeline")

    # Check Hadoop binary
    winutils_path = (
        Path(HADOOP_HOME)
        / "bin"
        / "winutils.exe"
    )

    if not winutils_path.exists():

        raise FileNotFoundError(
            f"winutils.exe not found: {winutils_path}"
        )

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    QUARANTINE_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    spark = create_spark_session()

    results = []

    try:

        for table_name in TABLE_KEYS:

            result = process_table(
                spark,
                table_name,
            )

            results.append(result)

        logger.info("=" * 60)
        logger.info("SILVER PIPELINE SUMMARY")

        total_original = sum(
            item["original_rows"]
            for item in results
        )

        total_invalid = sum(
            item["invalid_rows"]
            for item in results
        )

        total_silver = sum(
            item["silver_rows"]
            for item in results
        )

        logger.info(
            "Total original rows: %s",
            total_original,
        )

        logger.info(
            "Total quarantined rows: %s",
            total_invalid,
        )

        logger.info(
            "Total Silver rows: %s",
            total_silver,
        )

        logger.info(
            "Processed tables: %s",
            len(results),
        )

        logger.info(
            "DataPulse Silver Spark pipeline completed successfully"
        )

    finally:

        spark.stop()

        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
