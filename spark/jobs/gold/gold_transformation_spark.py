
import os
import logging
from pathlib import Path

# ============================================================
# 1. WINDOWS HADOOP CONFIGURATION
# ============================================================

HADOOP_HOME = r"D:\hadoop-3.4.1\hadoop-3.4.1"

os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["HADOOP_HOME_DIR"] = HADOOP_HOME
os.environ["PATH"] = (
    os.path.join(HADOOP_HOME, "bin")
    + os.pathsep
    + os.environ.get("PATH", "")
)

os.environ["JAVA_TOOL_OPTIONS"] = (
    f"-Dhadoop.home.dir={HADOOP_HOME}"
)

PYTHON_EXECUTABLE = os.sys.executable

os.environ["PYSPARK_PYTHON"] = PYTHON_EXECUTABLE
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_EXECUTABLE

# ============================================================
# 2. PYSPARK IMPORTS
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ============================================================
# 3. PROJECT PATHS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

SILVER_DIR = (
    PROJECT_ROOT / "data" / "lake" / "silver_spark"
)

GOLD_DIR = (
    PROJECT_ROOT / "data" / "lake" / "gold_spark"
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
# 5. SPARK SESSION
# ============================================================

def create_spark_session():

    logger.info("Starting DataPulse Gold Spark pipeline")

    spark = (
        SparkSession.builder
        .appName("DataPulse-Gold-Transformation")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config(
            "spark.hadoop.fs.file.impl",
            "org.apache.hadoop.fs.LocalFileSystem",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

# ============================================================
# 6. LOAD SILVER TABLES
# ============================================================


def load_silver_table(spark, table_name):

    source_path = SILVER_DIR / table_name

    if not source_path.exists():
        raise FileNotFoundError(
            f"Silver table not found: {source_path}"
        )

    logger.info("Loading Silver table: %s", table_name)

    return spark.read.parquet(str(source_path))


# ============================================================
# 7. WRITE GOLD TABLE
# ============================================================

def write_gold_table(df, table_name):

    output_path = (
        GOLD_DIR / table_name / "data.parquet"
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    df.write.mode("overwrite").parquet(
        str(output_path)
    )

    logger.info(
        "Gold table created: %s | Rows: %s",
        table_name,
        df.count(),
    )


# ============================================================
# 8. BUILD FACT ORDERS
# ============================================================

def build_fact_orders(spark):

    logger.info("Building fact_orders")

    orders = load_silver_table(spark, "orders")
    customers = load_silver_table(spark, "customers")
    items = load_silver_table(spark, "order_items")
    payments = load_silver_table(spark, "order_payments")

    # Aggregate order items
    item_metrics = (
        items
        .groupBy("order_id")
        .agg(
            F.count("order_item_id").alias("item_count"),
            F.sum("price").alias("item_revenue"),
            F.sum("freight_value").alias("freight_value"),
        )
    )

    # Aggregate payments
    payment_metrics = (
        payments
        .groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("payment_value"),
            F.count("payment_sequential").alias("payment_count"),
        )
    )

    # Select customer attributes
    customer_data = customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
    )

    # Join order data
    fact = (
        orders
        .join(
            customer_data,
            on="customer_id",
            how="left",
        )
        .join(
            item_metrics,
            on="order_id",
            how="left",
        )
        .join(
            payment_metrics,
            on="order_id",
            how="left",
        )
    )

    # Handle missing numeric values
    fact = (
        fact
        .withColumn(
            "item_count",
            F.coalesce(F.col("item_count"), F.lit(0)),
        )
        .withColumn(
            "item_revenue",
            F.coalesce(F.col("item_revenue"), F.lit(0.0)),
        )
        .withColumn(
            "freight_value",
            F.coalesce(F.col("freight_value"), F.lit(0.0)),
        )
        .withColumn(
            "payment_value",
            F.coalesce(F.col("payment_value"), F.lit(0.0)),
        )
        .withColumn(
            "payment_count",
            F.coalesce(F.col("payment_count"), F.lit(0)),
        )
    )

    fact = fact.withColumn(
        "is_delivered",
        F.col("order_status") == "delivered",
    )

    fact = fact.withColumn(
        "delivered_revenue",
        F.when(
            F.col("is_delivered"),
            F.col("payment_value"),
        ).otherwise(F.lit(0.0)),
    )

    fact = fact.withColumn(
        "purchase_date",
        F.to_date("order_purchase_timestamp"),
    )

    # Keep one row per order
    fact = fact.dropDuplicates(["order_id"])

    logger.info(
        "Fact orders rows: %s",
        fact.count(),
    )

    write_gold_table(
        fact,
        "fact_orders",
    )

    return fact


# ============================================================
# 9. BUILD CUSTOMER LIFETIME VALUE
# ============================================================

def build_customer_lifetime_value(fact):

    logger.info("Building customer_lifetime_value")

    delivered = fact.filter(
        F.col("is_delivered") == True
    )

    clv = (
        delivered
        .filter(F.col("customer_unique_id").isNotNull())
        .groupBy("customer_unique_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("delivered_revenue").alias("lifetime_value"),
            F.avg("delivered_revenue").alias("average_order_value"),
            F.min("order_purchase_timestamp").alias("first_purchase"),
            F.max("order_purchase_timestamp").alias("last_purchase"),
            F.first("customer_city", ignorenulls=True).alias("customer_city"),
            F.first("customer_state", ignorenulls=True).alias("customer_state"),
        )
    )

    write_gold_table(
        clv,
        "customer_lifetime_value",
    )

    return clv


# ============================================================
# 10. BUILD SELLER PERFORMANCE
# ============================================================

def build_seller_performance(spark):

    logger.info("Building seller_performance")

    orders = load_silver_table(spark, "orders")
    items = load_silver_table(spark, "order_items")
    sellers = load_silver_table(spark, "sellers")

    delivered_orders = (
        orders
        .filter(F.col("order_status") == "delivered")
        .select("order_id")
    )

    delivered_items = items.join(
        delivered_orders,
        on="order_id",
        how="inner",
    )

    seller_metrics = (
        delivered_items
        .groupBy("seller_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.count("order_item_id").alias("total_items_sold"),
            F.sum("price").alias("total_revenue"),
            F.sum("freight_value").alias("total_freight_value"),
            F.avg("price").alias("average_item_price"),
        )
    )

    seller_data = sellers.select(
        "seller_id",
        "seller_city",
        "seller_state",
    )

    performance = seller_metrics.join(
        seller_data,
        on="seller_id",
        how="left",
    )

    write_gold_table(
        performance,
        "seller_performance",
    )

    return performance


# ============================================================
# 11. BUILD DAILY REVENUE
# ============================================================

def build_daily_revenue(fact):

    logger.info("Building daily_revenue")

    delivered = fact.filter(
        F.col("is_delivered") == True
    )

    daily = (
        delivered
        .groupBy("purchase_date")
        .agg(
            F.countDistinct("order_id").alias("delivered_orders"),
            F.sum("delivered_revenue").alias("revenue"),
            F.sum("item_revenue").alias("item_revenue"),
            F.sum("freight_value").alias("freight_revenue"),
            F.countDistinct("customer_unique_id").alias("unique_customers"),
        )
        .orderBy("purchase_date")
    )

    write_gold_table(
        daily,
        "daily_revenue",
    )

    return daily


# ============================================================
# 12. BUILD CUSTOMER DIMENSION
# ============================================================

def build_customer_dimension(spark):

    logger.info("Building dim_customers")

    customers = load_silver_table(
        spark,
        "customers",
    )

    dimension = (
        customers
        .select(
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
        )
        .dropDuplicates(["customer_id"])
    )

    write_gold_table(
        dimension,
        "dim_customers",
    )

    return dimension


# ============================================================
# 13. MAIN
# ============================================================

def main():

    spark = create_spark_session()

    try:

        logger.info("=" * 60)
        logger.info("STARTING GOLD TRANSFORMATIONS")
        logger.info("=" * 60)

        # 1. Fact table
        fact = build_fact_orders(spark)

        # 2. Customer lifetime value
        clv = build_customer_lifetime_value(fact)

        # 3. Seller performance
        seller = build_seller_performance(spark)

        # 4. Daily revenue
        daily = build_daily_revenue(fact)

        # 5. Customer dimension
        customers = build_customer_dimension(spark)

        logger.info("=" * 60)
        logger.info("GOLD PIPELINE SUMMARY")
        logger.info("=" * 60)

        logger.info(
            "fact_orders: %s",
            fact.count(),
        )

        logger.info(
            "customer_lifetime_value: %s",
            clv.count(),
        )

        logger.info(
            "seller_performance: %s",
            seller.count(),
        )

        logger.info(
            "daily_revenue: %s",
            daily.count(),
        )

        logger.info(
            "dim_customers: %s",
            customers.count(),
        )

        logger.info("GOLD SPARK PIPELINE COMPLETED SUCCESSFULLY")

    finally:

        spark.stop()

        logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
