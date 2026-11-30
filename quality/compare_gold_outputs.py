
from pathlib import Path
import logging

import pandas as pd
import numpy as np


PROJECT_ROOT = Path(__file__).resolve().parents[1]

PANDAS_GOLD = PROJECT_ROOT / "data" / "lake" / "gold"
SPARK_GOLD = PROJECT_ROOT / "data" / "lake" / "gold_spark"

TABLE_KEYS = {
    "fact_orders": "order_id",
    "customer_lifetime_value": "customer_unique_id",
    "seller_performance": "seller_id",
    "daily_revenue": "purchase_date",
    "dim_customers": "customer_id",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


def load_pandas_table(table_name):
    path = PANDAS_GOLD / table_name / "data.parquet"

    if not path.exists():
        raise FileNotFoundError(f"Pandas Gold table missing: {path}")

    return pd.read_parquet(path)


def load_spark_table(table_name):
    path = SPARK_GOLD / table_name

    if not path.exists():
        raise FileNotFoundError(f"Spark Gold table missing: {path}")

    return pd.read_parquet(path)


def compare_table(table_name, key):
    logger.info("=" * 65)
    logger.info("Comparing table: %s", table_name)

    pandas_df = load_pandas_table(table_name)
    spark_df = load_spark_table(table_name)

    # Normalize column names
    pandas_df.columns = pandas_df.columns.str.lower()
    spark_df.columns = spark_df.columns.str.lower()

    # Compare row counts
    pandas_rows = len(pandas_df)
    spark_rows = len(spark_df)

    row_match = pandas_rows == spark_rows

    logger.info("Pandas rows: %s", pandas_rows)
    logger.info("Spark rows:  %s", spark_rows)
    logger.info("Row counts match: %s", row_match)

    # Compare schemas
    pandas_columns = set(pandas_df.columns)
    spark_columns = set(spark_df.columns)

    common_columns = sorted(pandas_columns & spark_columns)

    logger.info("Common columns: %s", len(common_columns))
    logger.info(
        "Pandas-only columns: %s",
        sorted(pandas_columns - spark_columns),
    )
    logger.info(
        "Spark-only columns: %s",
        sorted(spark_columns - pandas_columns),
    )

    # Compare primary key quality
    if key in pandas_df.columns and key in spark_df.columns:
        pandas_unique = pandas_df[key].nunique(dropna=True)
        spark_unique = spark_df[key].nunique(dropna=True)

        pandas_nulls = pandas_df[key].isna().sum()
        spark_nulls = spark_df[key].isna().sum()

        logger.info(
            "Primary key unique counts: Pandas=%s, Spark=%s",
            pandas_unique,
            spark_unique,
        )

        logger.info(
            "Primary key null counts: Pandas=%s, Spark=%s",
            pandas_nulls,
            spark_nulls,
        )
    else:
        logger.warning("Primary key column missing from one output")

    # Compare numeric column aggregates
    numeric_columns = []

    for column in common_columns:
        if (
            pd.api.types.is_numeric_dtype(pandas_df[column])
            or pd.api.types.is_numeric_dtype(spark_df[column])
        ):
            numeric_columns.append(column)

    metric_results = []

    for column in numeric_columns:
        pandas_values = pd.to_numeric(
            pandas_df[column], errors="coerce"
        )

        spark_values = pd.to_numeric(
            spark_df[column], errors="coerce"
        )

        pandas_sum = pandas_values.sum()
        spark_sum = spark_values.sum()

        matches = np.isclose(
            pandas_sum,
            spark_sum,
            rtol=1e-6,
            atol=1e-4,
            equal_nan=True,
        )

        metric_results.append(matches)

        logger.info(
            "%s | Pandas sum: %.4f | Spark sum: %.4f | Match: %s",
            column,
            pandas_sum,
            spark_sum,
            matches,
        )

    metrics_match = all(metric_results)

    if not numeric_columns:
        logger.info("No common numeric columns to compare")

    passed = row_match and metrics_match

    logger.info(
        "TABLE RESULT: %s -> %s",
        table_name,
        "PASS" if passed else "REVIEW",
    )

    return {
        "table": table_name,
        "pandas_rows": pandas_rows,
        "spark_rows": spark_rows,
        "row_match": row_match,
        "common_columns": len(common_columns),
        "numeric_metrics_match": metrics_match,
        "result": "PASS" if passed else "REVIEW",
    }


def main():
    logger.info("Starting Pandas vs PySpark Gold validation")

    results = []

    for table_name, key in TABLE_KEYS.items():
        results.append(compare_table(table_name, key))

    summary = pd.DataFrame(results)

    logger.info("=" * 65)
    logger.info("GOLD VALIDATION SUMMARY")
    logger.info("\n%s", summary.to_string(index=False))

    output_path = (
        PROJECT_ROOT
        / "data"
        / "lake"
        / "gold_comparison_report.csv"
    )

    summary.to_csv(output_path, index=False)

    logger.info("Report saved to: %s", output_path)

    if (summary["result"] == "PASS").all():
        logger.info("ALL GOLD TABLES VALIDATED SUCCESSFULLY")
    else:
        logger.warning(
            "Some tables need review. Check the comparison logs."
        )


if __name__ == "__main__":
    main()
