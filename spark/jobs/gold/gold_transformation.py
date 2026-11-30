
import logging
from pathlib import Path

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[3]

SILVER_DIR = PROJECT_ROOT / "data" / "lake" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "lake" / "gold"


def read_silver_table(table_name: str) -> pd.DataFrame:
    """Read a table from the Silver layer."""

    path = SILVER_DIR / table_name / "data.parquet"

    if not path.exists():
        raise FileNotFoundError(
            f"Silver table not found: {path}"
        )

    dataframe = pd.read_parquet(path)

    logger.info(
        "Read Silver table: %s | Rows: %s",
        table_name,
        len(dataframe),
    )

    return dataframe


def write_gold_table(
    dataframe: pd.DataFrame,
    table_name: str,
) -> None:
    """Write a Gold table atomically as compressed Parquet."""

    output_dir = GOLD_DIR / table_name
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / "data.parquet"
    temporary_path = output_dir / "data.tmp.parquet"

    # Normalize mixed object columns before writing.
    for column in dataframe.select_dtypes(include=["object"]).columns:
        non_null = dataframe[column].dropna()

        if not non_null.empty:
            if non_null.map(
                lambda value: isinstance(value, (int, float))
            ).all():
                dataframe[column] = pd.to_numeric(
                    dataframe[column],
                    errors="coerce",
                )

    dataframe.to_parquet(
        temporary_path,
        index=False,
        compression="snappy",
    )

    # Replace the previous output only after successful writing.
    temporary_path.replace(output_path)

    logger.info(
        "Written Gold table: %s | Rows: %s | Columns: %s",
        table_name,
        len(dataframe),
        len(dataframe.columns),
    )


def convert_numeric_columns(
    dataframe: pd.DataFrame,
    columns: list[str],
) -> None:
    """Convert selected columns to numeric values safely."""

    for column in columns:
        if column in dataframe.columns:
            dataframe[column] = pd.to_numeric(
                dataframe[column],
                errors="coerce",
            ).fillna(0)


def build_fact_orders() -> pd.DataFrame:
    """Build one row per order with item and payment metrics."""

    orders = read_silver_table("orders")
    customers = read_silver_table("customers")
    items = read_silver_table("order_items")
    payments = read_silver_table("order_payments")

    # Fix mixed numeric types before aggregation.
    convert_numeric_columns(
        items,
        ["price", "freight_value"],
    )

    convert_numeric_columns(
        payments,
        [
            "payment_value",
            "payment_sequential",
            "payment_installments",
        ],
    )

    # Aggregate order items separately.
    item_metrics = (
        items.groupby("order_id", as_index=False)
        .agg(
            item_count=("order_item_id", "count"),
            item_gross_revenue=("price", "sum"),
            freight_total=("freight_value", "sum"),
            distinct_sellers=("seller_id", "nunique"),
        )
    )

    # Aggregate payments separately to avoid join multiplication.
    payment_metrics = (
        payments.groupby("order_id", as_index=False)
        .agg(
            total_payment_value=("payment_value", "sum"),
            payment_count=("payment_sequential", "count"),
            payment_types=("payment_type", "nunique"),
        )
    )

    customer_dimension = customers[
        [
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
        ]
    ].drop_duplicates(subset=["customer_id"])

    # Join customer information.
    fact = orders.merge(
        customer_dimension,
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    # Join item metrics.
    fact = fact.merge(
        item_metrics,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    # Join payment metrics.
    fact = fact.merge(
        payment_metrics,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    numeric_columns = [
        "item_count",
        "item_gross_revenue",
        "freight_total",
        "distinct_sellers",
        "total_payment_value",
        "payment_count",
        "payment_types",
    ]

    convert_numeric_columns(fact, numeric_columns)

    # Extract purchase date.
    fact["purchase_date"] = pd.to_datetime(
        fact["order_purchase_timestamp"],
        errors="coerce",
        utc=True,
    ).dt.date

    # Count delivered orders as completed sales.
    fact["delivered_revenue"] = fact[
        "total_payment_value"
    ].where(
        fact["order_status"] == "delivered",
        0,
    )

    fact["is_delivered"] = (
        fact["order_status"] == "delivered"
    )

    fact = fact.sort_values(
        "order_purchase_timestamp"
    )

    if fact["order_id"].duplicated().any():
        raise ValueError(
            "fact_orders contains duplicate order IDs"
        )

    write_gold_table(fact, "fact_orders")

    return fact


def build_customer_lifetime_value(
    fact: pd.DataFrame,
) -> None:
    """Calculate customer metrics using delivered orders."""

    delivered = fact[
        (fact["is_delivered"])
        & (fact["customer_unique_id"].notna())
    ].copy()

    clv = (
        delivered.groupby(
            "customer_unique_id",
            as_index=False,
        )
        .agg(
            total_orders=("order_id", "nunique"),
            lifetime_value=("delivered_revenue", "sum"),
            average_order_value=("delivered_revenue", "mean"),
            first_purchase=("order_purchase_timestamp", "min"),
            last_purchase=("order_purchase_timestamp", "max"),
            customer_city=("customer_city", "last"),
            customer_state=("customer_state", "last"),
        )
    )

    clv = clv.sort_values(
        "lifetime_value",
        ascending=False,
    )

    write_gold_table(
        clv,
        "customer_lifetime_value",
    )


def build_seller_performance() -> None:
    """Calculate seller performance using delivered orders."""

    items = read_silver_table("order_items")
    orders = read_silver_table("orders")
    sellers = read_silver_table("sellers")

    # Ensure monetary columns are numeric.
    convert_numeric_columns(
        items,
        ["price", "freight_value"],
    )

    delivered_orders = orders.loc[
        orders["order_status"] == "delivered",
        ["order_id"],
    ]

    delivered_items = items.merge(
        delivered_orders,
        on="order_id",
        how="inner",
        validate="many_to_one",
    )

    performance = (
        delivered_items.groupby(
            "seller_id",
            as_index=False,
        )
        .agg(
            delivered_orders=("order_id", "nunique"),
            items_sold=("order_item_id", "count"),
            item_revenue=("price", "sum"),
            freight_revenue=("freight_value", "sum"),
            average_item_price=("price", "mean"),
        )
    )

    seller_dimension = sellers[
        [
            "seller_id",
            "seller_city",
            "seller_state",
        ]
    ].drop_duplicates(
        subset=["seller_id"]
    )

    performance = performance.merge(
        seller_dimension,
        on="seller_id",
        how="left",
        validate="one_to_one",
    )

    performance = performance.sort_values(
        "item_revenue",
        ascending=False,
    )

    write_gold_table(
        performance,
        "seller_performance",
    )


def build_daily_revenue(
    fact: pd.DataFrame,
) -> None:
    """Build daily sales metrics from delivered orders."""

    delivered = fact[
        fact["is_delivered"]
    ].copy()

    daily = (
        delivered.groupby(
            "purchase_date",
            as_index=False,
        )
        .agg(
            delivered_orders=("order_id", "nunique"),
            revenue=("delivered_revenue", "sum"),
            item_revenue=("item_gross_revenue", "sum"),
            freight_revenue=("freight_total", "sum"),
            unique_customers=("customer_unique_id", "nunique"),
        )
    )

    daily = daily.sort_values(
        "purchase_date"
    )

    write_gold_table(
        daily,
        "daily_revenue",
    )


def build_customer_dimension() -> None:
    """Build a clean customer dimension."""

    customers = read_silver_table("customers")

    dimension = customers[
        [
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
        ]
    ].drop_duplicates(
        subset=["customer_id"]
    )

    write_gold_table(
        dimension,
        "dim_customers",
    )


def run_gold_pipeline() -> None:
    """Execute all Gold transformations."""

    logger.info(
        "Starting DataPulse Gold pipeline"
    )

    # Build the central fact table first.
    fact = build_fact_orders()

    # Build analytical models.
    build_customer_lifetime_value(fact)

    build_seller_performance()

    build_daily_revenue(fact)

    build_customer_dimension()

    logger.info(
        "DataPulse Gold pipeline completed successfully"
    )


if __name__ == "__main__":
    run_gold_pipeline()
