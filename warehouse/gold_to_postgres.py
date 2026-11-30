import logging
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, inspect

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOLD_DIR = PROJECT_ROOT / "data" / "lake" / "gold"

load_dotenv(PROJECT_ROOT / ".env", override=True)

DATABASE_URL = __import__("os").environ.get("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL is missing from .env")

SCHEMA = "analytics"

GOLD_TABLES = {
    "fact_orders": "fact_orders",
    "customer_lifetime_value": "customer_lifetime_value",
    "seller_performance": "seller_performance",
    "daily_revenue": "daily_revenue",
    "dim_customers": "dim_customers",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def create_analytics_schema(engine):
    with engine.begin() as connection:
        connection.execute(
            text(f'CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"')
        )

    logger.info("Analytics schema is ready.")



def load_gold_table(engine, parquet_name, table_name):
    parquet_path = GOLD_DIR / parquet_name / "data.parquet"

    if not parquet_path.exists():
        raise FileNotFoundError(
            f"Gold Parquet file not found: {parquet_path}"
        )

    logger.info("Reading Gold dataset: %s", parquet_name)

    dataframe = pd.read_parquet(parquet_path)

    if dataframe.empty:
        raise ValueError(
            f"Gold dataset is empty: {parquet_name}"
        )

    dataframe.columns = [
        column.lower().strip().replace(" ", "_")
        for column in dataframe.columns
    ]

    logger.info(
        "Loading %s: %s rows, %s columns",
        table_name,
        f"{len(dataframe):,}",
        len(dataframe.columns),
    )

    table_exists = inspect(engine).has_table(
        table_name,
        schema=SCHEMA,
    )

    # Keep the existing table object so dbt views remain valid.
    with engine.begin() as connection:

        if table_exists:
            logger.info(
                "Existing table found. Truncating %s.%s",
                SCHEMA,
                table_name,
            )

            connection.execute(
                text(
                    f'TRUNCATE TABLE "{SCHEMA}"."{table_name}"'
                )
            )

        dataframe.to_sql(
            name=table_name,
            con=connection,
            schema=SCHEMA,
            if_exists="append",
            index=False,
            chunksize=500,
            method="multi",
        )

    logger.info(
        "Successfully loaded %s rows into %s.%s",
        f"{len(dataframe):,}",
        SCHEMA,
        table_name,
    )


def create_indexes(engine):
    indexes = [
        (
            "idx_fact_orders_order_id",
            "fact_orders",
            "order_id",
        ),
        (
            "idx_fact_orders_customer_id",
            "fact_orders",
            "customer_id",
        ),
        (
            "idx_clv_customer_unique_id",
            "customer_lifetime_value",
            "customer_unique_id",
        ),
        (
            "idx_seller_performance_seller_id",
            "seller_performance",
            "seller_id",
        ),
        (
            "idx_daily_revenue_purchase_date",
            "daily_revenue",
            "purchase_date",
        ),
        (
            "idx_dim_customers_customer_id",
            "dim_customers",
            "customer_id",
        ),
    ]

    with engine.begin() as connection:
        for index_name, table_name, column_name in indexes:
            connection.execute(
                text(
                    f'CREATE INDEX IF NOT EXISTS "{index_name}" '
                    f'ON "{SCHEMA}"."{table_name}" '
                    f'("{column_name}")'
                )
            )

    logger.info("Analytics indexes created.")


def verify_loaded_tables(engine):
    with engine.connect() as connection:
        for table_name in GOLD_TABLES.values():
            count = connection.execute(
                text(
                    f'SELECT COUNT(*) FROM "{SCHEMA}"."{table_name}"'
                )
            ).scalar_one()

            logger.info(
                "Verified %s.%s: %s rows",
                SCHEMA,
                table_name,
                f"{count:,}",
            )


def run_loader():
    logger.info("Starting Gold-to-PostgreSQL loading.")

    engine = create_engine(
        DATABASE_URL,
        pool_pre_ping=True,
    )

    try:
        create_analytics_schema(engine)

        for parquet_name, table_name in GOLD_TABLES.items():
            load_gold_table(
                engine,
                parquet_name,
                table_name,
            )

        create_indexes(engine)
        verify_loaded_tables(engine)

        logger.info(
            "Gold-to-PostgreSQL pipeline completed successfully."
        )

    finally:
        engine.dispose()


if __name__ == "__main__":
    run_loader()
