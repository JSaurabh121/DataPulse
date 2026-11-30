
from pathlib import Path
import logging
import os

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text


PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env", override=True)

GOLD_DIR = PROJECT_ROOT / "data" / "lake" / "gold_spark"

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL is missing from .env")

SCHEMA = "analytics_spark"

TABLES = [
    "fact_orders",
    "customer_lifetime_value",
    "seller_performance",
    "daily_revenue",
    "dim_customers",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


def main():
    engine = create_engine(DATABASE_URL)

    try:
        with engine.begin() as connection:
            connection.execute(
                text(f'CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"')
            )

        for table_name in TABLES:
            source_path = GOLD_DIR / table_name

            if not source_path.exists():
                raise FileNotFoundError(
                    f"Spark Gold table missing: {source_path}"
                )

            logger.info("Loading Spark Gold table: %s", table_name)

            df = pd.read_parquet(source_path)

            df.columns = [
                column.lower() for column in df.columns
            ]

            df.to_sql(
                name=table_name,
                con=engine,
                schema=SCHEMA,
                if_exists="replace",
                index=False,
                chunksize=1000,
                method="multi",
            )

            with engine.connect() as connection:
                count = connection.execute(
                    text(
                        f'SELECT COUNT(*) FROM "{SCHEMA}"."{table_name}"'
                    )
                ).scalar_one()

            logger.info(
                "Loaded %s: %s rows",
                table_name,
                count,
            )

        logger.info("=" * 60)
        logger.info("SPARK GOLD WAREHOUSE LOAD COMPLETED")
        logger.info("=" * 60)

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
