
import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def run_validation(engine):
    """Execute DataPulse raw-layer data quality checks."""

    checks = {
        "Duplicate customer IDs": """
            SELECT COUNT(*) - COUNT(DISTINCT customer_id)
            FROM raw.customers
        """,

        "Duplicate order IDs": """
            SELECT COUNT(*) - COUNT(DISTINCT order_id)
            FROM raw.orders
        """,

        "Duplicate product IDs": """
            SELECT COUNT(*) - COUNT(DISTINCT product_id)
            FROM raw.products
        """,

        "Duplicate seller IDs": """
            SELECT COUNT(*) - COUNT(DISTINCT seller_id)
            FROM raw.sellers
        """,

        "Missing order IDs": """
            SELECT COUNT(*)
            FROM raw.orders
            WHERE order_id IS NULL
        """,

        "Missing customer IDs": """
            SELECT COUNT(*)
            FROM raw.orders
            WHERE customer_id IS NULL
        """,

        "Orphan order items": """
            SELECT COUNT(*)
            FROM raw.order_items oi
            LEFT JOIN raw.orders o
                ON oi.order_id = o.order_id
            WHERE o.order_id IS NULL
        """,
    }

    results = {}

    logger.info("Starting DataPulse data quality checks")

    with engine.connect() as connection:
        for check_name, query in checks.items():
            failed_rows = connection.execute(
                text(query)
            ).scalar_one()

            passed = failed_rows == 0
            results[check_name] = passed

            status = "PASS" if passed else "FAIL"

            logger.info(
                "%-30s | %s | Issues: %s",
                check_name,
                status,
                failed_rows,
            )

    passed_count = sum(results.values())
    total_count = len(results)

    logger.info(
        "Validation summary: %s/%s checks passed",
        passed_count,
        total_count,
    )

    if passed_count != total_count:
        raise ValueError("Data quality validation failed!")

    logger.info("All data quality checks passed!")

    return results


if __name__ == "__main__":
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL missing from .env")

    engine = create_engine(DATABASE_URL, pool_pre_ping=True)

    try:
        run_validation(engine)
    finally:
        engine.dispose()
