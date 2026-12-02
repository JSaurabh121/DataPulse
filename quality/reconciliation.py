
"""
DataPulse — Cross-engine data reconciliation.

Compares row counts across:
1. Pandas Gold Parquet
2. PySpark Gold Parquet
3. PostgreSQL analytics schema
4. PostgreSQL analytics_spark schema

The script exits with a non-zero status if any count is missing
or differs between destinations.
"""

import json
import logging
import sys

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from dotenv import load_dotenv
from sqlalchemy import create_engine, text


# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

PANDAS_GOLD_DIR = PROJECT_ROOT / "data" / "lake" / "gold"
SPARK_GOLD_DIR = PROJECT_ROOT / "data" / "lake" / "gold_spark"

REPORT_DIR = PROJECT_ROOT / "reports"
REPORT_FILE = REPORT_DIR / "reconciliation.json"

TABLES = [
    "fact_orders",
    "customer_lifetime_value",
    "seller_performance",
    "daily_revenue",
    "dim_customers",
]

DATABASE_SCHEMAS = [
    "analytics",
    "analytics_spark",
]


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("datapulse.reconciliation")


# ============================================================
# DATABASE
# ============================================================

def create_database_engine():
    load_dotenv(PROJECT_ROOT / ".env", override=True)

    from os import getenv

    database_url = getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is missing from the project .env file."
        )

    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=2,
        max_overflow=2,
    )


def postgres_row_count(engine, schema, table):
    """
    Count rows in a known DataPulse table.

    Schema and table identifiers are validated against fixed
    allowlists before being inserted into the SQL statement.
    """

    if schema not in DATABASE_SCHEMAS:
        raise ValueError(f"Unsupported schema: {schema}")

    if table not in TABLES:
        raise ValueError(f"Unsupported table: {table}")

    query = text(
        f'SELECT COUNT(*) FROM "{schema}"."{table}"'
    )

    with engine.connect() as connection:
        return int(connection.execute(query).scalar_one())


# ============================================================
# PARQUET
# ============================================================

def parquet_row_count(path: Path):
    """
    Count Parquet rows.

    Supports both:
    - A single .parquet file
    - A Spark output directory containing Parquet part files
    """

    if not path.exists():
        raise FileNotFoundError(path)

    dataset = ds.dataset(
        str(path),
        format="parquet",
    )

    return int(dataset.count_rows())


def pandas_gold_count(table):
    path = (
        PANDAS_GOLD_DIR
        / table
        / "data.parquet"
    )

    return parquet_row_count(path)


def spark_gold_count(table):
    path = SPARK_GOLD_DIR / table

    return parquet_row_count(path)


# ============================================================
# RECONCILIATION
# ============================================================

def reconcile_table(engine, table):
    logger.info("Reconciling table: %s", table)

    counts = {}

    checks = {
        "pandas_gold": lambda: pandas_gold_count(table),
        "spark_gold": lambda: spark_gold_count(table),
        "postgres_analytics": lambda: postgres_row_count(
            engine,
            "analytics",
            table,
        ),
        "postgres_analytics_spark": lambda: postgres_row_count(
            engine,
            "analytics_spark",
            table,
        ),
    }

    errors = {}

    for source, check in checks.items():
        try:
            counts[source] = check()
        except Exception as exc:
            counts[source] = None
            errors[source] = str(exc)

    available_counts = [
        value
        for value in counts.values()
        if value is not None
    ]

    all_sources_available = (
        len(available_counts) == len(checks)
    )

    counts_match = (
        all_sources_available
        and len(set(available_counts)) == 1
    )

    result = {
        "table": table,
        "status": (
            "MATCH"
            if counts_match
            else "FAILED"
        ),
        "counts": counts,
        "errors": errors,
    }

    logger.info(
        "%s | %s",
        table,
        result["status"],
    )

    for source, count in counts.items():
        logger.info(
            "  %-28s %s",
            source,
            count if count is not None else "UNAVAILABLE",
        )

    return result


# ============================================================
# REPORT
# ============================================================

def save_report(results):
    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    successful = sum(
        1
        for result in results
        if result["status"] == "MATCH"
    )

    failed = len(results) - successful

    report = {
        "project": "DataPulse",
        "report_type": "cross_engine_reconciliation",
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "summary": {
            "total_tables": len(results),
            "passed": successful,
            "failed": failed,
            "overall_status": (
                "SUCCESS"
                if failed == 0
                else "FAILED"
            ),
        },
        "results": results,
    }

    with REPORT_FILE.open(
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(
            report,
            file,
            indent=4,
        )

    logger.info("Report saved: %s", REPORT_FILE)

    return report


# ============================================================
# MAIN
# ============================================================

def main():
    logger.info("=" * 65)
    logger.info("Starting DataPulse cross-engine reconciliation")
    logger.info("=" * 65)

    engine = None

    try:
        engine = create_database_engine()

        results = []

        for table in TABLES:
            result = reconcile_table(
                engine,
                table,
            )

            results.append(result)

        report = save_report(results)

        logger.info("=" * 65)
        logger.info(
            "Tables passed: %s/%s",
            report["summary"]["passed"],
            report["summary"]["total_tables"],
        )
        logger.info(
            "Overall status: %s",
            report["summary"]["overall_status"],
        )
        logger.info("=" * 65)

        if report["summary"]["failed"] > 0:
            logger.error(
                "Reconciliation failed. Check %s",
                REPORT_FILE,
            )
            return 1

        logger.info("All reconciliation checks passed.")
        return 0

    except Exception:
        logger.exception(
            "Reconciliation execution failed."
        )
        return 1

    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
