
from __future__ import annotations

import json
import logging
import os

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import bindparam, create_engine, inspect, text
from sqlalchemy.engine import Engine


PROJECT_ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = PROJECT_ROOT / "reports"
REPORT_PATH = REPORT_DIR / "gold_validation.json"

SCHEMA = "analytics"


# --------------------------------------------------
# GOLD TABLE CONFIGURATION
# --------------------------------------------------

TABLES = {
    "fact_orders": "order_id",
    "customer_lifetime_value": "customer_unique_id",
    "seller_performance": "seller_id",
    "daily_revenue": "purchase_date",
    "dim_customers": "customer_id",
}


NON_NEGATIVE_COLUMNS = {
    "fact_orders": [],
    "customer_lifetime_value": [
        "total_orders",
        "lifetime_value",
        "average_order_value",
    ],
    "seller_performance": [
        "delivered_orders",
        "items_sold",
        "item_revenue",
        "freight_revenue",
        "average_item_price",
    ],
    "daily_revenue": [
        "delivered_orders",
        "revenue",
        "item_revenue",
        "freight_revenue",
        "unique_customers",
    ],
    "dim_customers": [],
}


VALID_ORDER_STATUSES = (
    "approved",
    "canceled",
    "created",
    "delivered",
    "invoiced",
    "processing",
    "shipped",
    "unavailable",
)


# Combined rules used by the validation engine.
TABLE_RULES = {
    table: {
        "required_keys": [primary_key],
        "non_negative": NON_NEGATIVE_COLUMNS[table],
        "valid_values": (
            {"order_status": VALID_ORDER_STATUSES}
            if table == "fact_orders"
            else {}
        ),
    }
    for table, primary_key in TABLES.items()
}


# --------------------------------------------------
# DATABASE HELPERS
# --------------------------------------------------

def quote_identifier(engine: Engine, identifier: str) -> str:
    """Safely quote database identifiers."""
    return engine.dialect.identifier_preparer.quote(identifier)


def qualified_table(
    engine: Engine,
    schema: str | None,
    table: str,
) -> str:
    """Return a safely quoted table reference."""
    quoted_table = quote_identifier(engine, table)

    if schema is None:
        return quoted_table

    return (
        f"{quote_identifier(engine, schema)}."
        f"{quoted_table}"
    )


def count_rows(connection, schema: str | None, table: str) -> int:
    engine = connection.engine
    table_name = qualified_table(engine, schema, table)

    query = text(f"SELECT COUNT(*) FROM {table_name}")

    return int(connection.execute(query).scalar_one())


def count_nulls(
    connection,
    schema: str | None,
    table: str,
    column: str,
) -> int:
    engine = connection.engine
    table_name = qualified_table(engine, schema, table)
    column_name = quote_identifier(engine, column)

    query = text(
        f"SELECT COUNT(*) FROM {table_name} "
        f"WHERE {column_name} IS NULL"
    )

    return int(connection.execute(query).scalar_one())


def count_duplicates(
    connection,
    schema: str | None,
    table: str,
    column: str,
) -> int:
    engine = connection.engine
    table_name = qualified_table(engine, schema, table)
    column_name = quote_identifier(engine, column)

    query = text(
        f"SELECT COUNT(*) FROM ("
        f"SELECT {column_name} "
        f"FROM {table_name} "
        f"WHERE {column_name} IS NOT NULL "
        f"GROUP BY {column_name} "
        f"HAVING COUNT(*) > 1"
        f") AS duplicate_keys"
    )

    return int(connection.execute(query).scalar_one())


def count_negative_values(
    connection,
    schema: str | None,
    table: str,
    column: str,
) -> int:
    engine = connection.engine
    table_name = qualified_table(engine, schema, table)
    column_name = quote_identifier(engine, column)

    query = text(
        f"SELECT COUNT(*) FROM {table_name} "
        f"WHERE {column_name} < 0"
    )

    return int(connection.execute(query).scalar_one())


def count_invalid_values(
    connection,
    schema: str | None,
    table: str,
    column: str,
    allowed_values: tuple[str, ...],
) -> int:
    engine = connection.engine
    table_name = qualified_table(engine, schema, table)
    column_name = quote_identifier(engine, column)

    query = text(
        f"SELECT COUNT(*) FROM {table_name} "
        f"WHERE {column_name} IS NULL "
        f"OR {column_name} NOT IN :allowed_values"
    ).bindparams(
        bindparam("allowed_values", expanding=True)
    )

    return int(
        connection.execute(
            query,
            {"allowed_values": list(allowed_values)},
        ).scalar_one()
    )


# --------------------------------------------------
# TABLE VALIDATION
# --------------------------------------------------

def validate_table(
    connection,
    inspector,
    schema: str | None,
    table: str,
    rules: dict[str, Any],
) -> dict[str, Any]:

    result: dict[str, Any] = {
        "table": table,
        "status": "SUCCESS",
        "checks": [],
        "row_count": None,
        "errors": [],
    }

    # Check table existence.
    if not inspector.has_table(table, schema=schema):
        result["status"] = "FAILED"
        result["errors"].append(
            f"Missing table: {schema}.{table}"
        )
        return result

    columns = {
        column["name"]
        for column in inspector.get_columns(
            table,
            schema=schema,
        )
    }

    result["row_count"] = count_rows(
        connection,
        schema,
        table,
    )

    # ----------------------------------------------
    # 1. Required key checks
    # ----------------------------------------------

    for column in rules.get("required_keys", []):

        if column not in columns:
            result["checks"].append({
                "check": f"key_column_exists:{column}",
                "status": "FAILED",
                "actual": "COLUMN_NOT_FOUND",
            })

            result["errors"].append(
                f"Expected key column '{column}' does not exist"
            )
            continue

        null_count = count_nulls(
            connection,
            schema,
            table,
            column,
        )

        duplicate_count = count_duplicates(
            connection,
            schema,
            table,
            column,
        )

        null_status = (
            "PASSED" if null_count == 0 else "FAILED"
        )

        duplicate_status = (
            "PASSED" if duplicate_count == 0 else "FAILED"
        )

        result["checks"].append({
            "check": f"null_keys:{column}",
            "status": null_status,
            "actual": null_count,
            "expected": 0,
        })

        result["checks"].append({
            "check": f"duplicate_keys:{column}",
            "status": duplicate_status,
            "actual": duplicate_count,
            "expected": 0,
        })

        if null_count:
            result["errors"].append(
                f"{column}: found {null_count} NULL keys"
            )

        if duplicate_count:
            result["errors"].append(
                f"{column}: found {duplicate_count} duplicate key groups"
            )

    # ----------------------------------------------
    # 2. Non-negative metric checks
    # ----------------------------------------------

    for column in rules.get("non_negative", []):

        if column not in columns:
            result["checks"].append({
                "check": f"non_negative:{column}",
                "status": "SKIPPED",
                "reason": "Column not present in this table",
            })
            continue

        negative_count = count_negative_values(
            connection,
            schema,
            table,
            column,
        )

        check_status = (
            "PASSED" if negative_count == 0 else "FAILED"
        )

        result["checks"].append({
            "check": f"non_negative:{column}",
            "status": check_status,
            "actual": negative_count,
            "expected": 0,
        })

        if negative_count:
            result["errors"].append(
                f"{column}: found {negative_count} negative values"
            )

    # ----------------------------------------------
    # 3. Allowed-value checks
    # ----------------------------------------------

    for column, allowed_values in rules.get(
        "valid_values", {}
    ).items():

        if column not in columns:
            result["checks"].append({
                "check": f"valid_values:{column}",
                "status": "FAILED",
                "actual": "COLUMN_NOT_FOUND",
            })

            result["errors"].append(
                f"Expected column '{column}' does not exist"
            )
            continue

        invalid_count = count_invalid_values(
            connection,
            schema,
            table,
            column,
            allowed_values,
        )

        check_status = (
            "PASSED" if invalid_count == 0 else "FAILED"
        )

        result["checks"].append({
            "check": f"valid_values:{column}",
            "status": check_status,
            "actual": invalid_count,
            "expected": 0,
            "allowed_values": list(allowed_values),
        })

        if invalid_count:
            result["errors"].append(
                f"{column}: found {invalid_count} NULL or invalid values"
            )

    if result["errors"]:
        result["status"] = "FAILED"

    return result


# --------------------------------------------------
# MAIN VALIDATION PIPELINE
# --------------------------------------------------

def main() -> int:

    load_dotenv(
        PROJECT_ROOT / ".env",
        override=True,
    )

    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is missing from the project .env"
        )

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    logger = logging.getLogger("gold_validation")

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    report: dict[str, Any] = {
        "project": "DataPulse",
        "schema": SCHEMA,
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "SUCCESS",
        "tables": [],
        "summary": {},
    }

    try:
        inspector = inspect(engine)

        with engine.connect() as connection:

            for table, rules in TABLE_RULES.items():

                table_result = validate_table(
                    connection=connection,
                    inspector=inspector,
                    schema=SCHEMA,
                    table=table,
                    rules=rules,
                )

                report["tables"].append(table_result)

                logger.info(
                    "%-30s %s | rows=%s",
                    table,
                    table_result["status"],
                    table_result["row_count"],
                )

                for error in table_result["errors"]:
                    logger.error(
                        "%s: %s",
                        table,
                        error,
                    )

    finally:
        engine.dispose()

    passed = sum(
        1
        for item in report["tables"]
        if item["status"] == "SUCCESS"
    )

    failed = (
        len(report["tables"]) - passed
    )

    total_checks = sum(
        len(item["checks"])
        for item in report["tables"]
    )

    failed_checks = sum(
        1
        for item in report["tables"]
        for check in item["checks"]
        if check["status"] == "FAILED"
    )

    report["summary"] = {
        "tables_total": len(report["tables"]),
        "tables_passed": passed,
        "tables_failed": failed,
        "checks_total": total_checks,
        "checks_failed": failed_checks,
    }

    if failed:
        report["status"] = "FAILED"

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    REPORT_PATH.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    logger.info(
        "Validation report: %s",
        REPORT_PATH,
    )

    logger.info(
        "Tables passed: %s/%s",
        passed,
        len(report["tables"]),
    )

    logger.info(
        "Failed checks: %s",
        failed_checks,
    )

    logger.info(
        "Overall status: %s",
        report["status"],
    )

    return (
        0 if report["status"] == "SUCCESS" else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
