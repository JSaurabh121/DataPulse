
from sqlalchemy import inspect

from ai_assistant.config import engine


ANALYTICS_SCHEMA = "analytics"

ANALYTICS_TABLES = [
    "fact_orders",
    "customer_lifetime_value",
    "seller_performance",
    "daily_revenue",
    "dim_customers",
]


def get_database_schema() -> str:
    """Return the structure of DataPulse analytics tables."""

    inspector = inspect(engine)
    schema_details = []

    for table_name in ANALYTICS_TABLES:

        if not inspector.has_table(
            table_name,
            schema=ANALYTICS_SCHEMA,
        ):
            schema_details.append(
                f"Table {ANALYTICS_SCHEMA}.{table_name} not found."
            )
            continue

        columns = inspector.get_columns(
            table_name,
            schema=ANALYTICS_SCHEMA,
        )

        column_details = []

        for column in columns:
            column_details.append(
                f"{column['name']} ({column['type']})"
            )

        schema_details.append(
            f"TABLE: {ANALYTICS_SCHEMA}.{table_name}\n"
            f"COLUMNS: {', '.join(column_details)}"
        )

    return "\n\n".join(schema_details)
