
import json

from langchain_core.tools import tool
from sqlalchemy import text

from ai_assistant.config import engine
from ai_assistant.schema_info import get_database_schema
from ai_assistant.sql_guard import validate_sql


@tool
def inspect_analytics_schema() -> str:
    """Inspect the available analytics tables and their columns."""

    try:
        return get_database_schema()
    except Exception as exc:
        return f"Schema inspection failed: {type(exc).__name__}: {exc}"


@tool
def execute_analytics_sql(sql: str) -> str:
    """
    Execute a read-only SELECT query against approved DataPulse analytics tables.

    The SQL is validated before execution. Only approved analytics tables
    can be queried, and the query is subject to a row limit and timeout.
    """

    try:
        safe_sql = validate_sql(sql)

        with engine.connect() as connection:
            with connection.begin():
                connection.execute(text("SET TRANSACTION READ ONLY"))
                connection.execute(
                    text("SET LOCAL statement_timeout = '15000ms'")
                )

                result = connection.execute(text(safe_sql))

                columns = list(result.keys())
                rows = result.mappings().fetchmany(500)

                if not rows:
                    return "Query executed successfully. No rows returned."

                records = [
                    dict(row)
                    for row in rows
                ]

                return json.dumps(
                    {
                        "status": "success",
                        "columns": columns,
                        "row_count": len(records),
                        "data": records,
                    },
                    indent=2,
                    default=str,
                )

    except Exception as exc:
        return (
            f"Query execution failed: "
            f"{type(exc).__name__}: {exc}"
        )
