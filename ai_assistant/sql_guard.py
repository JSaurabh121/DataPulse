
import sqlglot
from sqlglot import exp


MAX_ROWS = 500

ALLOWED_TABLES = {
    "fact_orders",
    "customer_lifetime_value",
    "seller_performance",
    "daily_revenue",
    "dim_customers",
}

BLOCKED_FUNCTIONS = {
    "pg_sleep",
    "pg_read_file",
    "pg_read_binary_file",
    "pg_ls_dir",
    "pg_terminate_backend",
    "pg_cancel_backend",
    "set_config",
    "lo_import",
    "lo_export",
    "dblink",
}


class SQLSafetyError(ValueError):
    """Raised when an SQL query violates DataPulse safety rules."""


def validate_sql(sql: str) -> str:
    if not isinstance(sql, str) or not sql.strip():
        raise SQLSafetyError("SQL query cannot be empty.")

    try:
        statements = sqlglot.parse(sql, read="postgres")
    except Exception as exc:
        raise SQLSafetyError(f"Invalid SQL syntax: {exc}") from exc

    if len(statements) != 1 or statements[0] is None:
        raise SQLSafetyError("Only one SQL statement is allowed.")

    query = statements[0]

    if not isinstance(query, (exp.Select, exp.Union)):
        raise SQLSafetyError("Only SELECT queries are permitted.")

    if query.find(exp.Into):
        raise SQLSafetyError("SELECT INTO is not permitted.")

    if query.find(exp.Lock):
        raise SQLSafetyError("Row-locking queries are not permitted.")

    cte_names = {
        cte.alias_or_name.lower()
        for cte in query.find_all(exp.CTE)
        if cte.alias_or_name
    }

    for table in query.find_all(exp.Table):
        table_name = table.name.lower()
        schema_name = table.db.lower() if table.db else None

        if table_name in cte_names:
            continue

        if schema_name and schema_name != "analytics":
            raise SQLSafetyError(
                f"Access to schema '{schema_name}' is not permitted."
            )

        if table_name not in ALLOWED_TABLES:
            raise SQLSafetyError(
                f"Table '{table_name}' is not approved."
            )

    for function in query.find_all(exp.Func):
        function_name = function.sql_name().lower()

        if isinstance(function, exp.Anonymous):
            function_name = function.name.lower()

        if function_name in BLOCKED_FUNCTIONS:
            raise SQLSafetyError(
                f"Function '{function_name}' is not permitted."
            )

    limit_expression = query.args.get("limit")

    if limit_expression is None:
        query = query.limit(MAX_ROWS)
    else:
        limit_value = limit_expression.expression

        if not isinstance(limit_value, exp.Literal):
            raise SQLSafetyError("LIMIT must be a numeric literal.")

        if not limit_value.is_number:
            raise SQLSafetyError("LIMIT must be a numeric literal.")

        requested_limit = int(limit_value.this)

        if requested_limit < 1:
            raise SQLSafetyError("LIMIT must be greater than zero.")

        if requested_limit > MAX_ROWS:
            query = query.limit(MAX_ROWS, copy=False)

    return query.sql(dialect="postgres")
