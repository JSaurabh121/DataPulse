import pytest

from ai_assistant.sql_guard import (
    MAX_ROWS,
    SQLSafetyError,
    validate_sql,
)


def test_valid_select_query():
    sql = """
        SELECT order_id, order_status
        FROM analytics.fact_orders
        LIMIT 10
    """

    result = validate_sql(sql)

    assert "SELECT" in result.upper()
    assert "fact_orders" in result
    assert "LIMIT 10" in result.upper()


def test_schema_can_be_omitted():
    result = validate_sql(
        "SELECT * FROM fact_orders LIMIT 5"
    )

    assert "fact_orders" in result


def test_limit_is_added_automatically():
    result = validate_sql(
        "SELECT order_id FROM analytics.fact_orders"
    )

    assert f"LIMIT {MAX_ROWS}" in result.upper()


def test_excessive_limit_is_reduced():
    result = validate_sql(
        "SELECT * FROM analytics.fact_orders LIMIT 10000"
    )

    assert f"LIMIT {MAX_ROWS}" in result.upper()


def test_insert_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "INSERT INTO analytics.fact_orders (order_id) VALUES ('123')"
        )


def test_update_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "UPDATE analytics.fact_orders SET order_status = 'delivered'"
        )


def test_delete_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "DELETE FROM analytics.fact_orders"
        )


def test_multiple_statements_are_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "SELECT * FROM analytics.fact_orders; DROP TABLE analytics.fact_orders"
        )


def test_unapproved_table_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "SELECT * FROM public.users"
        )


def test_unapproved_schema_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "SELECT * FROM information_schema.tables"
        )


def test_dangerous_function_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql(
            "SELECT pg_sleep(10) FROM analytics.fact_orders"
        )


def test_empty_query_is_rejected():
    with pytest.raises(SQLSafetyError):
        validate_sql("")


def test_cte_query_is_allowed():
    sql = """
        WITH order_summary AS (
            SELECT order_status, COUNT(*) AS total
            FROM analytics.fact_orders
            GROUP BY order_status
        )
        SELECT * FROM order_summary
    """

    result = validate_sql(sql)

    assert "WITH" in result.upper()
    assert "order_summary" in result