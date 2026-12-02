
import pytest
from sqlalchemy import create_engine, text, inspect

from quality.gold_validation import validate_table


@pytest.fixture
def sqlite_connection():
    engine = create_engine("sqlite:///:memory:")

    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE sample_metrics (
                record_id INTEGER,
                amount FLOAT
            )
        """))

        connection.execute(text("""
            INSERT INTO sample_metrics (record_id, amount)
            VALUES
                (1, 100.0),
                (2, 250.0),
                (3, 50.0)
        """))

    with engine.connect() as connection:
        yield connection

    engine.dispose()


def test_valid_table_passes_quality_checks(sqlite_connection):
    inspector = inspect(sqlite_connection)

    result = validate_table(
        connection=sqlite_connection,
        inspector=inspector,
        schema="main",
        table="sample_metrics",
        rules={
            "required_keys": ["record_id"],
            "non_negative": ["amount"],
        },
    )

    assert result["status"] == "SUCCESS"
    assert result["row_count"] == 3
    assert result["errors"] == []


def test_duplicate_keys_are_detected(sqlite_connection):
    sqlite_connection.execute(text("""
        INSERT INTO sample_metrics (record_id, amount)
        VALUES (1, 75.0)
    """))

    inspector = inspect(sqlite_connection)

    result = validate_table(
        connection=sqlite_connection,
        inspector=inspector,
        schema="main",
        table="sample_metrics",
        rules={
            "required_keys": ["record_id"],
            "non_negative": ["amount"],
        },
    )

    duplicate_check = next(
        check for check in result["checks"]
        if check["check"] == "duplicate_keys:record_id"
    )

    assert duplicate_check["status"] == "FAILED"
    assert duplicate_check["actual"] == 1
    assert result["status"] == "FAILED"


def test_null_keys_are_detected(sqlite_connection):
    sqlite_connection.execute(text("""
        INSERT INTO sample_metrics (record_id, amount)
        VALUES (NULL, 10.0)
    """))

    inspector = inspect(sqlite_connection)

    result = validate_table(
        connection=sqlite_connection,
        inspector=inspector,
        schema="main",
        table="sample_metrics",
        rules={
            "required_keys": ["record_id"],
            "non_negative": ["amount"],
        },
    )

    null_check = next(
        check for check in result["checks"]
        if check["check"] == "null_keys:record_id"
    )

    assert null_check["status"] == "FAILED"
    assert null_check["actual"] == 1
    assert result["status"] == "FAILED"


def test_negative_metrics_are_detected(sqlite_connection):
    sqlite_connection.execute(text("""
        INSERT INTO sample_metrics (record_id, amount)
        VALUES (4, -25.0)
    """))

    inspector = inspect(sqlite_connection)

    result = validate_table(
        connection=sqlite_connection,
        inspector=inspector,
        schema="main",
        table="sample_metrics",
        rules={
            "required_keys": ["record_id"],
            "non_negative": ["amount"],
        },
    )

    negative_check = next(
        check for check in result["checks"]
        if check["check"] == "non_negative:amount"
    )

    assert negative_check["status"] == "FAILED"
    assert negative_check["actual"] == 1
    assert result["status"] == "FAILED"


def test_missing_table_is_detected(sqlite_connection):
    inspector = inspect(sqlite_connection)

    result = validate_table(
        connection=sqlite_connection,
        inspector=inspector,
        schema="main",
        table="table_that_does_not_exist",
        rules={
            "required_keys": ["record_id"],
            "non_negative": [],
        },
    )

    assert result["status"] == "FAILED"
    assert result["row_count"] is None
    assert result["errors"]
