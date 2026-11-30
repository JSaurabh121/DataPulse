
import logging

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.types import Text

logger = logging.getLogger(__name__)


def create_database_engine(database_url: str):
    """Create and return a PostgreSQL connection engine."""
    return create_engine(database_url, pool_pre_ping=True)


def create_schema(engine, schema: str = "raw"):
    """Create the target schema if it does not exist."""
    with engine.begin() as connection:
        connection.execute(
            text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        )


def load_dataframe(
    dataframe: pd.DataFrame,
    table_name: str,
    engine,
    schema: str = "raw",
    if_exists: str = "append",
):
    """Load a DataFrame into a PostgreSQL table."""

    column_types = {
        column: Text()
        for column in dataframe.columns
    }

    dataframe.to_sql(
        name=table_name,
        con=engine,
        schema=schema,
        if_exists=if_exists,
        index=False,
        dtype=column_types,
        chunksize=1000,
    )

    logger.info(
        "Loaded %s rows into %s.%s",
        len(dataframe),
        schema,
        table_name,
    )
