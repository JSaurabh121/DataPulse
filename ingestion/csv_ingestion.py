
from pathlib import Path
import logging
import os

import pandas as pd
from dotenv import load_dotenv

from ingestion.postgres_ingestion import (
    create_database_engine,
    create_schema,
    load_dataframe,
)

from ingestion.metadata_tracker import (
    create_metadata_table,
    calculate_file_hash,
    get_latest_successful_file_hash,
    start_ingestion_run,
    complete_ingestion_run,
    fail_ingestion_run,
    record_skipped_ingestion_run,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data" / "raw"

load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")
CHUNK_SIZE = 10_000

OLIST_FILES = {
    "olist_customers_dataset.csv": "customers",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "product_category_translation",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def ingest_csv(file_name: str, table_name: str, engine):
    file_path = DATA_DIR / file_name

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    logger.info("Starting ingestion: %s", file_name)

    first_chunk = True
    total_rows = 0

    for chunk in pd.read_csv(
        file_path,
        chunksize=CHUNK_SIZE,
        dtype="string",
    ):
        load_dataframe(
            dataframe=chunk,
            table_name=table_name,
            engine=engine,
            schema="raw",
            if_exists="replace" if first_chunk else "append",
        )

        total_rows += len(chunk)
        first_chunk = False

        logger.info(
            "%s: %s rows processed",
            table_name,
            total_rows,
        )

    if first_chunk:
        raise ValueError(f"CSV file is empty: {file_name}")

    logger.info(
        "Completed %s | Total rows: %s",
        table_name,
        total_rows,
    )

    return total_rows


def run_pipeline():

    if not DATABASE_URL:
        raise ValueError("DATABASE_URL is missing from the .env file.")

    if not DATA_DIR.exists():
        raise FileNotFoundError(f"Data directory not found: {DATA_DIR}")

    engine = create_database_engine(DATABASE_URL)

    summary = {
        "SUCCESS": 0,
        "SKIPPED": 0,
        "FAILED": 0,
    }

    try:
        create_schema(engine, "raw")
        create_schema(engine, "metadata")
        create_metadata_table(engine)

        for file_name, table_name in OLIST_FILES.items():

            file_path = DATA_DIR / file_name

            if not file_path.exists():
                raise FileNotFoundError(
                    f"Source file not found: {file_path}"
                )

            # Step 1: Calculate SHA-256 fingerprint
            file_hash = calculate_file_hash(str(file_path))

            logger.info("Checking source file: %s", file_name)

            # Step 2: Compare against last successful ingestion
            previous_hash = get_latest_successful_file_hash(
                engine=engine,
                source_name=file_name,
            )

            # Step 3: Skip unchanged files
            if previous_hash == file_hash:

                record_skipped_ingestion_run(
                    engine=engine,
                    pipeline_name="datapulse_olist_pipeline",
                    source_name=file_name,
                    target_table=f"raw.{table_name}",
                    file_hash=file_hash,
                )

                summary["SKIPPED"] += 1
                continue

            # Step 4: Start a new ingestion run
            run_id = start_ingestion_run(
                engine=engine,
                pipeline_name="datapulse_olist_pipeline",
                source_name=file_name,
                target_table=f"raw.{table_name}",
                file_hash=file_hash,
            )

            try:
                # Step 5: Ingest changed or new file
                row_count = ingest_csv(
                    file_name=file_name,
                    table_name=table_name,
                    engine=engine,
                )

                # Step 6: Mark successful ingestion
                complete_ingestion_run(
                    engine=engine,
                    run_id=run_id,
                    rows_processed=row_count,
                )

                summary["SUCCESS"] += 1

            except Exception as error:

                # Step 7: Record failure
                fail_ingestion_run(
                    engine=engine,
                    run_id=run_id,
                    error_message=str(error),
                )

                summary["FAILED"] += 1
                raise

        logger.info("========== INGESTION SUMMARY ==========")

        for status, count in summary.items():
            logger.info("%-15s %s files", status, count)

        logger.info("DataPulse incremental ingestion completed.")

    finally:
        engine.dispose()


if __name__ == "__main__":
    run_pipeline()
