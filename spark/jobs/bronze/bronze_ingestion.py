
from pathlib import Path
import hashlib
import json
import logging
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# --------------------------------------------------
# PATH CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[3]

SOURCE_DIR = PROJECT_ROOT / "data" / "raw"
BRONZE_DIR = PROJECT_ROOT / "data" / "lake" / "bronze"
METADATA_DIR = PROJECT_ROOT / "data" / "lake" / "metadata"

MANIFEST_PATH = METADATA_DIR / "bronze_manifest.json"

CHUNK_SIZE = 50_000

# --------------------------------------------------
# SOURCE CONFIGURATION
# --------------------------------------------------

OLIST_FILES = {
    "olist_customers_dataset.csv": "customers",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "product_category_name_translation",
}

# --------------------------------------------------
# LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# FILE HASHING
# --------------------------------------------------

def calculate_file_hash(file_path: Path) -> str:
    """Calculate SHA-256 hash of a source file."""

    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# --------------------------------------------------
# METADATA MANAGEMENT
# --------------------------------------------------

def load_metadata() -> dict:
    """Load Bronze ingestion manifest."""

    if not MANIFEST_PATH.exists():
        return {}

    try:
        with MANIFEST_PATH.open("r", encoding="utf-8") as file:
            return json.load(file)

    except (json.JSONDecodeError, OSError):
        logger.exception("Unable to read Bronze manifest")
        raise


def save_metadata(metadata: dict):
    """Atomically save Bronze ingestion manifest."""

    METADATA_DIR.mkdir(parents=True, exist_ok=True)

    temporary_path = MANIFEST_PATH.with_suffix(".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=4)

    temporary_path.replace(MANIFEST_PATH)


# --------------------------------------------------
# BRONZE INGESTION
# --------------------------------------------------

def ingest_to_bronze(
    file_name: str,
    table_name: str,
    file_hash: str,
) -> dict:
    """Convert a CSV source into a compressed Parquet file."""

    source_path = SOURCE_DIR / file_name

    output_dir = BRONZE_DIR / table_name
    output_path = output_dir / "data.parquet"

    temporary_path = output_dir / "data.tmp.parquet"

    if not source_path.exists():
        raise FileNotFoundError(source_path)

    output_dir.mkdir(parents=True, exist_ok=True)

    writer = None
    total_rows = 0

    try:
        for chunk in pd.read_csv(
            source_path,
            chunksize=CHUNK_SIZE,
            dtype="string",
        ):
            table = pa.Table.from_pandas(
                chunk,
                preserve_index=False,
            )

            if writer is None:
                writer = pq.ParquetWriter(
                    temporary_path,
                    table.schema,
                    compression="snappy",
                )

            writer.write_table(table)
            total_rows += len(chunk)

        if writer is None:
            raise ValueError(f"CSV file is empty: {file_name}")

    except Exception:
        if writer is not None:
            writer.close()

        temporary_path.unlink(missing_ok=True)
        raise

    else:
        writer.close()

    try:
        # Validate the generated Parquet file.
        parquet_metadata = pq.read_metadata(temporary_path)

        if parquet_metadata.num_rows != total_rows:
            raise ValueError(
                f"Row count mismatch for {table_name}"
            )

        if total_rows == 0:
            raise ValueError(f"No rows written for {table_name}")

        # Replace the previous output only after validation.
        temporary_path.replace(output_path)

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    logger.info(
        "BRONZE SUCCESS | %s | %s rows | %s bytes",
        table_name,
        total_rows,
        output_path.stat().st_size,
    )

    return {
        "source_file": file_name,
        "file_hash": file_hash,
        "rows_processed": total_rows,
        "last_ingested_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "format": "parquet",
        "compression": "snappy",
        "output_file": str(output_path.relative_to(PROJECT_ROOT)),
    }


# --------------------------------------------------
# INCREMENTAL PIPELINE
# --------------------------------------------------

def run_bronze_pipeline():

    SOURCE_DIR.mkdir(parents=True, exist_ok=True)
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    METADATA_DIR.mkdir(parents=True, exist_ok=True)

    metadata = load_metadata()

    summary = {
        "SUCCESS": 0,
        "SKIPPED": 0,
        "FAILED": 0,
    }

    total_rows = 0

    for file_name, table_name in OLIST_FILES.items():

        source_path = SOURCE_DIR / file_name

        output_path = BRONZE_DIR / table_name / "data.parquet"

        logger.info("Checking source: %s", file_name)

        try:
            if not source_path.exists():
                raise FileNotFoundError(source_path)

            file_hash = calculate_file_hash(source_path)

            previous = metadata.get(table_name, {})

            # Skip only when the source is unchanged AND
            # the actual Parquet output is valid and present.
            if (
                previous.get("file_hash") == file_hash
                and output_path.exists()
                and output_path.stat().st_size > 0
            ):
                parquet_metadata = pq.read_metadata(output_path)

                if parquet_metadata.num_rows > 0:
                    logger.info(
                        "BRONZE SKIPPED | %s",
                        table_name,
                    )

                    summary["SKIPPED"] += 1
                    continue

            logger.info("Starting Bronze ingestion: %s", table_name)

            result = ingest_to_bronze(
                file_name=file_name,
                table_name=table_name,
                file_hash=file_hash,
            )

            # Update metadata only after successful output creation.
            metadata[table_name] = result

            save_metadata(metadata)

            summary["SUCCESS"] += 1
            total_rows += result["rows_processed"]

        except Exception:
            logger.exception("BRONZE FAILED | %s", table_name)
            summary["FAILED"] += 1

    # --------------------------------------------------
    # SUMMARY
    # --------------------------------------------------

    logger.info("========== BRONZE SUMMARY ==========")

    for status, count in summary.items():
        logger.info("%-10s: %s", status, count)

    logger.info("Rows processed in this run: %s", total_rows)

    logger.info(
        "Bronze pipeline completed with %s failures.",
        summary["FAILED"],
    )

    if summary["FAILED"] > 0:
        raise RuntimeError(
            f"Bronze pipeline failed for {summary['FAILED']} table(s)."
        )


# --------------------------------------------------
# ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":
    run_bronze_pipeline()
