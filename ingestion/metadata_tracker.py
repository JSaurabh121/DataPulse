
import logging

from sqlalchemy import text

logger = logging.getLogger(__name__)


def calculate_file_hash(file_path: str) -> str:
    """Calculate SHA-256 fingerprint of a file."""

    import hashlib

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def get_latest_successful_file_hash(engine, source_name: str):
    """Get the most recently successful fingerprint for a source."""

    query = text("""
        SELECT file_hash
        FROM metadata.ingestion_runs
        WHERE source_name = :source_name
          AND status = 'SUCCESS'
          AND file_hash IS NOT NULL
        ORDER BY run_id DESC
        LIMIT 1
    """)

    with engine.connect() as connection:
        return connection.execute(
            query,
            {"source_name": source_name},
        ).scalar_one_or_none()


def start_ingestion_run(
    engine,
    pipeline_name: str,
    source_name: str,
    target_table: str,
    file_hash: str,
) -> int:
    """Create a RUNNING metadata record."""

    query = text("""
        INSERT INTO metadata.ingestion_runs (
            pipeline_name,
            source_name,
            target_table,
            status,
            file_hash
        )
        VALUES (
            :pipeline_name,
            :source_name,
            :target_table,
            'RUNNING',
            :file_hash
        )
        RETURNING run_id
    """)

    with engine.begin() as connection:
        run_id = connection.execute(
            query,
            {
                "pipeline_name": pipeline_name,
                "source_name": source_name,
                "target_table": target_table,
                "file_hash": file_hash,
            },
        ).scalar_one()

    logger.info("Started ingestion run: %s", run_id)
    return run_id


def complete_ingestion_run(engine, run_id: int, rows_processed: int):
    """Mark ingestion as SUCCESS."""

    query = text("""
        UPDATE metadata.ingestion_runs
        SET
            status = 'SUCCESS',
            rows_processed = :rows_processed,
            completed_at = CURRENT_TIMESTAMP
        WHERE run_id = :run_id
    """)

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "run_id": run_id,
                "rows_processed": rows_processed,
            },
        )

    logger.info("Completed ingestion run: %s", run_id)


def fail_ingestion_run(engine, run_id: int, error_message: str):
    """Mark ingestion as FAILED."""

    query = text("""
        UPDATE metadata.ingestion_runs
        SET
            status = 'FAILED',
            error_message = :error_message,
            completed_at = CURRENT_TIMESTAMP
        WHERE run_id = :run_id
    """)

    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "run_id": run_id,
                "error_message": error_message[:5000],
            },
        )

    logger.error("Failed ingestion run: %s", run_id)


def record_skipped_ingestion_run(
    engine,
    pipeline_name: str,
    source_name: str,
    target_table: str,
    file_hash: str,
):
    """Record a source file that has not changed."""

    query = text("""
        INSERT INTO metadata.ingestion_runs (
            pipeline_name,
            source_name,
            target_table,
            status,
            rows_processed,
            file_hash,
            completed_at
        )
        VALUES (
            :pipeline_name,
            :source_name,
            :target_table,
            'SKIPPED',
            0,
            :file_hash,
            CURRENT_TIMESTAMP
        )
        RETURNING run_id
    """)

    with engine.begin() as connection:
        run_id = connection.execute(
            query,
            {
                "pipeline_name": pipeline_name,
                "source_name": source_name,
                "target_table": target_table,
                "file_hash": file_hash,
            },
        ).scalar_one()

    logger.info(
        "Skipped unchanged file: %s | Run ID: %s",
        source_name,
        run_id,
    )

    return run_id
