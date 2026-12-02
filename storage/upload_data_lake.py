
import logging
import os

from storage.s3_storage import S3Storage


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


def main():
    lake_directory = "/opt/airflow/project/data/lake"

    bucket = os.getenv(
        "AWS_S3_BUCKET",
        "datapulse-olist-data-lake-unique",
    )

    logger.info("Starting DataPulse S3 upload")
    logger.info("Target bucket: %s", bucket)

    storage = S3Storage(bucket=bucket)

    if not storage.check_connection():
        raise RuntimeError("AWS S3 connection failed")

    results = storage.upload_data_lake(lake_directory)

    for layer, count in results.items():
        logger.info("%s: %s files uploaded", layer, count)

    if not results:
        raise RuntimeError("No data lake layers were uploaded")

    logger.info("DataPulse S3 upload completed successfully")


if __name__ == "__main__":
    main()
