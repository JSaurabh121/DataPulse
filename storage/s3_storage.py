
import logging
import os
from pathlib import Path
from typing import Optional

import boto3
from botocore.exceptions import ClientError


logger = logging.getLogger(__name__)

AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "ap-south-1")
S3_BUCKET = os.getenv(
    "AWS_S3_BUCKET",
    "datapulse-olist-data-lake-unique"
)


class S3Storage:
    """AWS S3 storage manager for the DataPulse data lake."""

    def __init__(
        self,
        bucket: str = S3_BUCKET,
        region: str = AWS_REGION
    ):
        self.bucket = bucket
        self.region = region

        session = boto3.Session(region_name=region)
        self.client = session.client("s3")

    def check_connection(self) -> bool:
        """Check whether the configured S3 bucket is accessible."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
            logger.info("Connected to S3 bucket: %s", self.bucket)
            return True
        except ClientError as exc:
            logger.error("S3 connection failed: %s", exc)
            return False

    def upload_file(
        self,
        local_path: str,
        s3_key: str,
        extra_args: Optional[dict] = None
    ) -> bool:
        """Upload one local file to S3."""
        path = Path(local_path)

        if not path.is_file():
            raise FileNotFoundError(f"File not found: {path}")

        try:
            self.client.upload_file(
                str(path),
                self.bucket,
                s3_key,
                ExtraArgs=extra_args or {}
            )

            logger.info("Uploaded %s to s3://%s/%s",
                        path, self.bucket, s3_key)
            return True

        except ClientError:
            logger.exception("Failed to upload %s", path)
            raise

    def download_file(
        self,
        s3_key: str,
        local_path: str
    ) -> bool:
        """Download one S3 object to a local file."""
        destination = Path(local_path)
        destination.parent.mkdir(parents=True, exist_ok=True)

        try:
            self.client.download_file(
                self.bucket,
                s3_key,
                str(destination)
            )

            logger.info("Downloaded s3://%s/%s to %s",
                        self.bucket, s3_key, destination)
            return True

        except ClientError:
            logger.exception("Failed to download %s", s3_key)
            raise

    def upload_directory(
        self,
        local_directory: str,
        s3_prefix: str
    ) -> int:
        """Upload all files in a directory, preserving folder structure."""
        source = Path(local_directory)

        if not source.is_dir():
            raise NotADirectoryError(
                f"Directory not found: {source}"
            )

        uploaded_count = 0

        for file_path in source.rglob("*"):
            if not file_path.is_file():
                continue

            relative_path = file_path.relative_to(source).as_posix()
            s3_key = f"{s3_prefix.strip('/')}/{relative_path}"

            self.upload_file(str(file_path), s3_key)
            uploaded_count += 1

        logger.info("Uploaded %d files from %s",
                    uploaded_count, source)

        return uploaded_count

    def list_objects(self, prefix: str = "") -> list:
        """List objects under an S3 prefix."""
        paginator = self.client.get_paginator("list_objects_v2")
        objects = []

        for page in paginator.paginate(
            Bucket=self.bucket,
            Prefix=prefix
        ):
            objects.extend(page.get("Contents", []))

        return objects

    def delete_object(self, s3_key: str) -> bool:
        """Delete one object from S3."""
        self.client.delete_object(
            Bucket=self.bucket,
            Key=s3_key
        )

        logger.info("Deleted s3://%s/%s", self.bucket, s3_key)
        return True

    def upload_data_lake(self, lake_directory: str) -> dict:
        """Upload Bronze, Silver and Gold folders to S3."""
        lake_path = Path(lake_directory)

        if not lake_path.is_dir():
            raise NotADirectoryError(
                f"Data lake directory not found: {lake_path}"
            )

        results = {}

        for layer in (
            "bronze",
            "silver",
            "gold",
            "silver_spark",
            "gold_spark",
            "quarantine_spark",
        ):
            layer_path = lake_path / layer

            if not layer_path.is_dir():
                logger.warning("Skipping missing layer: %s", layer)
                continue

            count = self.upload_directory(
                str(layer_path),
                f"data/lake/{layer}"
            )

            results[layer] = count

        return results
