
from pathlib import Path

from storage.s3_storage import S3Storage


def main():
    storage = S3Storage()

    print("Checking AWS S3 connection...")

    if not storage.check_connection():
        raise RuntimeError("Cannot connect to DataPulse S3 bucket")

    print("S3 connection successful!")

    lake_directory = Path("data/lake")

    print("\nUploading Bronze, Silver and Gold data...")

    results = storage.upload_data_lake(str(lake_directory))

    print("\nUpload summary:")

    for layer, count in results.items():
        print(f"{layer}: {count} files uploaded")

    print("\nS3 upload completed!")


if __name__ == "__main__":
    main()
