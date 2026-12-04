
from datetime import timedelta

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project"

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="datapulse_olist_pipeline",
    description="End-to-end Olist Data Engineering Pipeline with AWS S3",
    start_date=pendulum.datetime(
        2026, 11, 29, tz="Asia/Kolkata"
    ),
    schedule="0 2 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=[
        "datapulse",
        "olist",
        "data-engineering",
        "lakehouse",
        "dbt",
        "aws",
        "s3",
    ],
) as dag:

    check_source_files = BashOperator(
        task_id="check_source_files",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}

        python -c "
from pathlib import Path

directory = Path('data/raw')

files = [
    'olist_customers_dataset.csv',
    'olist_orders_dataset.csv',
    'olist_order_items_dataset.csv',
    'olist_order_payments_dataset.csv',
    'olist_order_reviews_dataset.csv',
    'olist_products_dataset.csv',
    'olist_sellers_dataset.csv',
    'olist_geolocation_dataset.csv',
    'product_category_name_translation.csv'
]

missing = [f for f in files if not (directory / f).exists()]

if missing:
    raise FileNotFoundError(f'Missing source files: {{missing}}')

print('All 9 Olist source files are available.')
"
        """,
    )

    ingest_raw_data = BashOperator(
        task_id="ingest_raw_data",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m ingestion.csv_ingestion
        """,
    )

    validate_raw_data = BashOperator(
        task_id="validate_raw_data",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m quality.validation
        """,
    )

    bronze_ingestion = BashOperator(
        task_id="bronze_ingestion",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m spark.jobs.bronze.bronze_ingestion
        """,
    )

    silver_transformation = BashOperator(
        task_id="silver_transformation",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m spark.jobs.silver.silver_transformation_spark
        """,
    )

    gold_transformation = BashOperator(
        task_id="gold_transformation",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m spark.jobs.gold.gold_transformation_spark
        """,
    )

    upload_to_s3 = BashOperator(
        task_id="upload_to_s3",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m storage.upload_data_lake
        """,
    )

    load_analytics_warehouse = BashOperator(
        task_id="load_analytics_warehouse",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        python -m warehouse.gold_to_postgres
        """,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        dbt run \
            --project-dir dbt \
            --profiles-dir dbt \
            --log-path /tmp/datapulse-dbt-logs
        """,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"""
        set -e
        cd {PROJECT_DIR}
        dbt test \
            --project-dir dbt \
            --profiles-dir dbt \
            --log-path /tmp/datapulse-dbt-logs
        """,
    )

    (
        check_source_files
        >> ingest_raw_data
        >> validate_raw_data
        >> bronze_ingestion
        >> silver_transformation
        >> gold_transformation
        >> upload_to_s3
        >> load_analytics_warehouse
        >> dbt_run
        >> dbt_test
    )
