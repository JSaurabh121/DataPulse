# DataPulse — Pipeline Workflow

## 1. Overview

DataPulse implements an automated e-commerce data pipeline that transforms raw Olist datasets into analytics-ready warehouse tables.

Apache Airflow orchestrates the pipeline, while Python, Pandas, PyArrow, PostgreSQL, and dbt handle ingestion, transformation, storage, and analytics.

## 2. End-to-End Workflow

```text
Olist CSV Files
      |
      v
Source File Validation
      |
      v
Raw Data Ingestion
      |
      v
Raw Data Quality Validation
      |
      v
Bronze Ingestion
      |
      v
Silver Transformation
      |
      v
Gold Transformation
      |
      v
PostgreSQL Warehouse Loading
      |
      v
dbt Model Execution
      |
      v
dbt Data Tests
      |
      v
Analytics Ready
```

## 3. Airflow Tasks

The Airflow DAG `datapulse_olist_pipeline` contains the following tasks:

| Order | Task | Responsibility |
|---|---|---|
| 1 | check_source_files | Check required source files |
| 2 | ingest_raw_data | Load source datasets |
| 3 | validate_raw_data | Validate raw data |
| 4 | bronze_ingestion | Create Bronze datasets |
| 5 | silver_transformation | Clean and standardize data |
| 6 | gold_transformation | Generate analytical datasets |
| 7 | load_analytics_warehouse | Load Gold data into PostgreSQL |
| 8 | dbt_run | Execute dbt transformations |
| 9 | dbt_test | Execute dbt tests |

## 4. Bronze Processing

The Bronze layer:
- Reads source CSV files in chunks.
- Converts data into Parquet format.
- Calculates SHA256 checksums.
- Tracks ingestion metadata.
- Skips unchanged datasets when possible.

## 5. Silver Processing

The Silver layer:
- Standardizes text values.
- Converts columns to appropriate data types.
- Removes duplicate records.
- Validates identifiers.
- Separates invalid records.

## 6. Gold Processing

The Gold layer creates five analytical datasets:

- fact_orders
- customer_lifetime_value
- seller_performance
- daily_revenue
- dim_customers

These datasets are used by the analytics warehouse, API, and dashboard.

## 7. PySpark Processing

DataPulse also contains PySpark implementations of Silver and Gold transformations.

The PySpark outputs are compared against the Pandas outputs to validate consistency.

## 8. Warehouse Loading

Gold datasets are loaded into PostgreSQL.

The project maintains:
- `analytics` schema for the Pandas Gold outputs.
- `analytics_spark` schema for the Spark Gold outputs.

## 9. dbt Processing

dbt manages staging, intermediate, and analytical models.

The project currently contains:
- 8 dbt models.
- 5 configured sources.
- 24 data tests.

## 10. Reliability

The pipeline includes retries, validation, ingestion metadata, and automated tests.

A separate reconciliation process compares row counts across the processing engines and warehouse outputs.

## 11. Schedule

The current DAG schedule is:

`0 2 * * *`

This represents a daily schedule at 02:00 in the configured Airflow timezone.

