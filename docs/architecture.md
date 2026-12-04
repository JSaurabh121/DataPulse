# DataPulse — System Architecture

## 1. Overview

DataPulse is an end-to-end e-commerce data engineering and analytics platform built using the Brazilian Olist e-commerce dataset.

The platform processes raw transactional data through ingestion, transformation, validation, warehousing, and analytics. It also provides REST APIs, an interactive dashboard, and an AI-powered natural-language analytics interface.

## 2. High-Level Architecture

```text
                 OLIST CSV DATA
                       |
                       v
              PYTHON INGESTION
                       |
                       v
                APACHE AIRFLOW
                       |
                       v
              BRONZE DATA LAYER
                       |
                       v
              SILVER DATA LAYER
                       |
                       v
               GOLD DATA LAYER
                       |
                       v
              POSTGRESQL WAREHOUSE
                       |
                       v
                    DBT
                       |
             +---------+---------+
             |                   |
             v                   v
          FASTAPI             STREAMLIT
             |                   |
             v                   v
          API USERS          DASHBOARD
             |
             v
       LANGCHAIN AI ASSISTANT
             |
             v
       NATURAL LANGUAGE SQL
```

## 3. Technology Stack

| Layer | Technology |
|---|---|
| Programming | Python |
| Dependency management | uv |
| Data ingestion | Pandas, Python |
| Orchestration | Apache Airflow |
| Distributed processing | Apache Spark |
| Storage format | Apache Parquet |
| Data warehouse | PostgreSQL |
| Transformation | dbt |
| Backend | FastAPI |
| Frontend | Streamlit |
| AI integration | LangChain |
| SQL safety | SQLGlot |
| Containerization | Docker |
| Testing | Pytest |
| CI/CD | GitHub Actions |
| Cloud target | AWS |

## 4. Data Processing Layers

### Bronze

The Bronze layer stores ingested source data in Parquet format.

Responsibilities:
- Read raw CSV files in chunks.
- Generate file checksums.
- Support incremental ingestion.
- Maintain ingestion metadata.
- Preserve source data.

### Silver

The Silver layer contains cleaned and standardized datasets.

Responsibilities:
- Handle missing values.
- Normalize strings.
- Convert data types.
- Remove duplicate records.
- Validate primary keys.
- Separate invalid records.

### Gold

The Gold layer contains business-ready analytical datasets.

Five analytical tables are produced:

1. `fact_orders`
2. `customer_lifetime_value`
3. `seller_performance`
4. `daily_revenue`
5. `dim_customers`

## 5. Data Processing Engines

DataPulse includes both Pandas-based and PySpark-based transformation implementations.

The two implementations allow comparison of output consistency and processing approaches.

A reconciliation module compares row counts across:
- Pandas Gold Parquet.
- PySpark Gold Parquet.
- PostgreSQL analytics schema.
- PostgreSQL Spark analytics schema.

## 6. Warehouse and Analytics

PostgreSQL stores the analytical datasets in dedicated schemas.

dbt manages analytical transformations, model dependencies, and data tests.

## 7. API and Dashboard

FastAPI exposes analytics through REST endpoints.

Streamlit provides an interactive interface for:
- Revenue analytics.
- Customer analytics.
- Seller analytics.
- Order exploration.
- Geographical analysis.

## 8. AI Assistant

The AI assistant is designed to answer analytical questions using natural language.

Its intended workflow:

1. Receive a natural-language question.
2. Inspect the available analytics schema.
3. Generate SQL.
4. Validate SQL using SQLGlot.
5. Execute approved read-only queries.
6. Return analytical results.

The SQL safety layer restricts access to approved analytics tables and limits query results.

## 9. Reliability and Quality

DataPulse includes:
- Ingestion validation.
- Data-quality checks.
- SQL safety validation.
- Unit tests.
- API tests.
- Cross-engine reconciliation.
- GitHub Actions CI validation.

## 10. Deployment

DataPulse is deployed on AWS EC2 using Docker Compose. The deployment includes Apache Airflow, PostgreSQL, FastAPI, and Streamlit. Amazon S3 stores cloud data lake outputs, with EC2 IAM role-based access. Application services are accessed through SSH tunnelling, with ports bound to localhost.
