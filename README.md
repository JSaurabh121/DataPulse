# DataPulse — End-to-End E-Commerce Data Engineering Platform

<p align="center">
  <strong>A complete data engineering and analytics platform built using the Brazilian Olist e-commerce dataset.</strong>
</p>

<p align="center">
  Python · Apache Airflow · Apache Spark · PostgreSQL · dbt · FastAPI · Streamlit · LangChain · Docker
</p>

---

## Overview

**DataPulse** is an end-to-end data engineering platform designed to transform raw e-commerce data into reliable, analytics-ready datasets.

The platform implements a data pipeline covering ingestion, orchestration, medallion architecture, distributed processing, data warehousing, transformation, data quality, REST APIs, and interactive business intelligence.

It also includes an AI-assisted analytics component designed to let users explore business data through natural-language questions with SQL safety validation.

## Architecture

```text
                  OLIST DATASET
                       |
                       v
                PYTHON INGESTION
                       |
                       v
                 APACHE AIRFLOW
                       |
                       v
                 BRONZE LAYER
                       |
                       v
                 SILVER LAYER
                       |
                       v
                  GOLD LAYER
                       |
                       v
              POSTGRESQL WAREHOUSE
                       |
                       v
                      DBT
                       |
                +------+------+
                |             |
                v             v
              FASTAPI      STREAMLIT
                |
                v
           AI ANALYTICS
                |
                v
          NATURAL LANGUAGE
              TO SQL
```

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Dependency management | uv |
| Data ingestion | Pandas, PyArrow |
| Orchestration | Apache Airflow |
| Distributed processing | Apache Spark |
| Data lake | Parquet |
| Data warehouse | PostgreSQL |
| Transformations | dbt |
| Backend | FastAPI |
| Frontend | Streamlit |
| AI framework | LangChain |
| SQL validation | SQLGlot |
| Containerization | Docker |
| Testing | Pytest |
| CI/CD | GitHub Actions |
| Cloud infrastructure | AWS EC2, Amazon S3 |

## Key Features

### 1. Data Ingestion
- Processes multiple Olist CSV datasets.
- Supports chunk-based ingestion.
- Uses SHA256 checksums for source tracking.
- Maintains ingestion metadata.
- Supports incremental processing.

### 2. Medallion Architecture

**Bronze**
- Raw source data in Parquet format.
- Source checksums and ingestion tracking.

**Silver**
- Data cleaning and standardization.
- Type conversion and deduplication.
- Data validation and invalid-record handling.

**Gold**
- Business-ready analytical datasets.

### 3. Apache Airflow Orchestration
- Automated DAG execution.
- Task dependencies.
- Retry configuration.
- Pipeline monitoring.
- dbt integration.

### 4. Apache Spark
- PySpark Silver and Gold transformations.
- Local distributed processing.
- Comparison against Pandas outputs.

### 5. PostgreSQL Data Warehouse
Five main analytical datasets:

| Table | Purpose |
|---|---|
| fact_orders | Order-level analytics |
| customer_lifetime_value | Customer spending analysis |
| seller_performance | Seller performance metrics |
| daily_revenue | Daily revenue analytics |
| dim_customers | Customer dimension |

### 6. dbt Analytics
- Staging models.
- Intermediate transformations.
- Analytical marts.
- Source definitions.
- Automated data tests.

### 7. FastAPI Backend
REST API endpoints for:
- Platform health.
- Warehouse overview.
- Analytics tables.
- Column metadata.
- Revenue analytics.
- Customer analytics.
- Seller analytics.
- Recent orders.
- Geographical analytics.

Interactive API documentation is available through Swagger UI.

### 8. Streamlit Dashboard
Interactive business intelligence interface with:
- Overview KPIs.
- Revenue analytics.
- Customer analytics.
- Seller analytics.
- Order exploration.
- Geographical analysis.
- Interactive charts and CSV exports.

### 9. AI Analytics Assistant
Designed to support natural-language questions against approved analytics tables.

Includes:
- Database schema inspection.
- SQL generation through LangChain.
- SQLGlot validation.
- Read-only query execution.
- Query result limits.
- Statement timeouts.

**Note:** The AI model integration requires end-to-end live testing before being considered production-ready.

### 10. Data Quality and Reconciliation
- Raw data validation.
- Gold data validation.
- SQL safety tests.
- Pandas versus PySpark reconciliation.
- PostgreSQL warehouse reconciliation.

## Dataset

DataPulse uses the Brazilian E-Commerce Public Dataset by Olist.

Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

The dataset includes customer, order, seller, product, payment, review, and geolocation information.

The nine source datasets contain approximately 1.55 million records in total.

## Current Data Processing Results

| Analytical dataset | Records |
|---|---:|
| fact_orders | 99,441 |
| customer_lifetime_value | 93,358 |
| seller_performance | 2,970 |
| daily_revenue | 612 |
| dim_customers | 99,441 |

Pandas and PySpark Gold outputs have been compared, with matching row counts.

## Project Structure

```text
DataPulse/
├── .github/
│   └── workflows/
├── data/
│   ├── raw/
│   └── lake/
│       ├── bronze/
│       ├── silver/
│       └── gold/
├── ingestion/
├── orchestration/
│   └── dags/
├── quality/
├── spark/
│   └── jobs/
│       ├── bronze/
│       ├── silver/
│       └── gold/
├── dbt/
│   └── models/
│       ├── staging/
│       ├── intermediate/
│       └── marts/
├── warehouse/
├── backend/
├── frontend/
├── ai_assistant/
├── sql/
├── tests/
├── docs/
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

## Local Setup

### Prerequisites

- Python 3.13
- uv
- Docker Desktop
- Git
- Java and Hadoop binaries for local Windows Spark execution

### 1. Clone the Repository

```bash
git clone https://github.com/JSaurabh121/DataPulse.git
cd DataPulse
```

### 2. Install Dependencies

```bash
uv sync
```

### 3. Configure Environment Variables

Create a `.env` file in the project root.

```env
DATABASE_URL=postgresql+psycopg2://YOUR_USER:YOUR_PASSWORD@localhost:5432/YOUR_DATABASE
```

Add any optional AI provider configuration separately when setting up the AI assistant.

Never commit credentials or API keys.

### 4. Start Docker Services

```bash
docker compose up -d --build
```

### 5. Run the API

```bash
uv run uvicorn backend.main:app --reload
```

API: http://127.0.0.1:8000

Swagger UI: http://127.0.0.1:8000/docs

### 6. Run the Dashboard

```bash
uv run streamlit run frontend/dashboard.py
```

Dashboard: http://localhost:8501

### 7. Run the Test Suite

```bash
uv run python -m pytest tests/ -v
```

### 8. Run dbt

```bash
uv run dbt run --project-dir dbt --profiles-dir dbt
uv run dbt test --project-dir dbt --profiles-dir dbt
```

## Documentation

Detailed project documentation is available in the `docs/` directory:

- [System Architecture](docs/architecture.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Pipeline Workflow](docs/pipeline_workflow.md)
- [Testing Strategy](docs/testing_strategy.md)
- [Deployment Guide](docs/deployment_guide.md)
- [Interview Preparation](docs/interview_preparation.md)

## CI/CD

GitHub Actions provides automated repository validation.

Current checks include:
- Dependency installation.
- Python syntax compilation.
- dbt project parsing.

## Deployment and Validation

DataPulse is deployed on an AWS EC2 instance using Docker Compose.

- Amazon S3 stores the data lake layers.
- EC2 IAM role provides access to S3 without static AWS credentials.
- Apache Airflow orchestrates the end-to-end pipeline.
- PostgreSQL hosts the analytics warehouse.
- Application services are accessed through secure SSH tunnels.

### Verified Results

| Validation | Result |
|---|---:|
| Airflow pipeline tasks | 10 successful |
| dbt models | 9 successful |
| dbt data tests | 30 passed |
| Python tests | 27 passed |
| Olist source datasets | 9 |

The latest verified Airflow DAG run completed successfully, including ingestion, transformations, S3 upload, warehouse loading, and dbt validation.

## Future Enhancements

- Managed Airflow deployment.
- Cloud-based distributed processing.
- Streaming ingestion.
- Advanced pipeline monitoring.
- Production-ready AI analytics integration.

## Author

**DataPulse — Data Engineering Portfolio Project**

Built to demonstrate practical skills in modern data engineering, analytics engineering, backend development, and AI-assisted data exploration.

