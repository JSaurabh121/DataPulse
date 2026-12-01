# DataPulse — Deployment Guide

## 1. Development Environment

DataPulse is currently developed and tested locally on Windows using:

- Python 3.13
- uv
- Docker Desktop
- PostgreSQL 16
- Apache Airflow 3.3.1
- Apache Spark 4.0.1
- Java 21

## 2. Prerequisites

Install:
- Python
- uv
- Docker Desktop
- Git
- Java (for local PySpark execution)
- Hadoop Windows binaries (for local Windows Spark execution)

## 3. Clone the Repository

```powershell
git clone YOUR_GITHUB_REPOSITORY_URL
cd DataPulse
```

## 4. Install Dependencies

```powershell
uv sync
```

## 5. Environment Configuration

Create a `.env` file in the project root.

Configure the required environment variables using your own credentials:

```env
DATABASE_URL=postgresql+psycopg2://YOUR_USER:YOUR_PASSWORD@localhost:5432/YOUR_DATABASE
```

Never commit `.env` or credentials to GitHub.

## 6. Start Docker Services

```powershell
docker compose up -d --build
```

Check running containers:

```powershell
docker ps
```

## 7. Access Airflow

Open:

http://localhost:8080

Enable and execute the `datapulse_olist_pipeline` DAG.

## 8. Run the FastAPI Backend

```powershell
uv run uvicorn backend.main:app --reload
```

API:

http://127.0.0.1:8000

Interactive API documentation:

http://127.0.0.1:8000/docs

## 9. Run the Streamlit Dashboard

In another terminal:

```powershell
uv run streamlit run frontend/dashboard.py
```

Dashboard:

http://localhost:8501

## 10. Run PySpark Jobs

Configure Java, Hadoop, and Python environment variables for your local machine before running the Spark jobs.

Example:

```powershell
uv run python -m spark.jobs.silver.silver_transformation_spark
uv run python -m spark.jobs.gold.gold_transformation_spark
```

## 11. AWS Deployment

AWS deployment is a planned extension.

Potential AWS services:
- Amazon S3 for data lake storage.
- AWS Glue or EMR for distributed processing.
- Amazon RDS for PostgreSQL.
- Amazon MWAA for managed Airflow.
- Amazon CloudWatch for monitoring.

These services are proposed deployment options, not currently deployed infrastructure.
