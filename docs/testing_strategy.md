# DataPulse — Testing Strategy

## 1. Overview

DataPulse uses automated testing to validate application behavior, SQL safety, data quality, and API functionality.

The testing framework is Pytest.

## 2. Testing Categories

### Unit Testing

Tests individual components independently.

Examples:
- SQL validation.
- Data-quality rules.
- Gold table configuration.
- Data reconciliation logic.

### API Testing

Tests FastAPI endpoints and response behavior.

Coverage includes:
- Root endpoint.
- OpenAPI documentation.
- Analytics table endpoints.
- Column metadata.
- Invalid table handling.
- Error responses.

### Data Quality Testing

Validates the integrity of processed datasets.

Checks include:
- Missing identifiers.
- Duplicate records.
- Invalid relationships.
- Non-negative financial values.
- Valid order statuses.

### SQL Safety Testing

The AI assistant uses SQLGlot to validate generated SQL before execution.

Security checks include:
- Allowing SELECT queries.
- Restricting access to approved analytics tables.
- Blocking dangerous SQL operations.
- Rejecting unauthorized functions.
- Enforcing query result limits.

### dbt Testing

dbt tests validate analytical models and configured sources.

The project includes 24 configured tests.

### Cross-Engine Reconciliation

The reconciliation module compares row counts across:
- Pandas Gold Parquet.
- PySpark Gold Parquet.
- PostgreSQL analytics.
- PostgreSQL Spark analytics.

## 3. Running Tests

Run the complete test suite:

```powershell
uv run python -m pytest tests/ -v
```

Run API tests:

```powershell
uv run python -m pytest tests/test_api.py -v
```

Run SQL safety tests:

```powershell
uv run python -m pytest tests/test_sql_guard.py -v
```

Run data reconciliation:

```powershell
uv run python -m quality.reconciliation
```

Run dbt tests:

```powershell
uv run dbt test --project-dir dbt --profiles-dir dbt
```

## 4. Continuous Integration

GitHub Actions automatically validates the repository when changes are pushed or pull requests are created.

Current CI checks include:
- Dependency installation.
- Python syntax compilation.
- dbt project parsing.

## 5. Test Results

Test results should be recorded after executing the corresponding commands.

Do not report unexecuted tests as passed.
