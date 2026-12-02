
from fastapi.testclient import TestClient

from backend.main import app

client = TestClient(app)


def test_root_endpoint():
    response = client.get("/")

    assert response.status_code == 200

    data = response.json()

    assert data["project"] == "DataPulse"
    assert data["docs"] == "/docs"


def test_openapi_documentation():
    response = client.get("/openapi.json")

    assert response.status_code == 200

    schema = response.json()

    assert "DataPulse API" in schema["info"]["title"]


def test_invalid_analytics_table():
    response = client.get("/api/v1/analytics/invalid_table")

    assert response.status_code == 404
    assert response.json()["detail"] == "Analytics table not found"


def test_invalid_columns_table():
    response = client.get("/api/v1/analytics/invalid_table/columns")

    assert response.status_code == 404
    assert response.json()["detail"] == "Analytics table not found"


def test_analytics_endpoints_registered():
    response = client.get("/openapi.json")
    paths = response.json()["paths"]

    assert "/api/v1/revenue/daily" in paths
    assert "/api/v1/customers/top" in paths
    assert "/api/v1/sellers/top" in paths
    assert "/api/v1/orders/recent" in paths
