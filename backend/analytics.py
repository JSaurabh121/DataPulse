
from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import inspect, text
from sqlalchemy.exc import SQLAlchemyError

from backend.database import engine


router = APIRouter(prefix="/api/v1", tags=["Analytics"])

ALLOWED_TABLES = {
    "fact_orders",
    "customer_lifetime_value",
    "seller_performance",
    "daily_revenue",
    "dim_customers",
}


def fetch_rows(sql, params=None):
    try:
        with engine.connect() as connection:
            result = connection.execute(text(sql), params or {})
            return [dict(row) for row in result.mappings().all()]

    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Database query failed: {str(exc)}",
        ) from exc


def get_table_columns(table_name):
    if table_name not in ALLOWED_TABLES:
        raise HTTPException(
            status_code=404,
            detail="Analytics table not found",
        )

    inspector = inspect(engine)

    if not inspector.has_table(table_name, schema="analytics"):
        raise HTTPException(
            status_code=404,
            detail="Analytics table not found",
        )

    return inspector.get_columns(table_name, schema="analytics")


@router.get("/tables")
def get_tables():
    inspector = inspect(engine)

    available_tables = [
        table_name
        for table_name in sorted(ALLOWED_TABLES)
        if inspector.has_table(table_name, schema="analytics")
    ]

    return {
        "schema": "analytics",
        "tables": available_tables,
        "count": len(available_tables),
    }


@router.get("/overview")
def get_overview():
    queries = {
        "total_orders": """
            SELECT COUNT(*) AS value
            FROM analytics.fact_orders
        """,
        "total_customers": """
            SELECT COUNT(*) AS value
            FROM analytics.dim_customers
        """,
        "total_sellers": """
            SELECT COUNT(*) AS value
            FROM analytics.seller_performance
        """,
        "total_revenue": """
            SELECT COALESCE(SUM(lifetime_value), 0) AS value
            FROM analytics.customer_lifetime_value
        """,
    }

    overview = {}

    for key, query in queries.items():
        result = fetch_rows(query)
        overview[key] = result[0]["value"] if result else 0

    return overview


@router.get("/analytics/{table_name}/columns")
def get_analytics_columns(table_name: str):
    columns = get_table_columns(table_name)

    return {
        "table": table_name,
        "columns": [
            {
                "name": column["name"],
                "type": str(column["type"]),
                "nullable": column["nullable"],
            }
            for column in columns
        ],
    }


@router.get("/analytics/{table_name}")
def get_analytics_table(
    table_name: str,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
):
    get_table_columns(table_name)

    rows = fetch_rows(
        f"""
        SELECT *
        FROM analytics."{table_name}"
        LIMIT :limit OFFSET :offset
        """,
        {"limit": limit, "offset": offset},
    )

    count_result = fetch_rows(
        f'SELECT COUNT(*) AS total FROM analytics."{table_name}"'
    )

    return {
        "table": table_name,
        "total_records": count_result[0]["total"],
        "limit": limit,
        "offset": offset,
        "data": rows,
    }


@router.get("/orders/recent")
def get_recent_orders(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    search: str | None = None,
    status: str | None = None,
):
    offset = (page - 1) * page_size

    conditions = []
    params = {
        "limit": page_size,
        "offset": offset,
    }

    if search and search.strip():
        conditions.append("CAST(order_id AS TEXT) ILIKE :search")
        params["search"] = f"%{search.strip()}%"

    if status and status.strip():
        conditions.append("order_status = :status")
        params["status"] = status.strip()

    where_clause = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    rows = fetch_rows(
        f"""
        SELECT
            order_id,
            customer_id,
            order_status,
            order_purchase_timestamp
        FROM analytics.fact_orders
        {where_clause}
        ORDER BY order_purchase_timestamp DESC NULLS LAST
        LIMIT :limit OFFSET :offset
        """,
        params,
    )

    count_params = {
        key: value
        for key, value in params.items()
        if key not in {"limit", "offset"}
    }

    total = fetch_rows(
        f"""
        SELECT COUNT(*) AS total
        FROM analytics.fact_orders
        {where_clause}
        """,
        count_params,
    )[0]["total"]

    return {
        "page": page,
        "page_size": page_size,
        "total_records": total,
        "total_pages": (total + page_size - 1) // page_size,
        "data": rows,
    }


@router.get("/customers/top")
def get_top_customers(
    limit: int = Query(default=10, ge=1, le=100),
):
    return fetch_rows(
        """
        SELECT *
        FROM analytics.customer_lifetime_value
        ORDER BY lifetime_value DESC NULLS LAST
        LIMIT :limit
        """,
        {"limit": limit},
    )


@router.get("/sellers/top")
def get_top_sellers(
    limit: int = Query(default=10, ge=1, le=100),
):
    return fetch_rows(
        """
        SELECT *
        FROM analytics.seller_performance
        ORDER BY item_revenue DESC NULLS LAST
        LIMIT :limit
        """,
        {"limit": limit},
    )


@router.get("/revenue/daily")
def get_daily_revenue(
    limit: int = Query(default=1000, ge=1, le=5000),
):
    return fetch_rows(
        """
        SELECT *
        FROM analytics.daily_revenue
        ORDER BY 1
        LIMIT :limit
        """,
        {"limit": limit},
    )


@router.get("/geography/customers")
def get_customer_geography():
    return fetch_rows(
        """
        SELECT
            customer_state,
            customer_city,
            COUNT(*) AS customer_count
        FROM analytics.dim_customers
        GROUP BY customer_state, customer_city
        ORDER BY customer_count DESC
        LIMIT 1000
        """
    )


@router.get("/geography/sellers")
def get_seller_geography():
    return fetch_rows(
        """
        SELECT
            seller_state,
            seller_city,
            COUNT(*) AS seller_count
        FROM analytics.seller_performance
        GROUP BY seller_state, seller_city
        ORDER BY seller_count DESC
        LIMIT 1000
        """
    )
