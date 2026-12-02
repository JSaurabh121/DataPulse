
from quality.gold_validation import (
    VALID_ORDER_STATUSES,
    TABLES,
    NON_NEGATIVE_COLUMNS,
)


def test_expected_gold_tables_are_configured():
    expected = {
        "fact_orders",
        "customer_lifetime_value",
        "seller_performance",
        "daily_revenue",
        "dim_customers",
    }

    assert set(TABLES.keys()) == expected


def test_primary_keys_are_configured():
    assert TABLES["fact_orders"] == "order_id"
    assert TABLES["customer_lifetime_value"] == "customer_unique_id"
    assert TABLES["seller_performance"] == "seller_id"
    assert TABLES["dim_customers"] == "customer_id"


def test_order_statuses_are_unique():
    assert len(VALID_ORDER_STATUSES) == len(set(VALID_ORDER_STATUSES))
    assert "delivered" in VALID_ORDER_STATUSES
    assert "canceled" in VALID_ORDER_STATUSES


def test_financial_metrics_are_configured():
    assert "lifetime_value" in NON_NEGATIVE_COLUMNS["customer_lifetime_value"]
    assert "item_revenue" in NON_NEGATIVE_COLUMNS["seller_performance"]
