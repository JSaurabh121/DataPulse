
SELECT
    order_id,
    customer_id,
    customer_unique_id,
    order_status,
    order_purchase_timestamp,
    purchase_date,
    customer_city,
    customer_state,
    item_count,
    item_gross_revenue,
    freight_total,
    distinct_sellers,
    total_payment_value,
    payment_count,
    payment_types,
    delivered_revenue,
    is_delivered
FROM {{ source('warehouse', 'fact_orders') }}
