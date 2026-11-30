
SELECT
    purchase_date,
    delivered_orders,
    revenue,
    item_revenue,
    freight_revenue,
    unique_customers
FROM {{ source('warehouse', 'daily_revenue') }}
