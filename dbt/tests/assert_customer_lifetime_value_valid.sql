
SELECT
    customer_unique_id,
    total_orders,
    lifetime_revenue,
    average_order_value
FROM {{ ref('mart_customer_lifetime_value') }}
WHERE
    total_orders <= 0
    OR lifetime_revenue < 0
    OR average_order_value < 0
