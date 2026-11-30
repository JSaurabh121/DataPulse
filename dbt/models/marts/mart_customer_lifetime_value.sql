
SELECT
    customer_unique_id,
    total_orders,
    lifetime_revenue,
    average_order_value,
    first_purchase,
    last_purchase
FROM {{ ref('int_customer_orders') }}
