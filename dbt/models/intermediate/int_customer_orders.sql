SELECT
    customer_unique_id,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(delivered_revenue) AS lifetime_revenue,
    AVG(delivered_revenue) AS average_order_value,
    MIN(order_purchase_timestamp) AS first_purchase,
    MAX(order_purchase_timestamp) AS last_purchase
FROM {{ ref('stg_fact_orders') }}
WHERE is_delivered = TRUE
  AND customer_unique_id IS NOT NULL
GROUP BY customer_unique_id
