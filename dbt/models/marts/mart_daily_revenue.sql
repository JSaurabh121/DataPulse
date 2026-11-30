
SELECT
    purchase_date,
    COUNT(DISTINCT order_id) AS delivered_orders,
    SUM(delivered_revenue) AS total_revenue,
    SUM(item_gross_revenue) AS item_revenue,
    SUM(freight_total) AS freight_revenue,
    COUNT(DISTINCT customer_unique_id) AS unique_customers
FROM {{ ref('stg_fact_orders') }}
WHERE is_delivered = TRUE
GROUP BY purchase_date
