
SELECT
    purchase_date,
    delivered_orders
FROM {{ ref('mart_daily_revenue') }}
WHERE
    delivered_orders <= 0
