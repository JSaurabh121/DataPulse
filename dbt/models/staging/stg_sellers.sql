
SELECT
    seller_id,
    seller_city,
    seller_state,
    delivered_orders,
    items_sold,
    item_revenue,
    freight_revenue,
    average_item_price
FROM {{ source('warehouse', 'seller_performance') }}
