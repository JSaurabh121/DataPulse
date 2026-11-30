
WITH pandas_counts AS (
    SELECT
        'fact_orders' AS table_name,
        COUNT(*) AS pandas_rows
    FROM {{ source('warehouse', 'fact_orders') }}

    UNION ALL

    SELECT
        'customer_lifetime_value',
        COUNT(*)
    FROM {{ source('warehouse', 'customer_lifetime_value') }}

    UNION ALL

    SELECT
        'seller_performance',
        COUNT(*)
    FROM {{ source('warehouse', 'seller_performance') }}

    UNION ALL

    SELECT
        'daily_revenue',
        COUNT(*)
    FROM {{ source('warehouse', 'daily_revenue') }}

    UNION ALL

    SELECT
        'dim_customers',
        COUNT(*)
    FROM {{ source('warehouse', 'dim_customers') }}
),

spark_counts AS (
    SELECT
        'fact_orders' AS table_name,
        COUNT(*) AS spark_rows
    FROM {{ source('warehouse_spark', 'fact_orders') }}

    UNION ALL

    SELECT
        'customer_lifetime_value',
        COUNT(*)
    FROM {{ source('warehouse_spark', 'customer_lifetime_value') }}

    UNION ALL

    SELECT
        'seller_performance',
        COUNT(*)
    FROM {{ source('warehouse_spark', 'seller_performance') }}

    UNION ALL

    SELECT
        'daily_revenue',
        COUNT(*)
    FROM {{ source('warehouse_spark', 'daily_revenue') }}

    UNION ALL

    SELECT
        'dim_customers',
        COUNT(*)
    FROM {{ source('warehouse_spark', 'dim_customers') }}
)

SELECT
    p.table_name,
    p.pandas_rows,
    s.spark_rows,
    p.pandas_rows - s.spark_rows AS row_difference,
    CASE
        WHEN p.pandas_rows = s.spark_rows THEN 'MATCH'
        ELSE 'MISMATCH'
    END AS reconciliation_status

FROM pandas_counts p
JOIN spark_counts s
    ON p.table_name = s.table_name
