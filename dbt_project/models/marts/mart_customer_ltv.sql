{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(customer_id)'
) }}

WITH customer_orders AS (
    SELECT
        customer_id,
        count() AS total_order_count,
        countIf(status != 'CANCELLED') AS completed_order_count,
        toDecimal64(sumIf(total_amount, status != 'CANCELLED'), 2) AS total_spend,
        max(order_ts) AS last_order_ts
    FROM {{ ref('stg_orders') }}
    GROUP BY customer_id
)
SELECT
    c.customer_id,
    c.customer_code,
    c.full_name,
    c.segment,
    c.country_code,
    coalesce(o.total_order_count, toUInt64(0)) AS lifetime_orders,
    coalesce(o.completed_order_count, toUInt64(0)) AS non_cancelled_orders,
    coalesce(o.total_spend, toDecimal64(0, 2)) AS total_spend,
    multiIf(
        coalesce(o.total_spend, toDecimal64(0, 2)) >= toDecimal64(1000, 2), 'GOLD',
        coalesce(o.total_spend, toDecimal64(0, 2)) >= toDecimal64(300, 2), 'SILVER',
        'BRONZE'
    ) AS loyalty_tier,
    o.last_order_ts
FROM {{ ref('stg_customers') }} AS c
LEFT JOIN customer_orders AS o
    ON c.customer_id = o.customer_id
