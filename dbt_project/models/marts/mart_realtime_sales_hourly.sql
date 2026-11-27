{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by='(order_hour, status, currency)'
) }}

SELECT
    toStartOfHour(order_ts) AS order_hour,
    status,
    currency,
    count() AS order_count,
    uniqExact(customer_id) AS active_customers,
    toDecimal64(sum(total_amount), 2) AS gross_revenue,
    round(avg(toFloat64(total_amount)), 2) AS avg_order_value,
    max(last_ingested_at) AS mart_refreshed_at
FROM {{ ref('stg_orders') }}
GROUP BY
    order_hour,
    status,
    currency
