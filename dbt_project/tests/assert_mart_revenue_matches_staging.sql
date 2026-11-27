WITH mart_rev AS (
    SELECT toFloat64(coalesce(sum(gross_revenue), 0)) AS total_rev
    FROM {{ ref('mart_realtime_sales_hourly') }}
),
stg_rev AS (
    SELECT toFloat64(coalesce(sum(total_amount), 0)) AS total_rev
    FROM {{ ref('stg_orders') }}
)
SELECT
    mart_rev.total_rev AS mart_total_revenue,
    stg_rev.total_rev AS staging_total_revenue,
    abs(mart_rev.total_rev - stg_rev.total_rev) AS abs_diff
FROM mart_rev
CROSS JOIN stg_rev
WHERE abs(mart_rev.total_rev - stg_rev.total_rev) > 0.01
