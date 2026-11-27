SELECT
    order_id,
    customer_id,
    status,
    total_amount
FROM {{ ref('stg_orders') }}
WHERE total_amount < 0
