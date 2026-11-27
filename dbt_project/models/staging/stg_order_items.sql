WITH ranked AS (
    SELECT
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        line_total,
        created_at,
        _op,
        _is_deleted,
        _source_ts_ms,
        _source_lsn,
        _version,
        _ingested_at,
        row_number() OVER (
            PARTITION BY order_item_id
            ORDER BY _version DESC, _ingested_at DESC
        ) AS _rn
    FROM {{ source('retail_cdc', 'raw_order_items_cdc') }}
)
SELECT
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    line_total,
    created_at,
    _op AS last_cdc_op,
    _source_ts_ms AS last_source_ts_ms,
    _source_lsn AS last_source_lsn,
    _ingested_at AS last_ingested_at
FROM ranked
WHERE _rn = 1
  AND _is_deleted = 0
