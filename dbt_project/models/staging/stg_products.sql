WITH ranked AS (
    SELECT
        product_id,
        sku,
        product_name,
        category,
        unit_price,
        is_active,
        created_at,
        updated_at,
        _op,
        _is_deleted,
        _source_ts_ms,
        _source_lsn,
        _version,
        _ingested_at,
        row_number() OVER (
            PARTITION BY product_id
            ORDER BY _version DESC, _ingested_at DESC
        ) AS _rn
    FROM {{ source('retail_cdc', 'raw_products_cdc') }}
)
SELECT
    product_id,
    sku,
    product_name,
    category,
    unit_price,
    is_active,
    created_at,
    updated_at,
    _op AS last_cdc_op,
    _source_ts_ms AS last_source_ts_ms,
    _source_lsn AS last_source_lsn,
    _ingested_at AS last_ingested_at
FROM ranked
WHERE _rn = 1
  AND _is_deleted = 0
