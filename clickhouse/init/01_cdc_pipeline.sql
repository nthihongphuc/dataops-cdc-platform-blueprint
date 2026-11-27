CREATE DATABASE IF NOT EXISTS retail_cdc;
CREATE DATABASE IF NOT EXISTS retail_mart;

-- =============================================================================
-- 1. CUSTOMERS CDC PIPELINE (Redpanda -> Kafka Engine -> MV -> ReplacingMergeTree)
-- =============================================================================
CREATE TABLE IF NOT EXISTS retail_cdc.kafka_customers
(
    customer_id Int64,
    customer_code String,
    full_name String,
    email String,
    segment String,
    country_code String,
    created_at String,
    updated_at String,
    __op String,
    __deleted String,
    __source_ts_ms Nullable(UInt64),
    __source_lsn Nullable(UInt64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'retail_cdc.public.customers',
    kafka_group_name = 'ch_retail_cdc_customers_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    kafka_poll_timeout_ms = 500,
    kafka_flush_interval_ms = 500;

CREATE TABLE IF NOT EXISTS retail_cdc.raw_customers_cdc
(
    customer_id Int64,
    customer_code String,
    full_name String,
    email String,
    segment LowCardinality(String),
    country_code LowCardinality(String),
    created_at DateTime64(6, 'UTC'),
    updated_at DateTime64(6, 'UTC'),
    _op LowCardinality(String),
    _is_deleted UInt8,
    _source_ts_ms UInt64,
    _source_lsn UInt64,
    _version UInt64,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY (customer_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS retail_cdc.mv_customers_cdc
TO retail_cdc.raw_customers_cdc
AS
SELECT
    customer_id,
    customer_code,
    full_name,
    email,
    segment,
    country_code,
    parseDateTime64BestEffort(created_at, 6, 'UTC') AS created_at,
    parseDateTime64BestEffort(updated_at, 6, 'UTC') AS updated_at,
    if(__op = '', 'r', __op) AS _op,
    if(__deleted = 'true' OR __op = 'd', toUInt8(1), toUInt8(0)) AS _is_deleted,
    toUInt64(coalesce(__source_ts_ms, 0)) AS _source_ts_ms,
    toUInt64(coalesce(__source_lsn, 0)) AS _source_lsn,
    if(
        __op = 'r' OR __op = '',
        toUInt64(coalesce(__source_lsn, 0)),
        bitShiftLeft(toUInt64(1), 62) + if(
            coalesce(__source_lsn, 0) > 0,
            toUInt64(coalesce(__source_lsn, 0)),
            toUInt64(coalesce(__source_ts_ms, 0))
        )
    ) AS _version,
    now64(3) AS _ingested_at
FROM retail_cdc.kafka_customers;

-- =============================================================================
-- 2. PRODUCTS CDC PIPELINE
-- =============================================================================
CREATE TABLE IF NOT EXISTS retail_cdc.kafka_products
(
    product_id Int64,
    sku String,
    product_name String,
    category String,
    unit_price Decimal(12, 2),
    is_active Bool,
    created_at String,
    updated_at String,
    __op String,
    __deleted String,
    __source_ts_ms Nullable(UInt64),
    __source_lsn Nullable(UInt64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'retail_cdc.public.products',
    kafka_group_name = 'ch_retail_cdc_products_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    kafka_poll_timeout_ms = 500,
    kafka_flush_interval_ms = 500;

CREATE TABLE IF NOT EXISTS retail_cdc.raw_products_cdc
(
    product_id Int64,
    sku String,
    product_name String,
    category LowCardinality(String),
    unit_price Decimal(12, 2),
    is_active Bool,
    created_at DateTime64(6, 'UTC'),
    updated_at DateTime64(6, 'UTC'),
    _op LowCardinality(String),
    _is_deleted UInt8,
    _source_ts_ms UInt64,
    _source_lsn UInt64,
    _version UInt64,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY (product_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS retail_cdc.mv_products_cdc
TO retail_cdc.raw_products_cdc
AS
SELECT
    product_id,
    sku,
    product_name,
    category,
    unit_price,
    is_active,
    parseDateTime64BestEffort(created_at, 6, 'UTC') AS created_at,
    parseDateTime64BestEffort(updated_at, 6, 'UTC') AS updated_at,
    if(__op = '', 'r', __op) AS _op,
    if(__deleted = 'true' OR __op = 'd', toUInt8(1), toUInt8(0)) AS _is_deleted,
    toUInt64(coalesce(__source_ts_ms, 0)) AS _source_ts_ms,
    toUInt64(coalesce(__source_lsn, 0)) AS _source_lsn,
    if(
        __op = 'r' OR __op = '',
        toUInt64(coalesce(__source_lsn, 0)),
        bitShiftLeft(toUInt64(1), 62) + if(
            coalesce(__source_lsn, 0) > 0,
            toUInt64(coalesce(__source_lsn, 0)),
            toUInt64(coalesce(__source_ts_ms, 0))
        )
    ) AS _version,
    now64(3) AS _ingested_at
FROM retail_cdc.kafka_products;

-- =============================================================================
-- 3. ORDERS CDC PIPELINE
-- =============================================================================
CREATE TABLE IF NOT EXISTS retail_cdc.kafka_orders
(
    order_id Int64,
    customer_id Int64,
    status String,
    currency String,
    total_amount Decimal(12, 2),
    order_ts String,
    updated_at String,
    __op String,
    __deleted String,
    __source_ts_ms Nullable(UInt64),
    __source_lsn Nullable(UInt64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'retail_cdc.public.orders',
    kafka_group_name = 'ch_retail_cdc_orders_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    kafka_poll_timeout_ms = 500,
    kafka_flush_interval_ms = 500;

CREATE TABLE IF NOT EXISTS retail_cdc.raw_orders_cdc
(
    order_id Int64,
    customer_id Int64,
    status LowCardinality(String),
    currency LowCardinality(String),
    total_amount Decimal(12, 2),
    order_ts DateTime64(6, 'UTC'),
    updated_at DateTime64(6, 'UTC'),
    _op LowCardinality(String),
    _is_deleted UInt8,
    _source_ts_ms UInt64,
    _source_lsn UInt64,
    _version UInt64,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(order_ts)
ORDER BY (order_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS retail_cdc.mv_orders_cdc
TO retail_cdc.raw_orders_cdc
AS
SELECT
    order_id,
    customer_id,
    status,
    currency,
    total_amount,
    parseDateTime64BestEffort(order_ts, 6, 'UTC') AS order_ts,
    parseDateTime64BestEffort(updated_at, 6, 'UTC') AS updated_at,
    if(__op = '', 'r', __op) AS _op,
    if(__deleted = 'true' OR __op = 'd', toUInt8(1), toUInt8(0)) AS _is_deleted,
    toUInt64(coalesce(__source_ts_ms, 0)) AS _source_ts_ms,
    toUInt64(coalesce(__source_lsn, 0)) AS _source_lsn,
    if(
        __op = 'r' OR __op = '',
        toUInt64(coalesce(__source_lsn, 0)),
        bitShiftLeft(toUInt64(1), 62) + if(
            coalesce(__source_lsn, 0) > 0,
            toUInt64(coalesce(__source_lsn, 0)),
            toUInt64(coalesce(__source_ts_ms, 0))
        )
    ) AS _version,
    now64(3) AS _ingested_at
FROM retail_cdc.kafka_orders;

-- =============================================================================
-- 4. ORDER ITEMS CDC PIPELINE
-- =============================================================================
CREATE TABLE IF NOT EXISTS retail_cdc.kafka_order_items
(
    order_item_id Int64,
    order_id Int64,
    product_id Int64,
    quantity Int32,
    unit_price Decimal(12, 2),
    line_total Decimal(12, 2),
    created_at String,
    __op String,
    __deleted String,
    __source_ts_ms Nullable(UInt64),
    __source_lsn Nullable(UInt64)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'retail_cdc.public.order_items',
    kafka_group_name = 'ch_retail_cdc_order_items_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10,
    kafka_poll_timeout_ms = 500,
    kafka_flush_interval_ms = 500;

CREATE TABLE IF NOT EXISTS retail_cdc.raw_order_items_cdc
(
    order_item_id Int64,
    order_id Int64,
    product_id Int64,
    quantity Int32,
    unit_price Decimal(12, 2),
    line_total Decimal(12, 2),
    created_at DateTime64(6, 'UTC'),
    _op LowCardinality(String),
    _is_deleted UInt8,
    _source_ts_ms UInt64,
    _source_lsn UInt64,
    _version UInt64,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version)
ORDER BY (order_item_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS retail_cdc.mv_order_items_cdc
TO retail_cdc.raw_order_items_cdc
AS
SELECT
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    line_total,
    parseDateTime64BestEffort(created_at, 6, 'UTC') AS created_at,
    if(__op = '', 'r', __op) AS _op,
    if(__deleted = 'true' OR __op = 'd', toUInt8(1), toUInt8(0)) AS _is_deleted,
    toUInt64(coalesce(__source_ts_ms, 0)) AS _source_ts_ms,
    toUInt64(coalesce(__source_lsn, 0)) AS _source_lsn,
    if(
        __op = 'r' OR __op = '',
        toUInt64(coalesce(__source_lsn, 0)),
        bitShiftLeft(toUInt64(1), 62) + if(
            coalesce(__source_lsn, 0) > 0,
            toUInt64(coalesce(__source_lsn, 0)),
            toUInt64(coalesce(__source_ts_ms, 0))
        )
    ) AS _version,
    now64(3) AS _ingested_at
FROM retail_cdc.kafka_order_items;
