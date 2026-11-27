--liquibase formatted sql

--changeset dataops:003-add-indexes-concurrently runInTransaction:false
SET lock_timeout = '3s';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_customer_status
    ON public.orders (customer_id, status);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_orders_order_ts_desc
    ON public.orders (order_ts DESC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_order_items_order_id
    ON public.order_items (order_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_order_items_product_id
    ON public.order_items (product_id);

--rollback DROP INDEX CONCURRENTLY IF EXISTS public.idx_order_items_product_id;
--rollback DROP INDEX CONCURRENTLY IF EXISTS public.idx_order_items_order_id;
--rollback DROP INDEX CONCURRENTLY IF EXISTS public.idx_orders_order_ts_desc;
--rollback DROP INDEX CONCURRENTLY IF EXISTS public.idx_orders_customer_status;
