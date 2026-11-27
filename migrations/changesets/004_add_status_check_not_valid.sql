--liquibase formatted sql

--changeset dataops:004-add-status-check-not-valid
SET lock_timeout = '3s';

ALTER TABLE public.orders
    ADD CONSTRAINT chk_orders_status_valid
    CHECK (status IN ('PENDING', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED'))
    NOT VALID;

ALTER TABLE public.orders
    VALIDATE CONSTRAINT chk_orders_status_valid;

ALTER TABLE public.orders
    ADD CONSTRAINT chk_orders_total_non_negative
    CHECK (total_amount >= 0)
    NOT VALID;

ALTER TABLE public.orders
    VALIDATE CONSTRAINT chk_orders_total_non_negative;

--rollback ALTER TABLE public.orders DROP CONSTRAINT IF EXISTS chk_orders_total_non_negative;
--rollback ALTER TABLE public.orders DROP CONSTRAINT IF EXISTS chk_orders_status_valid;
