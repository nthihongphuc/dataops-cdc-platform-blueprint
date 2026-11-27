--liquibase formatted sql

--changeset dataops:002-seed-initial-data
SET lock_timeout = '3s';

INSERT INTO public.customers (customer_id, customer_code, full_name, email, segment, country_code, created_at, updated_at)
VALUES
    (1, 'CUST-1001', 'Elena Vance',     'elena.vance@example.test',     'ENTERPRISE', 'US', NOW() - INTERVAL '12 days', NOW() - INTERVAL '1 day'),
    (2, 'CUST-1002', 'Marcus Chen',     'marcus.chen@example.test',     'GROWTH',     'SG', NOW() - INTERVAL '10 days', NOW() - INTERVAL '1 day'),
    (3, 'CUST-1003', 'Sofia Lindqvist', 'sofia.lindqvist@example.test', 'ENTERPRISE', 'DE', NOW() - INTERVAL '9 days',  NOW() - INTERVAL '1 day'),
    (4, 'CUST-1004', 'Liam OConnor',    'liam.oconnor@example.test',    'STANDARD',   'GB', NOW() - INTERVAL '7 days',  NOW() - INTERVAL '1 day'),
    (5, 'CUST-1005', 'Hana Takahashi',  'hana.takahashi@example.test',  'GROWTH',     'JP', NOW() - INTERVAL '5 days',  NOW() - INTERVAL '1 day'),
    (6, 'CUST-1006', 'Noah Patel',      'noah.patel@example.test',      'STANDARD',   'CA', NOW() - INTERVAL '3 days',  NOW() - INTERVAL '1 day')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO public.products (product_id, sku, product_name, category, unit_price, is_active, created_at, updated_at)
VALUES
    (101, 'SKU-NVME-2T',  'NVMe Gen5 SSD 2TB',          'Electronics', 229.00, TRUE, NOW() - INTERVAL '30 days', NOW() - INTERVAL '2 days'),
    (102, 'SKU-MECH-75',  'Compact Mechanical Keyboard','Electronics', 149.50, TRUE, NOW() - INTERVAL '28 days', NOW() - INTERVAL '2 days'),
    (103, 'SKU-MON-4K',   '27-inch 4K IPS Monitor',     'Electronics', 499.00, TRUE, NOW() - INTERVAL '25 days', NOW() - INTERVAL '2 days'),
    (104, 'SKU-DOCK-TB4', 'Thunderbolt 4 Pro Dock',     'Accessories', 189.00, TRUE, NOW() - INTERVAL '20 days', NOW() - INTERVAL '2 days'),
    (105, 'SKU-CHAIR-ER', 'Ergonomic Mesh Task Chair',  'Home',        380.00, TRUE, NOW() - INTERVAL '18 days', NOW() - INTERVAL '2 days'),
    (106, 'SKU-PACK-24L', 'Weatherproof Commuter Pack', 'Apparel',      95.00, TRUE, NOW() - INTERVAL '15 days', NOW() - INTERVAL '2 days')
ON CONFLICT (product_id) DO NOTHING;

INSERT INTO public.orders (order_id, customer_id, status, currency, total_amount, order_ts, updated_at)
VALUES
    (1001, 1, 'DELIVERED', 'USD',  957.00, NOW() - INTERVAL '5 hours', NOW() - INTERVAL '4 hours'),
    (1002, 1, 'PAID',      'USD',  378.50, NOW() - INTERVAL '3 hours', NOW() - INTERVAL '2 hours'),
    (1003, 2, 'SHIPPED',   'USD',  499.00, NOW() - INTERVAL '3 hours', NOW() - INTERVAL '2 hours'),
    (1004, 3, 'DELIVERED', 'USD', 1108.00, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '1 hour'),
    (1005, 4, 'PAID',      'USD',  244.50, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '1 hour'),
    (1006, 5, 'PENDING',   'USD',  380.00, NOW() - INTERVAL '1 hour',  NOW() - INTERVAL '30 minutes'),
    (1007, 2, 'CANCELLED', 'USD',   95.00, NOW() - INTERVAL '1 hour',  NOW() - INTERVAL '20 minutes'),
    (1008, 6, 'PAID',      'USD',  189.00, NOW() - INTERVAL '20 minutes', NOW() - INTERVAL '10 minutes')
ON CONFLICT (order_id) DO NOTHING;

INSERT INTO public.order_items (order_item_id, order_id, product_id, quantity, unit_price, line_total, created_at)
VALUES
    (5001, 1001, 101, 2, 229.00, 458.00, NOW() - INTERVAL '5 hours'),
    (5002, 1001, 103, 1, 499.00, 499.00, NOW() - INTERVAL '5 hours'),
    (5003, 1002, 101, 1, 229.00, 229.00, NOW() - INTERVAL '3 hours'),
    (5004, 1002, 102, 1, 149.50, 149.50, NOW() - INTERVAL '3 hours'),
    (5005, 1003, 103, 1, 499.00, 499.00, NOW() - INTERVAL '3 hours'),
    (5006, 1004, 103, 1, 499.00, 499.00, NOW() - INTERVAL '2 hours'),
    (5007, 1004, 101, 1, 229.00, 229.00, NOW() - INTERVAL '2 hours'),
    (5008, 1004, 105, 1, 380.00, 380.00, NOW() - INTERVAL '2 hours'),
    (5009, 1005, 102, 1, 149.50, 149.50, NOW() - INTERVAL '2 hours'),
    (5010, 1005, 106, 1,  95.00,  95.00, NOW() - INTERVAL '2 hours'),
    (5011, 1006, 105, 1, 380.00, 380.00, NOW() - INTERVAL '1 hour'),
    (5012, 1007, 106, 1,  95.00,  95.00, NOW() - INTERVAL '1 hour'),
    (5013, 1008, 104, 1, 189.00, 189.00, NOW() - INTERVAL '20 minutes')
ON CONFLICT (order_item_id) DO NOTHING;

SELECT setval(pg_get_serial_sequence('public.customers',   'customer_id'),   (SELECT COALESCE(MAX(customer_id),   1) FROM public.customers));
SELECT setval(pg_get_serial_sequence('public.products',    'product_id'),    (SELECT COALESCE(MAX(product_id),    1) FROM public.products));
SELECT setval(pg_get_serial_sequence('public.orders',      'order_id'),      (SELECT COALESCE(MAX(order_id),      1) FROM public.orders));
SELECT setval(pg_get_serial_sequence('public.order_items', 'order_item_id'), (SELECT COALESCE(MAX(order_item_id), 1) FROM public.order_items));

--rollback DELETE FROM public.order_items WHERE order_item_id BETWEEN 5001 AND 5013;
--rollback DELETE FROM public.orders      WHERE order_id      BETWEEN 1001 AND 1008;
--rollback DELETE FROM public.products    WHERE product_id    BETWEEN 101  AND 106;
--rollback DELETE FROM public.customers   WHERE customer_id   BETWEEN 1    AND 6;
