SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
INSERT INTO order_inputs VALUES
    ('e3', 'ord-00000001', 'cus-000001', 'paid', 15000.00);
UPDATE orders_current SET order_status = 'paid', last_event_id = 'e3'
WHERE order_id = 'ord-00000001';
