SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- Two explicit SQL writes; they are not one atomic pipeline/transaction.
INSERT INTO order_inputs VALUES
    ('e1', 'ord-00000001', 'cus-000001', 'created', 15000.00);
INSERT INTO orders_current VALUES
    ('ord-00000001', 'cus-000001', 'created', 15000.00, 'e1');
