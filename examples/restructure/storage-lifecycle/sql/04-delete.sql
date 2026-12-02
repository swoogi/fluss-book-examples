SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- Explicit SQL deletion; e1/e3 remain in the original append-only input table.
DELETE FROM orders_current WHERE order_id = 'ord-00000001';
