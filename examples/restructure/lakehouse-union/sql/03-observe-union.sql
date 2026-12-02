SET 'execution.runtime-mode' = 'batch';
SET 'table.local-time-zone' = 'UTC';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.display.max-column-width' = '100';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;

-- tag::d2-union-read[]
SELECT order_id, customer_id, order_status, amount, last_event_id,
       order_version, last_event_time
FROM orders_latest
ORDER BY order_id;
-- end::d2-union-read[]
