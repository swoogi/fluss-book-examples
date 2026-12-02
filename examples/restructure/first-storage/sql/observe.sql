SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- tag::a2-observe-storage[]
SELECT event_id, order_id, order_status
FROM order_events_log ORDER BY event_id;
SELECT order_id, order_status, last_event_id
FROM orders_latest ORDER BY order_id;
SELECT order_id, order_status, last_event_id
FROM orders_latest WHERE order_id = 'ord-00000002';
-- end::a2-observe-storage[]
SELECT 'point_count' AS check_name, COUNT(*) AS observed_value
FROM orders_latest WHERE order_id = 'ord-00000002';
