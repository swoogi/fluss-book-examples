SET 'sql-client.execution.result-mode' = 'tableau';
SET 'sql-client.display.max-column-width' = '32';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '1';
SET 'table.exec.resource.default-parallelism' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
USE commerce;
SELECT event_id, order_id, customer_id, order_version,
       DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time,
       order_status, amount, _log_offset
FROM order_events_log$changelog ORDER BY _log_offset;
SELECT order_id, customer_id, order_status, amount, last_event_id,
       order_version,
       DATE_FORMAT(last_event_time, 'yyyy-MM-dd HH:mm:ss.SSS') AS last_event_time
FROM orders_latest ORDER BY order_id;
-- tag::b2-observe-progress[]
SELECT order_id, processed_count, sum_order_version, last_offset
FROM order_progress ORDER BY order_id;
-- end::b2-observe-progress[]
