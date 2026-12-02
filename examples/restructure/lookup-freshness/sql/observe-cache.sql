SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
USE lookup_cache;
-- tag::b1-observe-customer[]
SELECT customer_id, customer_name, customer_tier,
       DATE_FORMAT(updated_at, 'yyyy-MM-dd HH:mm:ss.SSS') AS updated_at
FROM customers ORDER BY customer_id;
-- end::b1-observe-customer[]
-- tag::b1-observe-events[]
SELECT event_id, order_id, customer_id, order_version,
       DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time,
       order_status, amount
FROM order_events_log$changelog ORDER BY event_id;
-- end::b1-observe-events[]
-- tag::b1-observe-enriched[]
SELECT event_id, order_id, customer_id, order_version,
       DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss.SSS') AS event_time,
       order_status, amount, customer_name, customer_tier,
       DATE_FORMAT(updated_at, 'yyyy-MM-dd HH:mm:ss.SSS') AS updated_at
FROM enriched_orders ORDER BY event_id;
-- end::b1-observe-enriched[]
