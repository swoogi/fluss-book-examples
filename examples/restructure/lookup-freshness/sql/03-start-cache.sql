SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '1';
SET 'table.exec.resource.default-parallelism' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
SET 'execution.runtime-mode' = 'streaming';
SET 'table.dml-sync' = 'false';
USE lookup_cache;
SET 'pipeline.name' = 'book-lookup-cache';
-- tag::b1-lookup-partial[]
INSERT INTO enriched_orders
SELECT o.event_id, o.order_id, o.customer_id,
       o.order_version, o.event_time, o.order_status, o.amount,
       c.customer_name, c.customer_tier, c.updated_at
FROM (
    SELECT *, PROCTIME() AS lookup_time
    FROM order_events_log /*+ OPTIONS('scan.startup.mode' = 'earliest') */
) AS o
LEFT JOIN customers /*+ OPTIONS(
    'lookup.cache' = 'PARTIAL',
    'lookup.partial-cache.max-rows' = '100',
    'lookup.partial-cache.expire-after-write' = '5min'
) */
FOR SYSTEM_TIME AS OF o.lookup_time AS c
ON o.customer_id = c.customer_id;
-- end::b1-lookup-partial[]
