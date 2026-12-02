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
SET 'execution.runtime-mode' = 'streaming';
SET 'table.dml-sync' = 'false';
USE commerce;
SET 'pipeline.name' = 'book-orders-normal';
-- tag::a3-order-projection[]
INSERT INTO orders_latest
SELECT order_id, customer_id, order_status, amount,
       event_id, order_version, event_time
FROM order_events_log
/*+ OPTIONS('scan.startup.mode' = 'earliest') */;
-- end::a3-order-projection[]
