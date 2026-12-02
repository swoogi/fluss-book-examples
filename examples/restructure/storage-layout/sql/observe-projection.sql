SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'sql-client.display.max-column-width' = '100';
SET 'table.local-time-zone' = 'UTC';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;

EXPLAIN SELECT event_day, order_id, total_amount
FROM order_events_by_day
WHERE event_day = '2026-08-05';

SELECT event_day, order_id, total_amount
FROM order_events_by_day
WHERE event_day = '2026-08-05'
ORDER BY order_id;
