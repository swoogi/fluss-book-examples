SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
SELECT event_id, order_id, customer_id, order_status, amount
FROM order_inputs ORDER BY event_id;
SELECT order_id, customer_id, order_status, amount, last_event_id
FROM orders_current WHERE order_id = 'ord-00000001';
SELECT _change_type, _log_offset, order_id, customer_id,
       order_status, amount, last_event_id
FROM orders_current$changelog
/*+ OPTIONS('scan.startup.mode' = 'earliest') */
ORDER BY _log_offset;
