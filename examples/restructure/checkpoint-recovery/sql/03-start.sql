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
-- tag::b2-recovery-settings[]
SET 'pipeline.name' = 'book-order-recovery';
-- Lab only: keep the manual checkpoint boundary until failure injection.
SET 'execution.checkpointing.interval' = '1 h';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- end::b2-recovery-settings[]
-- tag::b2-recovery-pipeline[]
EXECUTE STATEMENT SET
BEGIN
    INSERT INTO orders_latest
    SELECT order_id, customer_id, order_status, amount,
           event_id, order_version, event_time
    FROM order_events_log$changelog
    /*+ OPTIONS('scan.startup.mode' = 'earliest') */;
    INSERT INTO order_progress
    SELECT order_id, COUNT(*), SUM(order_version), MAX(_log_offset)
    FROM order_events_log$changelog
    /*+ OPTIONS('scan.startup.mode' = 'earliest') */
    GROUP BY order_id;
END;
-- end::b2-recovery-pipeline[]
