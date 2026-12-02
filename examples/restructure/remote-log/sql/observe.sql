SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'sql-client.verbose' = 'true';
SET 'table.display.max-column-width' = '4096';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- tag::d1-bounded-read[]
SELECT _log_offset, seq, payload
FROM order_event_archive$changelog
/*+ OPTIONS('scan.startup.mode' = 'earliest') */
ORDER BY _log_offset;
-- end::d1-bounded-read[]
