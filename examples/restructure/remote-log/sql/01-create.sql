SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
CREATE DATABASE commerce;
USE commerce;
-- tag::d1-log-ddl[]
CREATE TABLE order_event_archive (
    seq INT,
    payload STRING
) WITH (
    'bucket.num' = '1',
    -- Lab only: retain one local segment (default: two).
    'table.log.tiered.local-segments' = '1'
);
-- end::d1-log-ddl[]
