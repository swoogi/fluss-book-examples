SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
CREATE DATABASE commerce;
USE commerce;
-- tag::a2-storage-ddl[]
CREATE TABLE order_events_log (
    event_id STRING,
    order_id STRING,
    order_status STRING
) WITH ('bucket.num' = '1');
CREATE TABLE orders_latest (
    order_id STRING,
    order_status STRING,
    last_event_id STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH ('bucket.num' = '1');
-- end::a2-storage-ddl[]
