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
CREATE DATABASE commerce;
USE commerce;
-- tag::a3-order-ddl[]
CREATE TABLE order_events_log (
    event_id STRING,
    order_id STRING,
    customer_id STRING,
    order_version BIGINT,
    event_time TIMESTAMP_LTZ(3),
    order_status STRING,
    amount DECIMAL(12, 2)
) WITH ('bucket.num' = '1');
CREATE TABLE orders_latest (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    amount DECIMAL(12, 2),
    last_event_id STRING,
    order_version BIGINT,
    last_event_time TIMESTAMP_LTZ(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH ('bucket.num' = '1');
-- end::a3-order-ddl[]
CREATE DATABASE ordering_case;
USE ordering_case;
CREATE TABLE order_events_log (
    event_id STRING,
    order_id STRING,
    customer_id STRING,
    order_version BIGINT,
    event_time TIMESTAMP_LTZ(3),
    order_status STRING,
    amount DECIMAL(12, 2)
) WITH ('bucket.num' = '1');
CREATE TABLE orders_latest (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    amount DECIMAL(12, 2),
    last_event_id STRING,
    order_version BIGINT,
    last_event_time TIMESTAMP_LTZ(3),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH ('bucket.num' = '1');
