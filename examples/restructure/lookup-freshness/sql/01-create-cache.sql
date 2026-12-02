SET 'sql-client.execution.result-mode' = 'tableau';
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
CREATE DATABASE lookup_cache;
USE lookup_cache;
-- tag::b1-lookup-ddl[]
CREATE TABLE order_events_log (
    event_id STRING,
    order_id STRING,
    customer_id STRING,
    order_version BIGINT,
    event_time TIMESTAMP_LTZ(3),
    order_status STRING,
    amount DECIMAL(12, 2)
) WITH ('bucket.num' = '1');
CREATE TABLE customers (
    customer_id STRING,
    customer_name STRING,
    customer_tier STRING,
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH ('bucket.num' = '1');
CREATE TABLE enriched_orders (
    event_id STRING,
    order_id STRING,
    customer_id STRING,
    order_version BIGINT,
    event_time TIMESTAMP_LTZ(3),
    order_status STRING,
    amount DECIMAL(12, 2),
    customer_name STRING,
    customer_tier STRING,
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH ('bucket.num' = '1');
-- end::b1-lookup-ddl[]
