SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
CREATE DATABASE IF NOT EXISTS commerce;
USE commerce;

CREATE TABLE order_inputs (
    event_id STRING,
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    amount DECIMAL(12, 2)
) WITH ('bucket.num' = '1', 'table.replication.factor' = '1');

CREATE TABLE orders_current (
    order_id STRING,
    customer_id STRING,
    order_status STRING,
    amount DECIMAL(12, 2),
    last_event_id STRING,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket.num' = '1',
    'table.replication.factor' = '1',
    'table.changelog.image' = 'FULL'
);
