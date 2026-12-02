SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
CREATE DATABASE IF NOT EXISTS commerce;
USE commerce;

CREATE TABLE order_events_by_day (
    event_id STRING,
    order_id STRING,
    event_type STRING,
    event_time TIMESTAMP_LTZ(3),
    customer_id STRING,
    total_amount DECIMAL(12, 2),
    shipping_address STRING,
    event_day STRING
) PARTITIONED BY (event_day) WITH (
    'bucket.num' = '4',
    'bucket.key' = 'order_id',
    'table.replication.factor' = '1',
    'table.log.format' = 'ARROW'
);
ALTER TABLE order_events_by_day
    ADD PARTITION (event_day = '2026-08-05');
ALTER TABLE order_events_by_day
    ADD PARTITION (event_day = '2026-08-06');
