SET 'execution.runtime-mode' = 'batch';
SET 'table.local-time-zone' = 'UTC';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.display.max-column-width' = '100';
SET 'parallelism.default' = '1';
SET 'table.dml-sync' = 'true';

CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
CREATE DATABASE commerce;
USE commerce;

-- tag::d2-order-ddl[]
CREATE TABLE orders_latest (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_status STRING NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    last_event_id STRING NOT NULL,
    order_version BIGINT NOT NULL,
    last_event_time TIMESTAMP_LTZ(3) NOT NULL,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'bucket.num' = '1',
    'table.datalake.enabled' = 'true',
    'table.datalake.freshness' = '30s'
);
-- end::d2-order-ddl[]
