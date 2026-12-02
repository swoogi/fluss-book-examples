SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
USE lookup_cache;
-- tag::b1-customer-seed[]
INSERT INTO customers VALUES
    ('cus-000001', 'Orion Trading', 'bronze',
     TO_TIMESTAMP_LTZ(1790812800000, 3)),
    ('cus-000002', 'Harbor Supply', 'silver',
     TO_TIMESTAMP_LTZ(1790812800000, 3));
-- end::b1-customer-seed[]
