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
USE commerce;

-- tag::d2-update-input[]
INSERT INTO orders_latest VALUES
    ('ord-00000001', 'cus-000001', 'paid',
     CAST(15000 AS DECIMAL(12, 2)), 'e3', 2,
     TO_TIMESTAMP_LTZ(1790812803000, 3)),
    ('ord-00000002', 'cus-000002', 'cancelled',
     CAST(18000 AS DECIMAL(12, 2)), 'e4', 2,
     TO_TIMESTAMP_LTZ(1790812804000, 3));
-- end::d2-update-input[]
