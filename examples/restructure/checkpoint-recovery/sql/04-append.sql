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
USE commerce;
INSERT INTO order_events_log VALUES
    ('e3', 'ord-00000001', 'cus-000001',
     2, TO_TIMESTAMP_LTZ(1790812803000, 3),
     'paid', CAST('15000.00' AS DECIMAL(12, 2))),
    ('e4', 'ord-00000002', 'cus-000002',
     2, TO_TIMESTAMP_LTZ(1790812804000, 3),
     'cancelled', CAST('18000.00' AS DECIMAL(12, 2)));
