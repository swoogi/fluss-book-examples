SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- tag::a2-first-input[]
INSERT INTO order_events_log VALUES
    ('e1', 'ord-00000001', 'created'),
    ('e2', 'ord-00000002', 'created');
INSERT INTO orders_latest VALUES
    ('ord-00000001', 'created', 'e1'),
    ('ord-00000002', 'created', 'e2');
-- end::a2-first-input[]
