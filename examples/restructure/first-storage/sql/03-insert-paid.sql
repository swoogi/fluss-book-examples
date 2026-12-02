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
-- tag::a2-paid-input[]
INSERT INTO order_events_log VALUES ('e3', 'ord-00000001', 'paid');
INSERT INTO orders_latest VALUES ('ord-00000001', 'paid', 'e3');
-- end::a2-paid-input[]
