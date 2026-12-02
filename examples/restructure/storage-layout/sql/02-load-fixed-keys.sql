-- Run after 01-create-partitioned-log.sql.
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';
SET 'table.local-time-zone' = 'UTC';

CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss',
    'bootstrap.servers' = 'coordinator-server:9123'
);

USE CATALOG fluss_catalog;
USE commerce;

-- The same eight order IDs are written once to each logical partition.
INSERT INTO order_events_by_day VALUES
    ('evt-0501', 'ord-0001', 'order_created',
     TO_TIMESTAMP_LTZ(1785888001000, 3), 'cus-001', 11000.00,
     'Seoul Jongno-gu 1', '2026-08-05'),
    ('evt-0502', 'ord-0002', 'order_created',
     TO_TIMESTAMP_LTZ(1785888002000, 3), 'cus-002', 22000.00,
     'Seoul Mapo-gu 2', '2026-08-05'),
    ('evt-0503', 'ord-0003', 'order_created',
     TO_TIMESTAMP_LTZ(1785888003000, 3), 'cus-003', 33000.00,
     'Busan Haeundae-gu 3', '2026-08-05'),
    ('evt-0504', 'ord-0004', 'order_created',
     TO_TIMESTAMP_LTZ(1785888004000, 3), 'cus-004', 44000.00,
     'Daejeon Yuseong-gu 4', '2026-08-05'),
    ('evt-0510', 'ord-0010', 'order_created',
     TO_TIMESTAMP_LTZ(1785888010000, 3), 'cus-010', 50000.00,
     'Daegu Suseong-gu 10', '2026-08-05'),
    ('evt-0511', 'ord-0011', 'order_created',
     TO_TIMESTAMP_LTZ(1785888011000, 3), 'cus-011', 61000.00,
     'Gwangju Buk-gu 11', '2026-08-05'),
    ('evt-0514', 'ord-0014', 'order_created',
     TO_TIMESTAMP_LTZ(1785888014000, 3), 'cus-014', 74000.00,
     'Incheon Yeonsu-gu 14', '2026-08-05'),
    ('evt-0517', 'ord-0017', 'order_created',
     TO_TIMESTAMP_LTZ(1785888017000, 3), 'cus-017', 87000.00,
     'Ulsan Nam-gu 17', '2026-08-05'),
    ('evt-0601', 'ord-0001', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974401000, 3), 'cus-001', 11000.00,
     'Seoul Jongno-gu 1', '2026-08-06'),
    ('evt-0602', 'ord-0002', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974402000, 3), 'cus-002', 22000.00,
     'Seoul Mapo-gu 2', '2026-08-06'),
    ('evt-0603', 'ord-0003', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974403000, 3), 'cus-003', 33000.00,
     'Busan Haeundae-gu 3', '2026-08-06'),
    ('evt-0604', 'ord-0004', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974404000, 3), 'cus-004', 44000.00,
     'Daejeon Yuseong-gu 4', '2026-08-06'),
    ('evt-0610', 'ord-0010', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974410000, 3), 'cus-010', 50000.00,
     'Daegu Suseong-gu 10', '2026-08-06'),
    ('evt-0611', 'ord-0011', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974411000, 3), 'cus-011', 61000.00,
     'Gwangju Buk-gu 11', '2026-08-06'),
    ('evt-0614', 'ord-0014', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974414000, 3), 'cus-014', 74000.00,
     'Incheon Yeonsu-gu 14', '2026-08-06'),
    ('evt-0617', 'ord-0017', 'payment_completed',
     TO_TIMESTAMP_LTZ(1785974417000, 3), 'cus-017', 87000.00,
     'Ulsan Nam-gu 17', '2026-08-06');
