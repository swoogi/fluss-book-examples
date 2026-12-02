SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'table.dml-sync' = 'true';
SET 'parallelism.default' = '1';
CREATE CATALOG fluss_catalog WITH (
    'type' = 'fluss', 'bootstrap.servers' = 'coordinator-server:9123'
);
USE CATALOG fluss_catalog;
USE commerce;
-- A finite VALUES source gives exactly seq 0..199.
-- Sixty-four distinct SHA-256 blocks give 4096 ASCII bytes per payload.
CREATE TEMPORARY VIEW fixture AS
SELECT seq,
       CONCAT(
           SHA2(CONCAT(CAST(seq AS STRING), ':0'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':1'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':2'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':3'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':4'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':5'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':6'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':7'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':8'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':9'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':10'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':11'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':12'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':13'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':14'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':15'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':16'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':17'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':18'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':19'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':20'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':21'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':22'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':23'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':24'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':25'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':26'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':27'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':28'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':29'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':30'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':31'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':32'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':33'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':34'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':35'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':36'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':37'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':38'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':39'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':40'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':41'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':42'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':43'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':44'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':45'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':46'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':47'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':48'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':49'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':50'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':51'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':52'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':53'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':54'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':55'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':56'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':57'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':58'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':59'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':60'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':61'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':62'), 256),
           SHA2(CONCAT(CAST(seq AS STRING), ':63'), 256)
       ) AS payload
FROM (
    SELECT tens.n * 10 + units.n AS seq
    FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9),
                 (10), (11), (12), (13), (14), (15), (16), (17), (18), (19))
         AS tens(n)
    CROSS JOIN (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9))
         AS units(n)
);
-- Each synchronous finite INSERT completes before the next range starts.
-- Separate jobs force writer completion and prevent a single final active batch.
-- tag::d1-finite-input[]
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 0 AND 19;
-- end::d1-finite-input[]
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 20 AND 39;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 40 AND 59;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 60 AND 79;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 80 AND 99;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 100 AND 119;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 120 AND 139;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 140 AND 159;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 160 AND 179;
INSERT INTO order_event_archive
SELECT seq, payload FROM fixture WHERE seq BETWEEN 180 AND 199;
