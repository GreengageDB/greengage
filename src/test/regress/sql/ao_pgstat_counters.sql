-- pg_stat_*_tables counters must be maintained for AO and AOCO tables
SET optimizer = off;

CREATE TABLE stats_heap (id int, val int) DISTRIBUTED BY (id);
CREATE TABLE stats_ao (id int, val int) WITH (appendonly=true, orientation=row) DISTRIBUTED BY (id);
CREATE TABLE stats_aoco (id int, val int) WITH (appendonly=true, orientation=column) DISTRIBUTED BY (id);

INSERT INTO stats_heap SELECT i, i FROM generate_series(1, 1000) i;
INSERT INTO stats_ao SELECT i, i FROM generate_series(1, 1000) i;
INSERT INTO stats_aoco SELECT i, i FROM generate_series(1, 1000) i;

UPDATE stats_heap SET val = val + 1 WHERE id <= 100;
UPDATE stats_ao SET val = val + 1 WHERE id <= 100;
UPDATE stats_aoco SET val = val + 1 WHERE id <= 100;

DELETE FROM stats_heap WHERE id > 950;
DELETE FROM stats_ao WHERE id > 950;
DELETE FROM stats_aoco WHERE id > 950;

-- reconnect: segment backends exit and flush their stats
\c
SELECT pg_sleep(2);

SELECT relid::regclass AS tbl,
       sum(n_tup_ins) AS ins,
       sum(n_tup_upd) AS upd,
       sum(n_tup_del) AS del
FROM gp_dist_random('pg_stat_user_tables')
WHERE relid IN ('stats_heap'::regclass, 'stats_ao'::regclass, 'stats_aoco'::regclass)
GROUP BY relid
ORDER BY 1;

DROP TABLE stats_heap, stats_ao, stats_aoco;
