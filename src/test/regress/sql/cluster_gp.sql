-- Test CLUSTER with append optimized storage
CREATE TABLE cluster_ao_table(
	id int,
	fname text,
	lname text,
	address1 text,
	address2 text,
	city text,
	state text,
	zip text)
WITH (appendonly=true)
DISTRIBUTED BY (id);

INSERT INTO cluster_ao_table (id, fname, lname, address1, address2, city, state, zip)
SELECT i, 'Jon_' || i, 'Roberts_' || i, i || ' Main Street', 'Apartment ' || i, 'New York', 'NY', i::text
FROM generate_series(1, 10000) AS i;

CREATE INDEX ON cluster_ao_table (id);

BEGIN;
CLUSTER cluster_ao_table USING cluster_ao_table_id_idx;
ABORT;
CLUSTER cluster_ao_table USING cluster_ao_table_id_idx;

SELECT * FROM cluster_ao_table WHERE id = 10;

DROP TABLE cluster_ao_table;

-- Test CLUSTER with append optimized columnar storage
CREATE TABLE cluster_ao_table(
	id int,
	fname text,
	lname text,
	address1 text,
	address2 text,
	city text,
	state text,
	zip text)
WITH (appendonly=true, orientation=column)
DISTRIBUTED BY (id);

INSERT INTO cluster_ao_table (id, fname, lname, address1, address2, city, state, zip)
SELECT i, 'Jon_' || i, 'Roberts_' || i, i || ' Main Street', 'Apartment ' || i, 'New York', 'NY', i::text
FROM generate_series(1, 10000) AS i;

CREATE INDEX ON cluster_ao_table (id);

BEGIN;
CLUSTER cluster_ao_table USING cluster_ao_table_id_idx;
ABORT;
CLUSTER cluster_ao_table USING cluster_ao_table_id_idx;

SELECT * FROM cluster_ao_table WHERE id = 10;

DROP TABLE cluster_ao_table;

-- Test transactional safety of CLUSTER against heap
CREATE TABLE cluster_foo (a int, b varchar, c int) DISTRIBUTED BY (a);
INSERT INTO cluster_foo SELECT i, 'initial insert' || i, i FROM generate_series(1,10000)i;
CREATE index cluster_ifoo on cluster_foo using btree (b);
-- execute cluster in a transaction but don't commit the transaction
BEGIN;
CLUSTER cluster_foo USING cluster_ifoo;
ABORT;
-- try cluster again
CLUSTER cluster_foo USING cluster_ifoo;
DROP TABLE cluster_foo;

-- Check that CLUSTER physically orders mixed AO partitions on every segment
CREATE TABLE clstrpart_ao (d int, p int, k int, v text)
DISTRIBUTED BY (d)
PARTITION BY RANGE (p);
CREATE TABLE clstrpart_ao_row PARTITION OF clstrpart_ao
FOR VALUES FROM (0) TO (1) USING ao_row;
CREATE TABLE clstrpart_ao_column PARTITION OF clstrpart_ao
FOR VALUES FROM (1) TO (2) USING ao_column;
INSERT INTO clstrpart_ao
SELECT g, g % 2, 1000 - g, 'value_' || g
FROM generate_series(1, 1000) g;
CREATE INDEX clstrpart_ao_k_idx ON clstrpart_ao USING btree (k);

-- Preserve original segment placement to detect relocated or changed rows.
CREATE TEMP TABLE clstrpart_ao_before AS
SELECT gp_segment_id AS source_segment_id, d, p, k, v FROM clstrpart_ao
DISTRIBUTED BY (d);

-- Physical order and population must be checked for every leaf and segment.
CREATE TEMP VIEW clstrpart_ao_order_stats AS
SELECT tableoid, gp_segment_id, count(*) AS tuple_count,
       count(*) FILTER (WHERE k < previous_k) AS ordering_violations
FROM (
    SELECT tableoid, gp_segment_id, k,
           lag(k) OVER (
               PARTITION BY tableoid, gp_segment_id
               ORDER BY ctid
           ) AS previous_k
    FROM clstrpart_ao
) AS physical_order
GROUP BY tableoid, gp_segment_id;

-- Descending input must produce violations before CLUSTER can prove reordering.
SELECT count(*) = 2 * (SELECT count(*) FROM gp_segment_configuration
                       WHERE role = 'p' AND content >= 0)
       AND bool_and(tuple_count > 1) AS all_partitions_segments_populated,
       bool_and(ordering_violations > 0) AS all_partitions_segments_unsorted
FROM clstrpart_ao_order_stats;

CLUSTER clstrpart_ao USING clstrpart_ao_k_idx;

-- Sorted output is insufficient if any leaf or segment loses its rows.
SELECT count(*) = 2 * (SELECT count(*) FROM gp_segment_configuration
                       WHERE role = 'p' AND content >= 0)
       AND bool_and(tuple_count > 1) AS all_partitions_segments_populated,
       bool_and(ordering_violations = 0) AS all_partitions_segments_sorted
FROM clstrpart_ao_order_stats;

-- Both directions catch missing, duplicated, changed, or relocated rows.
SELECT d, p, k, v, source_segment_id FROM clstrpart_ao_before
EXCEPT ALL
SELECT d, p, k, v, gp_segment_id FROM clstrpart_ao;
SELECT d, p, k, v, gp_segment_id FROM clstrpart_ao
EXCEPT ALL
SELECT d, p, k, v, source_segment_id FROM clstrpart_ao_before;

DROP TABLE clstrpart_ao_before;
DROP VIEW clstrpart_ao_order_stats;
DROP TABLE clstrpart_ao;
