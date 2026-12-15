CREATE EXTENSION gp_sparse_vector;
SET search_path TO sparse_vector;

DROP TABLE if exists test;
CREATE TABLE test (a int, b svec) DISTRIBUTED BY (a);

INSERT INTO test (SELECT 1,gp_extract_feature_histogram('{"one","two","three","four","five","six"}','{"twe","four","five","six","one","three","two","one"}'));
INSERT INTO test (SELECT 2,gp_extract_feature_histogram('{"one","two","three","four","five","six"}','{"the","brown","cat","ran","across","three","dogs"}'));
INSERT INTO test (SELECT 3,gp_extract_feature_histogram('{"one","two","three","four","five","six"}','{"two","four","five","six","one","three","two","one"}'));

-- Test the equals operator (should be only 3 rows)
SELECT a,b::float8[] cross_product_equals FROM (SELECT a,b FROM test) foo WHERE b = foo.b ORDER BY a;

DROP TABLE IF EXISTS test2;
CREATE TABLE test2 AS SELECT * FROM test DISTRIBUTED BY (a);
-- Test the plus operator (should be 9 rows)
SELECT (t1.b+t2.b)::float8[] cross_product_sum FROM test t1, test2 t2;

-- Test ORDER BY
SELECT (t1.b+t2.b)::float8[] cross_product_sum, l2norm(t1.b+t2.b) l2norm, (t1.b+t2.b) sparse_vector FROM test t1, test2 t2 ORDER BY 3;

SELECT (sum(t1.b))::float8[] AS features_sum FROM test t1;
-- Test the div operator
SELECT (t1.b/(SELECT sum(b) FROM test))::float8[] AS weights FROM test t1 ORDER BY a;
-- Test the * operator
SELECT t1.b %*% (t1.b/(SELECT sum(b) FROM test)) AS raw_score FROM test t1 ORDER BY a;
-- Test the * and l2norm operators
SELECT (t1.b %*% (t1.b/(SELECT sum(b) FROM test))) / (l2norm(t1.b) * l2norm((SELECT sum(b) FROM test))) AS norm_score FROM test t1 ORDER BY a;
-- Test the ^ and l1norm operators
SELECT ('{1,2}:{20.,10.}'::svec)^('{1}:{3.}'::svec);
SELECT (t1.b %*% (t1.b/(SELECT sum(b) FROM test))) / (l1norm(t1.b) * l1norm((SELECT sum(b) FROM test))) AS norm_score FROM test t1 ORDER BY a;

-- Test the multi-concatenation and show sizes compared with a normal array
DROP TABLE IF EXISTS corpus_proj;
DROP TABLE IF EXISTS corpus_proj_array;
CREATE TABLE corpus_proj AS (SELECT 10000 *|| ('{45,2,35,4,15,1}:{0,1,0,1,0,2}'::svec) result ) distributed randomly;
CREATE TABLE corpus_proj_array AS (SELECT result::float8[] FROM corpus_proj) distributed randomly;
-- Calculate on-disk size of sparse vector
SELECT pg_size_pretty(pg_total_relation_size('corpus_proj'));
-- Calculate on-disk size of normal array
SELECT pg_size_pretty(pg_total_relation_size('corpus_proj_array'));

-- Calculate L1 norm from sparse vector
SELECT l1norm(result) FROM corpus_proj;
-- Calculate L1 norm from float8[]
SELECT l1norm(result) FROM corpus_proj_array;
-- Calculate L2 norm from sparse vector
SELECT l2norm(result) FROM corpus_proj;
-- Calculate L2 norm from float8[]
SELECT l2norm(result) FROM corpus_proj_array;


DROP TABLE corpus_proj;
DROP TABLE corpus_proj_array;
DROP TABLE test;
DROP TABLE test2;

-- Test operators between svec and float8[]
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)           %*% ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[];
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[] %*% ('{1,2,3,4}:{3,4,5,6}'::svec);
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)            /  ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[];
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[]  /  ('{1,2,3,4}:{3,4,5,6}'::svec);
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)            *  ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[];
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[]  *  ('{1,2,3,4}:{3,4,5,6}'::svec);
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)            +  ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[];
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[]  +  ('{1,2,3,4}:{3,4,5,6}'::svec);
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)            -  ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[];
SELECT ('{1,2,3,4}:{3,4,5,6}'::svec)::float8[]  -  ('{1,2,3,4}:{3,4,5,6}'::svec);

-- Test the pivot operator in the presence of NULL values
DROP TABLE IF EXISTS pivot_test;
CREATE TABLE pivot_test(a float8) distributed randomly;
INSERT INTO pivot_test VALUES (0),(1),(NULL),(2),(3);
SELECT l1norm(array_agg(a)) FROM pivot_test;
DROP TABLE IF EXISTS pivot_test;
-- Answer should be 5
SELECT vec_median(array_agg(a)) FROM (SELECT generate_series(1,9) a) foo;
-- Answer should be a 10-wide vector
SELECT array_agg(a) FROM (SELECT trunc(7) a,generate_series(1,100000) ORDER BY a) foo;
-- Average is 4.50034, median is 5
SELECT vec_median('{9960,9926,10053,9993,10080,10050,9938,9941,10030,10029}:{1,9,8,7,6,5,4,3,2,0}'::svec);
SELECT vec_median('{9960,9926,10053,9993,10080,10050,9938,9941,10030,10029}:{1,9,8,7,6,5,4,3,2,0}'::svec::float8[]);

-- Test operator == as a joining condition when this column could be null. (See issue #12986)
SELECT DISTINCT a.table_name, a.character_maximum_length
FROM information_schema.columns a INNER JOIN information_schema.columns b ON a.table_name=b.table_name AND a.column_name=b.column_name 
WHERE a.character_maximum_length == b.character_maximum_length ORDER BY a.table_name;

-- Binary receive path validation. svec_recv_test() maps the C-level
-- receive wrapper into this test database only; it is not part of the
-- installed extension's SQL.
CREATE FUNCTION svec_recv_test(bytea) RETURNS svec
AS 'gp_svec.so', 'svec_recv_test' LANGUAGE C IMMUTABLE STRICT;

-- a valid wire image round-trips
SELECT svec_recv_test(svec_send('{1,1,1}:{1,2,3}'::svec))::text AS roundtrip;

-- wrong data type oid
SELECT svec_recv_test(decode('0000001900000000000000000000000000000000','hex'));

-- negative counts
SELECT svec_recv_test(decode('000002BDFFFFFFFF000000000000000000000000','hex'));

-- values length does not match the unique value count (4 bytes for 1 float8)
SELECT svec_recv_test(decode('000002BD0000000100000001000000040000000100000000FF','hex'));

-- run lengths do not add up to the total (one run of 1, total 2)
SELECT svec_recv_test(decode('000002BD000000010000000200000008000000010000000000000000FF','hex'));

-- trailing bytes after the index (unique 1 but two run entries)
SELECT svec_recv_test(decode('000002BD000000010000000100000008000000020000000000000000FFFF','hex'));

-- index shorter than the unique value count
SELECT svec_recv_test(decode('000002BD0000000200000002000000100000000100000000000000000000000000000000FF','hex'));

-- invalid run-length entry size (first byte 3 -> size 4)
SELECT svec_recv_test(decode('000002BD00000001000000010000000800000004000000000000000003000000','hex'));

-- a zero run length (3-byte entry, value 0)
SELECT svec_recv_test(decode('000002BD000000010000000100000008000000030000000000000000020000','hex'));

-- run lengths that overflow int64 when summed (two huge 9-byte entries)
SELECT svec_recv_test(decode('000002BD000000020000000200000010000000120000000000000000000000000000000008FFFFFFFFFFFFFF7F08FFFFFFFFFFFFFF7F','hex'));

DROP FUNCTION svec_recv_test(bytea);

-- size overflow in scalar replication: result sizes and counts are
-- checked before allocating
SELECT 0 *|| '{1,1}:{2,3}'::svec;
SELECT 536870912 *|| '{1,1}:{2,3}'::svec;
SELECT 268435456 *|| '{1,1}:{2,3}'::svec;

-- a valid replication still works
SELECT 3 *|| '{1,1}:{2,3}'::svec AS replicated;

-- negative run lengths and overflowing totals are rejected at input
SELECT '{1,-1}:{2,3}'::svec;
SELECT '{4611686018427387903,4611686018427387903}:{2,3}'::svec;

DROP EXTENSION gp_sparse_vector;
RESET search_path;
