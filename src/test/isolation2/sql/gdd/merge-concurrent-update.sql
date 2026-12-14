-- MERGE re-checks a target row that another transaction updates while the
-- MERGE runs.  Segments do not keep row marks, so that re-check cannot
-- work: without serialization the MERGE read a foreign source row, treated
-- the row as no longer matched, and its WHEN NOT MATCHED branch inserted a
-- duplicate next to the target row.  MERGE takes ExclusiveLock on the
-- target, so the concurrent update serializes and the race is gone.
-- Requires gp_enable_global_deadlock_detector=on (gdd/prepare): with the
-- detector off the no-GDD lock upgrade already serializes DML.

DROP TABLE IF EXISTS merge_gdd_tgt;
DROP TABLE IF EXISTS merge_gdd_src;
CREATE TABLE merge_gdd_tgt (a int, b int, c text) DISTRIBUTED BY (a);
CREATE TABLE merge_gdd_src (a int, b int, c text) DISTRIBUTED BY (a);
INSERT INTO merge_gdd_tgt SELECT g, g, 'old' FROM generate_series(1, 60) g;
INSERT INTO merge_gdd_src SELECT g, g + 1000, 'src' FROM generate_series(41, 100) g;

1: BEGIN;
1: UPDATE merge_gdd_tgt SET c = 'chg' WHERE a BETWEEN 41 AND 50;
2&: MERGE INTO merge_gdd_tgt t USING merge_gdd_src s ON t.a = s.a WHEN MATCHED THEN UPDATE SET b = s.b, c = 'upd' WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.b, 'ins');
1: END;
2<:

-- no duplicated keys; every matched row carries the update
1: SELECT count(*) FROM (SELECT a FROM merge_gdd_tgt GROUP BY a HAVING count(*) > 1) x;
1: SELECT count(*) FROM merge_gdd_tgt WHERE c = 'upd';
1: SELECT count(*) FROM merge_gdd_tgt;
1q:
2q:

DROP TABLE merge_gdd_tgt;
DROP TABLE merge_gdd_src;
