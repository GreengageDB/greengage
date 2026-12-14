-- MERGE with WHEN MATCHED re-fetches the target row by TID
-- (table_tuple_fetch_row_version), which appendoptimized tables cannot
-- serve (see appendonly_fetch_row_version()).  The statement is rejected
-- up front; INSERT-only MERGE works.

CREATE TABLE merge_ao_t (a int, b int) WITH (appendonly=true) DISTRIBUTED BY (a);
INSERT INTO merge_ao_t SELECT g, g FROM generate_series(1, 5) g;

-- any WHEN MATCHED action, including DO NOTHING, is rejected
MERGE INTO merge_ao_t t USING (SELECT 1 a, 11 b) s ON t.a = s.a
WHEN MATCHED THEN UPDATE SET b = s.b;

MERGE INTO merge_ao_t t USING (SELECT 1 a, 11 b) s ON t.a = s.a
WHEN MATCHED THEN DO NOTHING;

-- INSERT-only MERGE with a source that is not co-located with the target
-- is rejected by the planner, as for any other target
MERGE INTO merge_ao_t t USING (SELECT 6 a, 66 b) s ON t.a = s.a
WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.b);

-- INSERT-only MERGE with a co-located source is allowed
CREATE TABLE merge_ao_s (a int, b int) DISTRIBUTED BY (a);
INSERT INTO merge_ao_s SELECT g, g + 600 FROM generate_series(6, 8) g;

MERGE INTO merge_ao_t t USING merge_ao_s s ON t.a = s.a
WHEN NOT MATCHED THEN INSERT VALUES (s.a, s.b);

SELECT * FROM merge_ao_t ORDER BY a;

DROP TABLE merge_ao_t;
DROP TABLE merge_ao_s;
