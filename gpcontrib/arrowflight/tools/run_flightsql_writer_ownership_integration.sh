#!/usr/bin/env bash
set -euo pipefail
# Requires a fresh, dedicated synthetic fixture: af_perf_write retains all writes.
export FLIGHTSQL_OWNERSHIP_HOST="${FLIGHTSQL_OWNERSHIP_HOST:-flightsql-ownership}"
export FLIGHTSQL_OWNERSHIP_PORT="${FLIGHTSQL_OWNERSHIP_PORT:-9052}"
python3 - <<'PY'
import os
import psycopg2
from psycopg2 import sql

connection = psycopg2.connect(dbname='postgres')
connection.autocommit = True
name = f'flightsql_ownership_{os.getpid()}'
columns = 'id, external_value, compressed_value, unicode_value, binary_value, scalar_value'


def execute(query):
    with connection.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchall() if cursor.description else None


def qualified(relation):
    return sql.SQL('{}.{}').format(sql.Identifier(name), sql.Identifier(relation))


try:
    execute('CREATE EXTENSION IF NOT EXISTS arrowflight')
    execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(name)))
    execute(sql.SQL('''CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw
        OPTIONS (host {}, port {}, batch_rows '64', max_batch_bytes '0',
                 timeout_ms '30000', predicate_pushdown 'false')''').format(
        sql.Identifier(name), sql.Literal(os.environ['FLIGHTSQL_OWNERSHIP_HOST']),
        sql.Literal(os.environ['FLIGHTSQL_OWNERSHIP_PORT'])))
    payload_types = ('external_value text, compressed_value text, '
                     'unicode_value text, binary_value bytea, scalar_value int8')
    types = sql.SQL('id int4, ' + payload_types)
    execute(sql.SQL('CREATE TABLE {} ({}) DISTRIBUTED BY (id)').format(qualified('source'), types))
    execute(sql.SQL('ALTER TABLE {} ALTER external_value SET STORAGE EXTERNAL').format(qualified('source')))
    execute(sql.SQL('ALTER TABLE {} ALTER binary_value SET STORAGE EXTERNAL').format(qualified('source')))
    execute(sql.SQL('ALTER TABLE {} ALTER compressed_value SET STORAGE EXTENDED').format(qualified('source')))
    execute(sql.SQL('''INSERT INTO {} SELECT i,
        CASE WHEN i % 5 = 0 THEN NULL ELSE repeat(md5(i::text), 2048) END,
        CASE WHEN i % 5 = 1 THEN NULL ELSE repeat('compressed-' || i::text || '|', 8192) END,
        CASE WHEN i % 5 = 2 THEN NULL
             WHEN i % 7 = 0 THEN repeat('x', i % 33)
             WHEN i % 7 = 1 THEN repeat('x', i % 33) || '世界🙂'
             ELSE repeat('Привет 世界 🙂 #' || i::text, 256) END,
        CASE WHEN i % 5 = 3 THEN NULL
             ELSE decode(repeat('0001ff7f', 4096), 'hex') || int4send(i) END,
        CASE WHEN i % 5 = 4 THEN NULL ELSE i::int8 * 1000000000 END
        FROM generate_series(1, 384) AS s(i)''').format(qualified('source')))
    evidence = execute(sql.SQL('''SELECT max(octet_length(external_value)),
        bool_or(pg_column_size(compressed_value) < octet_length(compressed_value)),
        max(octet_length(binary_value)) FROM {}''').format(qualified('source')))
    assert evidence == [(65536, True, 16388)], ('toast fixture is not exercising storage', evidence)
    execute(sql.SQL('''CREATE FOREIGN TABLE {} ({}) SERVER {}
        OPTIONS (schema_name 'default', table_name 'af_perf_write')''').format(
        qualified('remote'), sql.SQL('id int4, dropped_value text, ' + payload_types),
        sql.Identifier(name)))
    execute(sql.SQL('ALTER FOREIGN TABLE {} DROP COLUMN dropped_value').format(qualified('remote')))
    for copies, optimizer in enumerate(('on', 'off'), 1):
        execute(f'SET optimizer = {optimizer}')
        execute(sql.SQL('INSERT INTO {} SELECT {} FROM {}').format(
            qualified('remote'), sql.SQL(columns), qualified('source')))
        reference = sql.SQL(' UNION ALL ').join(
            sql.SQL('SELECT {} FROM {}').format(sql.SQL(columns), qualified('source'))
            for _ in range(copies))
        actual = sql.SQL('SELECT {} FROM {}').format(sql.SQL(columns), qualified('remote'))
        difference = execute(sql.SQL('''SELECT count(*) FROM (
            (({}) EXCEPT ALL ({})) UNION ALL (({}) EXCEPT ALL ({}))
            ) AS difference''').format(actual, reference, reference, actual))
        assert difference == [(0,)], (optimizer, 'roundtrip value mismatch', difference)
        count = execute(sql.SQL('SELECT count(*) FROM {}').format(qualified('remote')))
        assert count == [(384 * copies,)], ('rows lost or repeated', count)
        print(f'PASS optimizer={optimizer} zero batch limit selects default; dropped attribute, toasted external/compressed text, UTF8, binary NUL, reused NULL/scalar values ({384 * copies} rows)', flush=True)

    # NULL values still occupy Arrow fixed-width slots, offsets and validity bits.
    # Enough rows reach each QE to require multiple 64KiB batches independently
    # of batch_rows; an estimate counting only non-NULL id values cannot do so.
    null_rows = 16385
    execute(sql.SQL('CREATE TABLE {} ({}) DISTRIBUTED BY (id)').format(
        qualified('null_source'), types))
    execute(sql.SQL('''INSERT INTO {} SELECT i + 100000, NULL, NULL, NULL, NULL, NULL
        FROM generate_series(1, {}) AS s(i)''').format(
        qualified('null_source'), sql.Literal(null_rows)))
    execute(sql.SQL('''ALTER FOREIGN TABLE {} OPTIONS
        (ADD batch_rows '8192', ADD max_batch_bytes '65536')''').format(qualified('remote')))
    # The fixture also retains the earlier large toasted batches. Read them with
    # the default byte limit while constraining all new writes to 64KiB.
    execute(sql.SQL('''CREATE FOREIGN TABLE {} ({}) SERVER {}
        OPTIONS (schema_name 'default', table_name 'af_perf_write', max_batch_bytes '0')''').format(
        qualified('readback'), types, sql.Identifier(name)))
    for copies, optimizer in enumerate(('on', 'off'), 1):
        execute(f'SET optimizer = {optimizer}')
        execute(sql.SQL('INSERT INTO {} SELECT {} FROM {}').format(
            qualified('remote'), sql.SQL(columns), qualified('null_source')))
        sources = ['source', 'source'] + ['null_source'] * copies
        reference = sql.SQL(' UNION ALL ').join(
            sql.SQL('SELECT {} FROM {}').format(sql.SQL(columns), qualified(source))
            for source in sources)
        actual = sql.SQL('SELECT {} FROM {}').format(sql.SQL(columns), qualified('readback'))
        difference = execute(sql.SQL('''SELECT count(*) FROM (
            (({}) EXCEPT ALL ({})) UNION ALL (({}) EXCEPT ALL ({}))
            ) AS difference''').format(actual, reference, reference, actual))
        assert difference == [(0,)], (optimizer, 'NULL batch roundtrip mismatch', difference)
        count = execute(sql.SQL('SELECT count(*) FROM {}').format(qualified('readback')))
        expected_rows = 768 + null_rows * copies
        assert count == [(expected_rows,)], ('NULL batch rows lost or repeated', count)
        print(f'PASS optimizer={optimizer} physical NULL slots, offsets and validity fit 64KiB batches; complete roundtrip ({expected_rows} rows)', flush=True)
finally:
    execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(name)))
    execute(sql.SQL('DROP SERVER IF EXISTS {}').format(sql.Identifier(name)))
    connection.close()
PY
