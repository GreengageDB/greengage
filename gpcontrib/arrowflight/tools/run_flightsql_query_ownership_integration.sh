#!/usr/bin/env bash
set -euo pipefail
export FLIGHTSQL_SYNTHETIC_HOST="${FLIGHTSQL_SYNTHETIC_HOST:-flightsql-synthetic}"
export FLIGHTSQL_SYNTHETIC_PORT="${FLIGHTSQL_SYNTHETIC_PORT:-9015}"
python3 - <<'PY'
import os
import psycopg2
from psycopg2 import sql

connection = psycopg2.connect(dbname='postgres')
observer = psycopg2.connect(dbname='postgres')
connection.autocommit = observer.autocommit = True
name = f'flightsql_query_owner_{os.getpid()}'


def execute(query, conn=connection):
    with conn.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchall() if cursor.description else None


def relation(table):
    return sql.Identifier(name, table)


def cancellations():
    return execute(sql.SQL('SELECT cancel_count FROM {}').format(relation('metrics')), observer)[0][0]


def dispatch_failure():
    try:
        execute(sql.SQL('SELECT id FROM {} UNION ALL SELECT id FROM {}').format(
            relation('source'), relation('invalid')))
    except psycopg2.Error as error:
        assert error.pgcode == 'HV000' and 'unsupported benchmark query' in str(error), str(error)
    else:
        raise AssertionError('second dispatch unexpectedly succeeded')


try:
    execute('CREATE EXTENSION IF NOT EXISTS arrowflight')
    execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(name)))
    execute(sql.SQL('CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw '
                    'OPTIONS (host {}, port {})').format(sql.Identifier(name),
                    sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_HOST']),
                    sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_PORT'])))
    for table, columns, remote in [('source', 'id int4', 'af_perf_read'),
                                   ('invalid', 'id int4', 'af_unknown_query'),
                                   ('metrics', 'cancel_count bigint', 'af_reader_metrics')]:
        execute(sql.SQL('CREATE FOREIGN TABLE {} ({}) SERVER {} OPTIONS (table_name {})').format(
            relation(table), sql.SQL(columns), sql.Identifier(name), sql.Literal(remote)))
    for optimizer in ('on', 'off'):
        execute(f'SET optimizer={optimizer}')
        for suffix in ('', ' LIMIT 1'):
            before = cancellations()
            assert execute(sql.SQL('SELECT id FROM {}' + suffix).format(relation('source')))
            assert cancellations() == before + 1, 'query must be cancelled exactly once by QD'

        before = cancellations()
        assert execute(sql.SQL('SELECT id FROM {} UNION ALL SELECT id FROM {}').format(
            relation('source'), relation('source')))
        assert cancellations() == before + 2, 'each scan must retain its own owner'

        before = cancellations()
        dispatch_failure()
        assert cancellations() == before + 1, 'first Execute leaked when second dispatch failed'

        # The child error owns its scan; it must not cancel an existing parent cursor.
        execute('BEGIN')
        execute(sql.SQL('DECLARE parent_cursor CURSOR FOR SELECT id FROM {}').format(relation('source')))
        before = cancellations()
        first = execute('FETCH 1 FROM parent_cursor')
        execute('SAVEPOINT child')
        dispatch_failure()
        execute('ROLLBACK TO child')
        assert cancellations() == before + 1, 'child rollback cancelled parent query'
        second = execute('FETCH 1 FROM parent_cursor')
        assert first and second and first != second
        execute('CLOSE parent_cursor')
        assert cancellations() == before + 2, 'parent cursor was not closed exactly once'
        execute('COMMIT')

        # Core reparents a surviving portal when its creating subtransaction commits.
        before = cancellations()
        execute('BEGIN')
        execute('SAVEPOINT child')
        execute(sql.SQL('DECLARE child_cursor CURSOR FOR SELECT id FROM {}').format(relation('source')))
        execute('RELEASE child')
        assert execute('FETCH 1 FROM child_cursor')
        assert cancellations() == before, 'subcommit prematurely released cursor owner'
        execute('ROLLBACK')
        assert cancellations() == before + 1, 'top-level abort leaked reparented cursor'
        print(f'PASS optimizer={optimizer}: QD completion/LIMIT, multiple scans, failed dispatch, '
              'child abort and reparented cursor cleanup', flush=True)
finally:
    execute('ROLLBACK')
    execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(name)))
    execute(sql.SQL('DROP SERVER IF EXISTS {} CASCADE').format(sql.Identifier(name)))
    connection.close()
    observer.close()
PY
