#!/usr/bin/env bash
set -euo pipefail
# Run against the synthetic Flight SQL fixture and a coordinator with QEs.
export FLIGHTSQL_SYNTHETIC_HOST="${FLIGHTSQL_SYNTHETIC_HOST:-flightsql-synthetic}"
export FLIGHTSQL_SYNTHETIC_PORT="${FLIGHTSQL_SYNTHETIC_PORT:-9015}"
python3 - <<'PY'
import os
import threading
import time

import psycopg2
from psycopg2 import sql

control = psycopg2.connect(dbname='postgres')
control.autocommit = True
name = f'flightsql_writer_review_{os.getpid()}'


def execute(query, parameters=None):
    with control.cursor() as cursor:
        cursor.execute(query, parameters)
        return cursor.fetchall() if cursor.description else None


def qualified(relation):
    return sql.SQL('{}.{}').format(sql.Identifier(name), sql.Identifier(relation))


try:
    execute('CREATE EXTENSION IF NOT EXISTS arrowflight')
    execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(name)))
    execute(sql.SQL('''CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw
        OPTIONS (host {}, port {}, timeout_ms '0', batch_rows '64')''').format(
        sql.Identifier(name), sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_HOST']),
        sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_PORT'])))
    for table, columns, remote in (
        ('amounts', 'amount numeric(10,2)', 'af_perf_write_types'),
        ('clocks', 'clock time', 'af_perf_write_types'),
        ('stall_start', 'id int4, payload text', 'af_perf_write_stall_start'),
        ('stall_finish', 'id int4, payload text', 'af_perf_write_stall_finish'),
    ):
        execute(sql.SQL('CREATE FOREIGN TABLE {} ({}) SERVER {} OPTIONS (table_name {})').format(
            qualified(table), sql.SQL(columns), sql.Identifier(name), sql.Literal(remote)))
    execute(sql.SQL('CREATE TYPE {} AS (amount numeric(10,2))').format(qualified('amount_row')))
    execute(sql.SQL('''CREATE FUNCTION {}(numeric) RETURNS {} LANGUAGE SQL STABLE
        AS 'SELECT $1' ''').format(qualified('raw_amount'), qualified('amount_row')))
    for optimizer in ('on', 'off'):
        execute(f'SET optimizer = {optimizer}')
        value = execute(sql.SQL('SELECT ({}(1.234)).amount::text').format(qualified('raw_amount')))
        assert value == [('1.234',)], ('composite fixture normalized unexpectedly', value)
        execute(sql.SQL('INSERT INTO {} SELECT ({}(1.2)).amount').format(
            qualified('amounts'), qualified('raw_amount')))
        for attempt in range(8):
            try:
                execute(sql.SQL('INSERT INTO {} SELECT ({}(1.234)).amount').format(
                    qualified('amounts'), qualified('raw_amount')))
                raise AssertionError('inexact numeric insert succeeded')
            except psycopg2.Error as error:
                assert 'rescal' in str(error).lower() or 'loss' in str(error).lower(), str(error)
        try:
            execute(sql.SQL("INSERT INTO {} VALUES ('24:00:00')").format(qualified('clocks')))
            raise AssertionError('Arrow-invalid time 24:00 insert succeeded')
        except psycopg2.Error as error:
            assert error.pgcode == '22008', (error.pgcode, str(error))
        execute(sql.SQL('INSERT INTO {} SELECT ({}(1.2)).amount').format(
            qualified('amounts'), qualified('raw_amount')))
        print(f'PASS optimizer={optimizer} exact composite numeric, repeated errors, time24', flush=True)

        for phase in ('stall_start', 'stall_finish'):
            for action in ('timeout', 'cancel', 'terminate'):
                connection = psycopg2.connect(dbname='postgres')
                connection.autocommit = True
                with connection.cursor() as cursor:
                    cursor.execute(f'SET optimizer = {optimizer}')
                    cursor.execute('SET statement_timeout = 500' if action == 'timeout'
                                   else 'SET statement_timeout = 15000')
                query = sql.SQL('INSERT INTO {} SELECT i, repeat(\'x\', 32768) '
                                'FROM generate_series(1, {}) i').format(
                    qualified(phase), sql.Literal(100000 if phase == 'stall_start' else 1))
                result = []

                def ingest():
                    try:
                        with connection.cursor() as cursor:
                            cursor.execute(query)
                        result.append('unexpected success')
                    except psycopg2.Error as error:
                        result.append(error.pgcode)

                worker = threading.Thread(target=ingest)
                start = time.monotonic()
                worker.start()
                try:
                    if action != 'timeout':
                        time.sleep(0.5)
                        function = 'pg_cancel_backend' if action == 'cancel' else 'pg_terminate_backend'
                        assert execute(f'SELECT {function}(%s)', (connection.get_backend_pid(),)) == [(True,)]
                    worker.join(5)
                    elapsed = time.monotonic() - start
                    assert not worker.is_alive(), (optimizer, phase, action, 'writer still blocked')
                    assert elapsed < 5, (optimizer, phase, action, elapsed)
                    if action == 'terminate':
                        assert result in (['57P01'], [None]), result
                    else:
                        assert result == ['57014'], (optimizer, phase, action, result)
                        with connection.cursor() as cursor:
                            cursor.execute('SELECT 1')
                            assert cursor.fetchone() == (1,)
                    print(f'PASS optimizer={optimizer} writer={phase} action={action} elapsed={elapsed:.3f}s', flush=True)
                finally:
                    if worker.is_alive():
                        execute('SELECT pg_terminate_backend(%s)', (connection.get_backend_pid(),))
                    worker.join(20)
                    connection.close()
finally:
    execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(name)))
    execute(sql.SQL('DROP SERVER IF EXISTS {}').format(sql.Identifier(name)))
    control.close()
PY
