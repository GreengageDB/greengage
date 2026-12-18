#!/usr/bin/env bash
set -euo pipefail
export FLIGHTSQL_SYNTHETIC_HOST="${FLIGHTSQL_SYNTHETIC_HOST:-flightsql-synthetic}"
export FLIGHTSQL_SYNTHETIC_PORT="${FLIGHTSQL_SYNTHETIC_PORT:-9015}"

python3 - <<'PY'
import os
import re
import struct

import psycopg2
from psycopg2 import sql

suffix = os.environ.get('FLIGHTSQL_TEST_SUFFIX', str(os.getpid()))
if not re.fullmatch(r'[a-z0-9_]{1,30}', suffix):
    raise ValueError('invalid FLIGHTSQL_TEST_SUFFIX')
schema = f'flightsql_interval_{suffix}'
server = f'{schema}_server'
connection = psycopg2.connect(dbname=os.environ.get('PGDATABASE', 'postgres'))
connection.autocommit = True

# (fixture, local type, months, days, microseconds). Do not use interval equality
# or extract(epoch): they normalize components or pass through floating point.
valid = [
    ('zero', 'interval', 0, 0, 0),
    ('trailing_zeros', 'interval', 0, 0, 1000001),
    ('negative', 'interval', 0, 0, -1000001),
    ('clock', 'interval', 0, 0, 45296123456),
    ('negative_clock', 'interval', 0, 0, -45296123456),
    ('verbose', 'interval', -14, -3, -14706123456),
    ('mixed_signs', 'interval', 10, 3, -14706123456),
    ('sql', 'interval', 14, 3, 14706123456),
    ('iso', 'interval', 14, 3, 14706123456),
    ('iso_alternative', 'interval', 14, 3, 14706123456),
    ('iso_large', 'interval', 0, 0, 2000000000000001),
    ('iso_large_negative', 'interval', 0, 0, -2000000000000001),
    ('iso_large_hours', 'interval', 0, 0, 7200000000000000018),
    ('fraction_day', 'interval', 0, 0, 8640),
    ('fraction_day_long', 'interval', 0, 0, 108),
    ('fraction_hour', 'interval', 0, 0, 36),
    ('fraction_minute', 'interval', 0, 0, 6),
    ('fraction_week', 'interval', 0, 3, 43200000000),
    ('fraction_month', 'interval', 1, 15, 0),
    ('fraction_year', 'interval', 15, 0, 0),
    ('day_and_time', 'interval', 0, 1, 43200000000),
    ('combined_iso', 'interval', 0, 0, 1),
    ('combined_pg', 'interval', 0, 0, 1),
    ('combined_negative', 'interval', 0, 0, -1),
    ('combined_opposite_iso', 'interval', 0, 0, 1),
    ('combined_opposite_pg', 'interval', 0, 0, 1),
    ('combined_cancel', 'interval', 0, 0, 0),
    ('combined_subunits', 'interval', 0, 0, 1),
    ('precision_exact', 'interval(3)', 0, 0, 1234000),
    ('year_month', 'interval year to month', 27, 0, 0),
    ('day_hour', 'interval day to hour', 0, 2, 10800000000),
    ('hour_minute', 'interval hour to minute', 0, 0, 7380000000),
    ('minute_second', 'interval minute to second(3)', 0, 0, 123123000),
    ('implicit', 'interval second(0)', 0, 0, 2000000),
    # Text exchange decodes without typmod before checking exact representability.
    ('implicit_clock', 'interval minute to second', 0, 0, 3720000000),
    # Each field fits the core input limit; their exact sum reaches int64 edges.
    ('int64_max', 'interval', 0, 0, 2**63 - 1),
    ('int64_min', 'interval', 0, 0, -(2**63)),
    ('int64_max', 'interval(6)', 0, 0, 2**63 - 1),
    ('int64_min', 'interval(6)', 0, 0, -(2**63)),
    ('int64_precision4', 'interval(4)', 0, 0, 9223372036854775800),
    ('int64_precision4_negative', 'interval(4)', 0, 0, -9223372036854775800),
    ('canonical_day_clock', 'interval', 0, 999999, 5025500001),
    ('canonical_zero_tail', 'interval', 0, 999999, 5025500001),
    ('canonical_zero_fraction', 'interval', 0, 999999, 5025000000),
    # These fixtures use LargeString offsets and the exact arithmetic scale edge.
    ('large_combined', 'interval', 0, 0, 1),
    ('scale_limit_cancel', 'interval', 0, 0, 0),
]
invalid = [(fixture, 'interval') for fixture in (
    'below_half', 'half', 'above_half', 'negative_loss', 'mantissa_loss',
    'microsecond_tail', 'iso_mantissa_loss', 'iso_large_loss', 'clock_loss',
    'iso_alternative_loss', 'microsecond_loss', 'millisecond_loss', 'hour_loss',
    'day_loss', 'month_loss', 'year_loss', 'combined_loss',
)] + [
    ('precision_loss', 'interval(3)'),
    ('range_loss', 'interval day'),
    ('fraction_year', 'interval year'),
    ('fraction_month', 'interval month'),
] + [('implicit', f'interval {unit}') for unit in ('year', 'month', 'day', 'hour', 'minute')]
invalid = [(*case, '22008', 'exact') for case in invalid] + [
    ('canonical_precision_loss', 'interval', '22008', 'exact'),
    ('int64_max', 'interval(5)', '22008', 'exact'),
    ('int64_min', 'interval(5)', '22008', 'exact'),
    ('int64_above', 'interval', '22008', 'out of range'),
    ('int64_below', 'interval', '22008', 'out of range'),
    # ISO text accepts decimal numbers, not the libc-specific hexadecimal form.
    ('hex_rejected', 'interval', '22007', 'invalid input syntax'),
    ('large_loss', 'interval', '22008', 'exact'),
    ('scale_above', 'interval', '22008', 'exact decimal precision limit'),
    ('scale_above_negative', 'interval', '22008', 'exact decimal precision limit'),
]


def execute(query, parameters=None):
    with connection.cursor() as cursor:
        cursor.execute(query, parameters)
        return cursor.fetchall() if cursor.description else None


def relation(name):
    return sql.Identifier(schema, name)


def read_value(table):
    return execute(sql.SQL("SELECT encode(pg_catalog.interval_send(value), 'hex') FROM {}").format(
        relation(table)))


def assert_exact(table, months, days, microseconds):
    expected = [(struct.pack('!qii', microseconds, days, months).hex(),)]
    actual = read_value(table)
    assert actual == expected, (table, 'interval components changed', expected, actual)


def assert_rejected(table, sqlstate, message):
    try:
        read_value(table)
    except psycopg2.Error as error:
        assert error.pgcode == sqlstate, (table, 'wrong SQLSTATE', error.pgcode, str(error))
        assert message in error.diag.message_primary.lower(), (table, 'wrong error', str(error))
    else:
        raise AssertionError((table, 'invalid text interval was silently accepted'))


created_schema = False
created_server = False
try:
    execute('CREATE EXTENSION IF NOT EXISTS arrowflight')
    execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
    created_schema = True
    execute(sql.SQL('''CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw
        OPTIONS (host {}, port {}, predicate_pushdown 'false', timeout_ms '10000')''').format(
        sql.Identifier(server), sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_HOST']),
        sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_PORT'])))
    created_server = True
    for prefix, cases in (('valid', valid), ('invalid', invalid)):
        for index, case in enumerate(cases):
            fixture, local_type = case[:2]
            execute(sql.SQL('CREATE FOREIGN TABLE {} (value {}) SERVER {} OPTIONS (table_name {})').format(
                relation(f'{prefix}_{index}'), sql.SQL(local_type), sql.Identifier(server),
                sql.Literal(f'af_review_interval_text_{fixture}')))

    backend_pid = execute('SELECT pg_backend_pid()')
    for optimizer in ('off', 'on'):
        execute(f'SET optimizer={optimizer}')
        execute("SET intervalstyle='postgres'")
        for index, (fixture, local_type, months, days, microseconds) in enumerate(valid):
            assert_exact(f'valid_{index}', months, days, microseconds)
        for index, (fixture, local_type, sqlstate, message) in enumerate(invalid):
            assert_rejected(f'invalid_{index}', sqlstate, message)
            # A failed remote conversion must leave this same session usable.
            assert execute('SELECT pg_backend_pid()') == backend_pid
            assert_exact('valid_1', 0, 0, 1000001)

        execute('BEGIN')
        for attempt in range(12):
            execute('SAVEPOINT interval_conversion')
            index = attempt % len(invalid)
            assert_rejected(f'invalid_{index}', *invalid[index][2:])
            execute('ROLLBACK TO SAVEPOINT interval_conversion')
            execute('RELEASE SAVEPOINT interval_conversion')
            assert_exact('valid_1', 0, 0, 1000001)
        execute('COMMIT')
        assert execute('SELECT pg_backend_pid()') == backend_pid
        print(f'PASS optimizer={optimizer}: {len(valid)} exact text intervals, '
              f'{len(invalid)} rejected precision/range/syntax errors, 12 savepoint recoveries; '
              'month/day/time bytes preserved', flush=True)
finally:
    if not connection.closed:
        execute('ROLLBACK')
        if created_schema:
            execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
        if created_server:
            execute(sql.SQL('DROP SERVER {}').format(sql.Identifier(server)))
        connection.close()
PY
