#!/usr/bin/env bash
set -euo pipefail
export FLIGHTSQL_SYNTHETIC_HOST="${FLIGHTSQL_SYNTHETIC_HOST:-flightsql-synthetic}"
export FLIGHTSQL_SYNTHETIC_PORT="${FLIGHTSQL_SYNTHETIC_PORT:-9015}"
python3 - <<'PY'
import os
import psycopg2
from psycopg2 import sql

connection = psycopg2.connect(dbname='postgres')
connection.autocommit = True
name = f'flightsql_permissions_{os.getpid()}'
role = name + '_role'
offline = name + '_offline'
online = name + '_online'


def execute(query):
    with connection.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchall() if cursor.description else None


def relation(table):
    return sql.Identifier(name, table)


def denied(query):
    try:
        execute(query)
    except psycopg2.Error as error:
        assert error.pgcode == '42501', ('remote work preceded ACL check', error.pgcode, str(error))
    else:
        raise AssertionError('missing permission error')


try:
    execute('CREATE EXTENSION IF NOT EXISTS arrowflight')
    execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(name)))
    execute(sql.SQL('CREATE ROLE {}').format(sql.Identifier(role)))
    execute(sql.SQL("CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw OPTIONS "
                    "(host '127.0.0.1', port '1', timeout_ms '500')").format(sql.Identifier(offline)))
    execute(sql.SQL('CREATE SERVER {} FOREIGN DATA WRAPPER flightsql_fdw '
                    'OPTIONS (host {}, port {})').format(sql.Identifier(online),
                    sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_HOST']),
                    sql.Literal(os.environ['FLIGHTSQL_SYNTHETIC_PORT'])))
    for table, server in [('denied', offline), ('allowed', online)]:
        execute(sql.SQL('CREATE FOREIGN TABLE {} (id int4, label text) SERVER {} '
                        "OPTIONS (table_name 'af_perf_read')").format(relation(table), sql.Identifier(server)))
    execute(sql.SQL('CREATE VIEW {} AS SELECT id FROM {}').format(relation('owned_view'), relation('allowed')))
    execute(sql.SQL('GRANT USAGE ON SCHEMA {} TO {}').format(sql.Identifier(name), sql.Identifier(role)))
    for server in [offline, online]:
        execute(sql.SQL('GRANT USAGE ON FOREIGN SERVER {} TO {}').format(sql.Identifier(server), sql.Identifier(role)))
    execute(sql.SQL('GRANT SELECT(id) ON {} TO {}').format(relation('allowed'), sql.Identifier(role)))
    execute(sql.SQL('GRANT SELECT ON {} TO {}').format(relation('owned_view'), sql.Identifier(role)))
    for optimizer in ('on', 'off'):
        execute(f'SET optimizer={optimizer}')
        execute(sql.SQL('SET ROLE {}').format(sql.Identifier(role)))
        for query in [sql.SQL('SELECT id FROM {}').format(relation('denied')),
                      sql.SQL('EXPLAIN ANALYZE SELECT id FROM {}').format(relation('denied')),
                      sql.SQL('INSERT INTO {} (id) VALUES (1)').format(relation('denied')),
                      sql.SQL('SELECT label FROM {}').format(relation('allowed'))]:
            denied(query)
        assert execute(sql.SQL('SELECT count(id) FROM {}').format(relation('allowed')))[0][0] > 0
        assert execute(sql.SQL('SELECT count(*) FROM {}').format(relation('owned_view')))[0][0] > 0
        execute('RESET ROLE')
        print(f'PASS optimizer={optimizer}: ACL before RPC, column privileges and view owner', flush=True)
finally:
    execute('RESET ROLE')
    execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(name)))
    for server in [offline, online]:
        execute(sql.SQL('DROP SERVER IF EXISTS {} CASCADE').format(sql.Identifier(server)))
    execute(sql.SQL('DROP ROLE IF EXISTS {}').format(sql.Identifier(role)))
    connection.close()
PY
