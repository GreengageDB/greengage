#!/usr/bin/env bash
# Admission control and ownership recovery against an isolated synthetic server.
set -euo pipefail
: "${FLIGHTSQL_RESOURCE_HOST:=flightsql-synthetic}"
: "${FLIGHTSQL_RESOURCE_PORT:=9015}"
: "${FLIGHTSQL_RESOURCE_SEGMENTS:=3}"
suffix="${FLIGHTSQL_TEST_SUFFIX:-$$}"
schema="af_resource_${suffix}"
server="af_resource_server_${suffix}"
vmem_log="$(mktemp)"
vmem_pid=""
vmem_tag="af_resource_vmem_${suffix}"
cleanup() {
  if [[ -n "${vmem_pid}" ]]; then
    psql -X -qAt postgres -c "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='${vmem_tag}'" >/dev/null 2>&1 || true
    wait "${vmem_pid}" 2>/dev/null || true
  fi
  rm -f "${vmem_log}"
  psql -X -q -v ON_ERROR_STOP=0 postgres -c \
    "DROP SCHEMA IF EXISTS ${schema} CASCADE; DROP SERVER IF EXISTS ${server} CASCADE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

psql -X -v ON_ERROR_STOP=1 postgres <<SQL
CREATE EXTENSION IF NOT EXISTS arrowflight;
CREATE SCHEMA ${schema};
CREATE SERVER ${server} FOREIGN DATA WRAPPER flightsql_fdw
  OPTIONS(host '${FLIGHTSQL_RESOURCE_HOST}', port '${FLIGHTSQL_RESOURCE_PORT}', predicate_pushdown 'false', max_plan_bytes '4096');
CREATE FOREIGN TABLE ${schema}.source
(id int4, segid int4, label text, active bool, amount float8, d date, ts timestamp)
SERVER ${server} OPTIONS(table_name 'af_perf_read');
CREATE FOREIGN TABLE ${schema}.sink
(id int4, segid int4, label text, active bool, amount float8, d date, ts timestamp)
SERVER ${server} OPTIONS(table_name 'af_perf_write');
CREATE FOREIGN TABLE ${schema}.slow (id int4)
SERVER ${server} OPTIONS(table_name 'af_perf_read_slow_batch');

SET arrowflight.max_memory_mb = 16;
DO \$\$
DECLARE i int;
BEGIN
  FOR i IN 1..20 LOOP
    BEGIN
      PERFORM count(*) FROM ${schema}.source;
      RAISE EXCEPTION 'memory admission unexpectedly succeeded';
    EXCEPTION WHEN out_of_memory THEN
      IF position('Arrow Flight memory reservation limit exceeded' in SQLERRM) = 0 THEN RAISE; END IF;
    END;
  END LOOP;
END
\$\$;
RESET arrowflight.max_memory_mb;

-- An INSERT from a foreign scan owns a reader and writer on the same QE.
SET optimizer = off;
SET arrowflight.max_active_resources = 1;
DO \$\$
DECLARE i int;
BEGIN
  FOR i IN 1..5 LOOP
    BEGIN
      INSERT INTO ${schema}.sink SELECT * FROM ${schema}.source;
      RAISE EXCEPTION 'active stream admission unexpectedly succeeded';
    EXCEPTION WHEN configuration_limit_exceeded THEN
      IF position('Arrow Flight active resource limit exceeded' in SQLERRM) = 0 THEN RAISE; END IF;
    END;
  END LOOP;
END
\$\$;
RESET arrowflight.max_active_resources;

-- A portal opened by the parent transaction survives a failed child owner.
DO \$\$
DECLARE
  parent_cursor refcursor;
  first_id int;
  next_id int;
BEGIN
  OPEN parent_cursor FOR SELECT id FROM ${schema}.source;
  FETCH parent_cursor INTO first_id;
  BEGIN
    SET LOCAL arrowflight.max_memory_mb = 16;
    PERFORM count(*) FROM ${schema}.source;
    RAISE EXCEPTION 'child memory admission unexpectedly succeeded';
  EXCEPTION WHEN out_of_memory THEN
    IF position('Arrow Flight memory reservation limit exceeded' in SQLERRM) = 0 THEN RAISE; END IF;
  END;
  FETCH parent_cursor INTO next_id;
  IF first_id IS NULL OR next_id IS NULL OR first_id = next_id THEN
    RAISE EXCEPTION 'parent cursor was not preserved across child rollback';
  END IF;
  CLOSE parent_cursor;
END
\$\$;

-- The same session must recover after both rejected reservations and QE aborts.
DO \$\$
DECLARE actual bigint;
BEGIN
  SELECT count(*) INTO actual FROM ${schema}.source;
  IF actual <= 0 THEN RAISE EXCEPTION 'empty result after resource admission failure'; END IF;
  INSERT INTO ${schema}.sink SELECT * FROM ${schema}.source;
END
\$\$;
SQL
# Inspect actual Greengage vmem accounting while the QEs wait on DoGet.
PGAPPNAME="${vmem_tag}" PGOPTIONS='-c statement_timeout=15000' \
  psql -X -qAt -v ON_ERROR_STOP=1 postgres -c "SELECT count(*) FROM ${schema}.slow" >"${vmem_log}" 2>&1 &
vmem_pid=$!
charged=0
for _ in {1..60}; do
  charged="$(psql -X -qAt -v ON_ERROR_STOP=1 postgres -c "
    SELECT count(*) FROM gp_toolkit.resgroup_session_level_memory_consumption
    WHERE segid >= 0 AND vmem_mb >= 40 AND sess_id IN
      (SELECT sess_id FROM pg_stat_activity WHERE application_name='${vmem_tag}')")"
  if (( charged >= FLIGHTSQL_RESOURCE_SEGMENTS )); then break; fi
  sleep 0.1
done
psql -X -qAt postgres -c "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='${vmem_tag}'" >/dev/null
wait "${vmem_pid}" && { cat "${vmem_log}"; exit 1; }
vmem_pid=""
if (( charged < FLIGHTSQL_RESOURCE_SEGMENTS )); then
  cat "${vmem_log}"
  echo "Flight SQL reservations were not visible in vmem on every expected QE" >&2
  exit 1
fi
printf 'flightsql_resource_vmem_accounting=ok\nflightsql_resource_parent_cursor_survives_subabort=ok\n'
printf 'flightsql_resource_memory_admission=ok\nflightsql_resource_active_stream_admission=ok\nflightsql_resource_abort_recovery=ok\n'
