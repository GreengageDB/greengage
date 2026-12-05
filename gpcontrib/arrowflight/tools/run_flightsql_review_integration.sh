#!/usr/bin/env bash
set -euo pipefail

: "${FLIGHTSQL_SYNTHETIC_HOST:=flightsql-synthetic}"
: "${FLIGHTSQL_SYNTHETIC_PORT:=9015}"
suffix="${FLIGHTSQL_TEST_SUFFIX:-$$}"
[[ "${suffix}" =~ ^[a-z0-9_]{1,30}$ ]] || exit 1
schema="flightsql_review_${suffix}"
server="${schema}_server"
psql_cmd=(psql -X -q -v ON_ERROR_STOP=1 postgres)

"${psql_cmd[@]}" -v schema="${schema}" -v server="${server}" \
  -v host="${FLIGHTSQL_SYNTHETIC_HOST}" -v port="${FLIGHTSQL_SYNTHETIC_PORT}" <<'SQL'
BEGIN;
CREATE EXTENSION IF NOT EXISTS arrowflight;
CREATE SCHEMA :"schema";
CREATE SERVER :"server" FOREIGN DATA WRAPPER flightsql_fdw
  OPTIONS (host :'host', port :'port', predicate_pushdown 'false');
COMMIT;
SQL
cleanup() {
  "${psql_cmd[@]}" -v schema="${schema}" -v server="${server}" >/dev/null 2>&1 <<'SQL' || true
DROP SCHEMA :"schema" CASCADE;
DROP SERVER :"server";
SQL
}
trap cleanup EXIT

"${psql_cmd[@]}" <<SQL
CREATE TYPE ${schema}.labels AS ENUM ('present');
CREATE FOREIGN TABLE ${schema}.text_valid (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_valid');
CREATE FOREIGN TABLE ${schema}.text_nul (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_nul');
CREATE FOREIGN TABLE ${schema}.varchar_nul (value varchar(20)) SERVER ${server} OPTIONS(table_name 'af_review_text_nul');
CREATE FOREIGN TABLE ${schema}.char_nul (value char(20)) SERVER ${server} OPTIONS(table_name 'af_review_text_nul');
CREATE FOREIGN TABLE ${schema}.json_nul (value json) SERVER ${server} OPTIONS(table_name 'af_review_text_nul');
CREATE FOREIGN TABLE ${schema}.enum_nul (value ${schema}.labels) SERVER ${server} OPTIONS(table_name 'af_review_text_nul');
CREATE FOREIGN TABLE ${schema}.text_invalid (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_invalid');
CREATE FOREIGN TABLE ${schema}.text_nul32 (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_nul32');
CREATE FOREIGN TABLE ${schema}.text_nul64 (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_nul64');
CREATE FOREIGN TABLE ${schema}.text_invalid32 (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_invalid32');
CREATE FOREIGN TABLE ${schema}.text_invalid64 (value text) SERVER ${server} OPTIONS(table_name 'af_review_text_invalid64');
CREATE FOREIGN TABLE ${schema}.char_long (value char(3)) SERVER ${server} OPTIONS(table_name 'af_review_text_long');
CREATE FOREIGN TABLE ${schema}.enum_invalid (value ${schema}.labels) SERVER ${server} OPTIONS(table_name 'af_review_enum_invalid');
CREATE FOREIGN TABLE ${schema}.numeric_exact (value numeric(10,2)) SERVER ${server} OPTIONS(table_name 'af_review_numeric_exact');
CREATE FOREIGN TABLE ${schema}.numeric_round (value numeric(10,2)) SERVER ${server} OPTIONS(table_name 'af_review_numeric_round');
CREATE FOREIGN TABLE ${schema}.numeric_scale_invalid (value numeric) SERVER ${server} OPTIONS(table_name 'af_review_numeric_scale_invalid');
CREATE FOREIGN TABLE ${schema}.limited (value int) SERVER ${server} OPTIONS(table_name 'af_review_limit');
CREATE FOREIGN TABLE ${schema}.time_exact (value time(3)) SERVER ${server} OPTIONS(table_name 'af_review_time_exact');
CREATE FOREIGN TABLE ${schema}.time_precise (value time(3)) SERVER ${server} OPTIONS(table_name 'af_review_time_precise');
CREATE FOREIGN TABLE ${schema}.time24 (value time) SERVER ${server} OPTIONS(table_name 'af_review_time24');
CREATE FOREIGN TABLE ${schema}.timestamp_precise (value timestamp(0)) SERVER ${server} OPTIONS(table_name 'af_review_timestamp_precise');
CREATE FOREIGN TABLE ${schema}.timestamp_naive (value timestamptz) SERVER ${server} OPTIONS(table_name 'af_review_timestamp_naive');
CREATE FOREIGN TABLE ${schema}.timestamp_zone (value timestamptz) SERVER ${server} OPTIONS(table_name 'af_review_timestamp_zone');
CREATE FOREIGN TABLE ${schema}.cidr_exact (value cidr) SERVER ${server} OPTIONS(table_name 'af_review_cidr_exact');
CREATE FOREIGN TABLE ${schema}.cidr_host (value cidr) SERVER ${server} OPTIONS(table_name 'af_review_cidr_host');
CREATE FOREIGN TABLE ${schema}.schema_reorder (value int, tag text) SERVER ${server} OPTIONS(table_name 'af_review_schema_reorder');
CREATE FOREIGN TABLE ${schema}.schema_type_change (value int, tag text) SERVER ${server} OPTIONS(table_name 'af_review_schema_type_change');
CREATE FOREIGN TABLE ${schema}.metadata (value int) SERVER ${server} OPTIONS(table_name 'af_review_metadata');
CREATE FOREIGN TABLE ${schema}.bad_offset (value text) SERVER ${server} OPTIONS(table_name 'af_review_bad_offset');
CREATE FOREIGN TABLE ${schema}.oversized (value text) SERVER ${server} OPTIONS(table_name 'af_review_oversized', max_batch_bytes '65536');
SQL
query() {
  PGOPTIONS="${PGOPTIONS:-} -c optimizer=${optimizer} -c timezone=UTC" "${psql_cmd[@]}" -Atc "$1"
}
assert_equal() {
  local label="$1" expected="$2" actual="$3"
  [[ "${actual}" == "${expected}" ]] || {
    printf 'FAIL (%s) %s: expected %s, received %s\n' "${optimizer}" "${label}" "${expected}" "${actual}" >&2
    exit 1
  }
  printf 'PASS (%s): %s\n' "${optimizer}" "${label}"
}
expect_failure() {
  local table="$1" expected="$2" output
  if output="$(query "SELECT * FROM ${schema}.${table}" 2>&1)"; then
    printf 'FAIL (%s): %s unexpectedly succeeded\n' "${optimizer}" "${table}" >&2
    exit 1
  fi
  if [[ -n "${expected}" && "${output}" != *"${expected}"* ]]; then
    printf 'FAIL (%s): %s wrong error: %s\n' "${optimizer}" "${table}" "${output}" >&2
    exit 1
  fi
  printf 'PASS (%s): %s rejected\n' "${optimizer}" "${table}"
}
for optimizer in off on; do
  assert_equal 'UTF8 text round trip' '636166c3a9' "$(query "SELECT encode(convert_to(value,'UTF8'),'hex') FROM ${schema}.text_valid")"
  query "ALTER SERVER ${server} OPTIONS (SET predicate_pushdown 'true')" >/dev/null
  assert_equal 'normal scans recheck pushed filters ignored by server' '0' "$(query "SELECT count(*) FROM ${schema}.text_valid WHERE value='not_present'")"
  query "ALTER SERVER ${server} OPTIONS (SET predicate_pushdown 'false')" >/dev/null
  assert_equal 'numeric exact typmod' '1.20' "$(query "SELECT value FROM ${schema}.numeric_exact")"
  assert_equal 'time exact typmod' '00:00:01.234' "$(query "SELECT value FROM ${schema}.time_exact")"
  assert_equal 'timezone-aware timestamp instant' '2026-01-01 00:00:00.123456+00' "$(query "SELECT value FROM ${schema}.timestamp_zone")"
  assert_equal 'CIDR network' '192.168.1.0/24' "$(query "SELECT value FROM ${schema}.cidr_exact")"
  assert_equal 'metadata-only message preserves later rows' '42' "$(query "SELECT value FROM ${schema}.metadata")"
  assert_equal 'changed endpoint column order rebuilds mapping' '4' "$(query "SELECT count(*) FROM ${schema}.schema_reorder WHERE value=42 AND tag='correct'")"
  expect_failure schema_type_change 'int64'
  assert_equal 'distributed LIMIT finishes stalled peer' '42' "$(query "SET statement_timeout='3s'; SELECT value FROM ${schema}.limited LIMIT 1")"
  for table in text_nul varchar_nul char_nul json_nul enum_nul; do expect_failure "${table}" ''; done
  expect_failure text_invalid ''
  for table in text_nul32 text_nul64; do expect_failure "${table}" 'NUL byte'; done
  for table in text_invalid32 text_invalid64; do expect_failure "${table}" ''; done
  expect_failure char_long ''
  expect_failure enum_invalid 'invalid input value for enum'
  expect_failure numeric_round 'represented exactly'
  expect_failure numeric_scale_invalid ''
  expect_failure time_precise 'represented exactly'
  expect_failure time24 'acceptable range'
  expect_failure timestamp_precise 'represented exactly'
  expect_failure timestamp_naive 'explicit timezone'
  expect_failure cidr_host 'host bits'
  expect_failure bad_offset ''
  expect_failure oversized ''
  # Repeated conversion errors in subtransactions must release their C++ batch owners.
  query "DO \$body\$
  DECLARE i int; seen int;
  BEGIN
    FOR i IN 1..12 LOOP
      BEGIN EXECUTE 'SELECT value FROM ${schema}.enum_invalid';
        RAISE EXCEPTION 'invalid enum unexpectedly accepted';
      EXCEPTION WHEN invalid_text_representation THEN NULL;
      END;
    END LOOP;
    SELECT value INTO seen FROM ${schema}.metadata;
    IF seen <> 42 THEN RAISE EXCEPTION 'reader cleanup lost rows'; END IF;
  END \$body\$;" >/dev/null
  printf 'PASS (%s): repeated decoding errors followed by successful scan\n' "${optimizer}"
done
