#!/usr/bin/env bash
set -euo pipefail

: "${FLIGHTSQL_SYNTHETIC_HOST:=flightsql-synthetic}"
: "${FLIGHTSQL_SYNTHETIC_PORT:=9015}"
suffix="${FLIGHTSQL_TEST_SUFFIX:-$$}"
[[ "${suffix}" =~ ^[a-z0-9_]{1,30}$ ]] || exit 1
databases=()
cleanup() {
  for database in "${databases[@]}"; do
    dropdb "${database}" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT
for encoding in LATIN1 SQL_ASCII; do
  database="flightsql_encoding_${suffix}_${encoding,,}"
  if ! creation_error="$(createdb --template=template0 --encoding="${encoding}" --lc-collate=C --lc-ctype=C "${database}" 2>&1)"; then
    if [[ "${encoding}" == SQL_ASCII && "${creation_error}" == *"server encoding 'SQL_ASCII' is not supported"* ]]; then
      printf 'SKIP: this Greengage build does not support SQL_ASCII databases\n'
      continue
    fi
    printf '%s\n' "${creation_error}" >&2
    exit 1
  fi
  databases+=("${database}")
  PGCLIENTENCODING=UTF8 psql -X -q -v ON_ERROR_STOP=1 -d "${database}" \
    -v host="${FLIGHTSQL_SYNTHETIC_HOST}" -v port="${FLIGHTSQL_SYNTHETIC_PORT}" <<'SQL'
CREATE EXTENSION arrowflight;
CREATE SERVER encoding_server FOREIGN DATA WRAPPER flightsql_fdw
  OPTIONS (host :'host', port :'port', predicate_pushdown 'false');
CREATE FOREIGN TABLE encoding_read(value text) SERVER encoding_server
  OPTIONS (table_name 'af_review_text_valid');
CREATE FOREIGN TABLE encoding_write(text_value text) SERVER encoding_server
  OPTIONS (table_name 'af_perf_write_types');
SQL
  if [[ "${encoding}" == LATIN1 ]]; then
    expected=636166e9
    expression="convert_from(decode('636166e9','hex'),'LATIN1')"
  else
    expected=636166c3a9
    expression="convert_from(decode('636166c3a9','hex'),'SQL_ASCII')"
  fi
  actual="$(PGCLIENTENCODING=UTF8 psql -X -qAt -v ON_ERROR_STOP=1 -d "${database}" \
    -c "SELECT encode(convert_to(value,'${encoding}'),'hex') FROM encoding_read")"
  [[ "${actual}" == "${expected}" ]] || {
    printf 'FAIL: %s inbound encoding: expected %s got %s\n' "${encoding}" "${expected}" "${actual}" >&2
    exit 1
  }
  PGCLIENTENCODING=UTF8 psql -X -q -v ON_ERROR_STOP=1 -d "${database}" \
    -c "INSERT INTO encoding_write VALUES (${expression})"
  printf 'PASS: %s inbound and outbound UTF8 conversion with UTF8 client encoding\n' "${encoding}"
  if [[ "${encoding}" == SQL_ASCII ]]; then
    if PGCLIENTENCODING=UTF8 psql -X -q -v ON_ERROR_STOP=1 -d "${database}" \
      -c "INSERT INTO encoding_write VALUES (convert_from(decode('ff','hex'),'SQL_ASCII'))" \
      >/tmp/flightsql_encoding_${suffix}.log 2>&1; then
      printf 'FAIL: SQL_ASCII writer accepted invalid UTF8\n' >&2
      exit 1
    fi
    printf 'PASS: SQL_ASCII outbound invalid UTF8 rejected\n'
  fi
done
