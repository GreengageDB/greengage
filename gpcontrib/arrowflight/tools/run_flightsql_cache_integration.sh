#!/usr/bin/env bash
set -euo pipefail

# Use a dedicated fixture instance: these assertions count GetSqlInfo calls.
: "${FLIGHTSQL_CACHE_HOST:=flightsql-cache}"
: "${FLIGHTSQL_CACHE_PORT:=9053}"
: "${FLIGHTSQL_SECURE_HOST:=flightsql-synthetic-secure}"
: "${FLIGHTSQL_SECURE_PORT:=9019}"
: "${FLIGHTSQL_SECURE_ENDPOINT:=grpc+tls://flightsql-synthetic-secure-alias:9019}"
: "${FLIGHTSQL_SECURITY_DIR:=/tmp/flightsql-security}"
suffix="${FLIGHTSQL_TEST_SUFFIX:-$$}"
[[ "${suffix}" =~ ^[a-z0-9_]{1,30}$ ]] || exit 1
schema="flightsql_cache_${suffix}"
server="${schema}_server"
secure_server="${schema}_secure"
role="${schema}_role"
credential_dir="$(mktemp -d /tmp/flightsql-cache-credentials.XXXXXXXX)"
cp "${FLIGHTSQL_SECURITY_DIR}/token" "${credential_dir}/original"
cp "${credential_dir}/original" "${credential_dir}/token"
psql_cmd=(psql -X -q -v ON_ERROR_STOP=1 postgres)
cleanup() {
  "${psql_cmd[@]}" -v schema="${schema}" -v server="${server}" \
    -v secure_server="${secure_server}" -v role="${role}" >/dev/null 2>&1 <<'SQL' || true
DROP SCHEMA IF EXISTS :"schema" CASCADE;
DROP SERVER IF EXISTS :"server";
DROP SERVER IF EXISTS :"secure_server";
DROP ROLE IF EXISTS :"role";
SQL
  rm -rf "${credential_dir}"
}
trap cleanup EXIT

# Every operation below runs in the same backend, including transactions and
# SET ROLE. New psql sessions would exercise only cold cache misses.
"${psql_cmd[@]}" -v schema="${schema}" -v server="${server}" \
  -v secure_server="${secure_server}" -v role="${role}" \
  -v host="${FLIGHTSQL_CACHE_HOST}" -v port="${FLIGHTSQL_CACHE_PORT}" \
  -v secure_host="${FLIGHTSQL_SECURE_HOST}" -v secure_port="${FLIGHTSQL_SECURE_PORT}" \
  -v secure_endpoint="${FLIGHTSQL_SECURE_ENDPOINT}" \
  -v ca="${FLIGHTSQL_SECURITY_DIR}/ca.pem" \
  -v cert="${FLIGHTSQL_SECURITY_DIR}/client.pem" \
  -v key="${FLIGHTSQL_SECURITY_DIR}/client.key" \
  -v token="${credential_dir}/token" <<SQL
CREATE EXTENSION IF NOT EXISTS arrowflight;
CREATE SCHEMA :"schema";
CREATE SERVER :"server" FOREIGN DATA WRAPPER flightsql_fdw
  OPTIONS (host :'host', port :'port', write_transaction_mode 'auto_commit');
CREATE FOREIGN TABLE :"schema".target (id int) SERVER :"server"
  OPTIONS (table_name 'af_perf_write');
CREATE FOREIGN TABLE :"schema".metrics (sql_info_count bigint) SERVER :"server"
  OPTIONS (table_name 'af_cache_metrics');
CREATE ROLE :"role";
GRANT USAGE ON SCHEMA :"schema" TO :"role";
GRANT USAGE ON FOREIGN SERVER :"server" TO :"role";
GRANT INSERT ON :"schema".target TO :"role";
GRANT SELECT ON :"schema".metrics TO :"role";
SET search_path = :"schema", pg_catalog;
CREATE FUNCTION pg_temp.assert_count(expected bigint, label text)
RETURNS void LANGUAGE plpgsql AS \$\$
DECLARE actual bigint;
BEGIN
  SELECT sql_info_count INTO STRICT actual FROM metrics;
  IF actual <> expected THEN
    RAISE EXCEPTION '%: expected % capability requests, observed %', label, expected, actual;
  END IF;
  RAISE NOTICE 'PASS: %', label;
END
\$\$;
SELECT sql_info_count AS initial FROM metrics \gset
INSERT INTO target VALUES (1);
SELECT pg_temp.assert_count(:initial + 1, 'cold capability discovery');
INSERT INTO target VALUES (2);
SELECT pg_temp.assert_count(:initial + 1, 'same backend cache hit');
ALTER SERVER :"server" OPTIONS (ADD timeout_ms '12000');
INSERT INTO target VALUES (3);
SELECT pg_temp.assert_count(:initial + 2, 'ALTER SERVER connection option invalidates key');
ALTER SERVER :"server" OPTIONS (DROP timeout_ms);
INSERT INTO target VALUES (4);
SELECT pg_temp.assert_count(:initial + 2, 'restored connection options reuse cached metadata');
SET ROLE :"role";
INSERT INTO target VALUES (5);
SELECT pg_temp.assert_count(:initial + 3, 'effective user isolation');
RESET ROLE;
INSERT INTO target VALUES (6);
SELECT pg_temp.assert_count(:initial + 3, 'original user cache survives role change');
DO \$\$
BEGIN
  FOR i IN 1..17 LOOP
    IF i = 1 THEN
      EXECUTE 'ALTER SERVER ${server} OPTIONS (ADD timeout_ms ''20001'')';
    ELSE
      EXECUTE format('ALTER SERVER ${server} OPTIONS (SET timeout_ms %L)', (20000 + i)::text);
    END IF;
    INSERT INTO target VALUES (i);
  END LOOP;
END
\$\$;
SELECT pg_temp.assert_count(:initial + 20, 'bounded cache admits distinct keys');
ALTER SERVER :"server" OPTIONS (DROP timeout_ms);
INSERT INTO target VALUES (7);
SELECT pg_temp.assert_count(:initial + 21, 'least recently used entry is evicted');
SELECT pg_sleep(31);
INSERT INTO target VALUES (8);
SELECT pg_temp.assert_count(:initial + 22, 'capability TTL expires');
CREATE SERVER :"secure_server" FOREIGN DATA WRAPPER flightsql_fdw
  OPTIONS (host :'secure_host', port :'secure_port', tls 'true',
    tls_ca_file :'ca', tls_client_cert_file :'cert', tls_client_key_file :'key',
    auth_token_file :'token', endpoint_location_allowlist :'secure_endpoint',
    write_transaction_mode 'auto_commit');
CREATE FOREIGN TABLE secure_target (id int) SERVER :"secure_server"
  OPTIONS (table_name 'af_perf_write');
CREATE FOREIGN TABLE secure_metrics (sql_info_count bigint) SERVER :"secure_server"
  OPTIONS (table_name 'af_cache_metrics');
CREATE FUNCTION pg_temp.assert_secure_count(expected bigint, label text)
RETURNS void LANGUAGE plpgsql AS \$\$
DECLARE actual bigint;
BEGIN
  SELECT sql_info_count INTO STRICT actual FROM secure_metrics;
  IF actual <> expected THEN
    RAISE EXCEPTION '%: expected % capability requests, observed %', label, expected, actual;
  END IF;
  RAISE NOTICE 'PASS: %', label;
END
\$\$;
SELECT sql_info_count AS secure_initial FROM secure_metrics \gset
INSERT INTO secure_target VALUES (1);
SELECT pg_temp.assert_secure_count(:secure_initial + 1, 'TLS capability discovery');
INSERT INTO secure_target VALUES (2);
SELECT pg_temp.assert_secure_count(:secure_initial + 1, 'unchanged credential cache hit');
\! touch '${credential_dir}/token'
INSERT INTO secure_target VALUES (3);
SELECT pg_temp.assert_secure_count(:secure_initial + 2, 'in-place credential timestamp invalidation');
\! cp '${credential_dir}/token' '${credential_dir}/token.new' && mv '${credential_dir}/token.new' '${credential_dir}/token'
INSERT INTO secure_target VALUES (4);
SELECT pg_temp.assert_secure_count(:secure_initial + 3, 'atomic credential replacement invalidation');
\! printf 'invalid-cache-test-credential' > '${credential_dir}/token'
DO \$\$
BEGIN
  BEGIN
    INSERT INTO secure_target VALUES (5);
    RAISE EXCEPTION 'invalid credential was accepted';
  EXCEPTION WHEN fdw_error THEN
    RAISE NOTICE 'PASS: rotated invalid credential is rejected';
  END;
END
\$\$;
\! cp '${credential_dir}/original' '${credential_dir}/token'
INSERT INTO secure_target VALUES (6);
SELECT pg_temp.assert_secure_count(:secure_initial + 4, 'failed discovery does not poison restored credentials');
SQL
