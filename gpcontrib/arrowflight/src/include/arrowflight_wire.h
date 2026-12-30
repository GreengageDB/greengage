/* Plain C declarations shared by PostgreSQL and the Flight runtime.
 * This header must not include PostgreSQL headers. */
#ifndef ARROWFLIGHT_WIRE_H
#define ARROWFLIGHT_WIRE_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
#define AF_NOEXCEPT noexcept
#else
#define AF_NOEXCEPT
#endif

#define AF_SCHEME "arrowflight://"
#define AF_SCHEME_LEN (sizeof(AF_SCHEME) - 1)
#define AF_MAX_HOST_LEN 255
#define AF_DEFAULT_BATCH_ROWS 8192
#define AF_DEFAULT_MAX_BATCH_BYTES (4 * 1024 * 1024)
#define AF_MAX_BATCH_BYTES (64 * 1024 * 1024 - 64 * 1024)
#define AF_MAX_PLAN_BYTES (64 * 1024 * 1024)
#define AF_DEFAULT_CONTROL_TIMEOUT_MS 30000
#define AF_MAX_TOKEN_BYTES 8192
#define AF_MAX_ENDPOINT_LOCATION_ALLOWLIST_BYTES 8192
#define AF_FDW_PROJECT_ALL (-1)
#define AF_FLIGHT_SQL_WRITE_TRANSACTION_AUTO_COMMIT "auto_commit"
#define AF_FLIGHT_SQL_WRITE_TRANSACTION_REQUIRED "required"
#define AF_FLIGHT_SQL_WRITE_ROUTING_ORIGIN "origin"
#define AF_FLIGHT_SQL_WRITE_ROUTING_PLANNED "planned"
#define AF_FLIGHT_SQL_DEFAULT_MAX_ENDPOINTS 10000
#define AF_FLIGHT_SQL_DEFAULT_MAX_PLAN_BYTES (16 * 1024 * 1024)
#define AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES (64 * 1024)
#define AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION 1
#define AF_FLIGHT_SQL_MPP_DEFAULT_LEASE_MS (5 * 60 * 1000)
#define AF_FLIGHT_SQL_MPP_CREATE_ACTION \
	"greengage.flight.sql.mpp_ingest.v1.create"
#define AF_FLIGHT_SQL_MPP_COMPLETE_ACTION \
	"greengage.flight.sql.mpp_ingest.v1.complete"
#define AF_FLIGHT_SQL_MPP_ABORT_ACTION \
	"greengage.flight.sql.mpp_ingest.v1.abort"
#define AF_FLIGHT_SQL_MPP_OPTION_VERSION "greengage.mpp.version"
#define AF_FLIGHT_SQL_MPP_OPTION_PLAN_ID "greengage.mpp.plan_id"
#define AF_FLIGHT_SQL_MPP_OPTION_ROUTE_TOKEN "greengage.mpp.route_token"
#define AF_FLIGHT_SQL_MPP_OPTION_SEGMENT_INDEX "greengage.mpp.segment_index"
#define AF_FLIGHT_SQL_MPP_OPTION_SEGMENT_COUNT "greengage.mpp.segment_count"
#define AF_FLIGHT_SQL_MPP_OPTION_CLIENT_OPERATION_ID \
	"greengage.mpp.client_operation_id"
#define AF_FLIGHT_SQL_MPP_OPTION_SCHEMA_FINGERPRINT \
	"greengage.mpp.schema_fingerprint"

typedef struct ArrowFlightConnection
{
	char		host[AF_MAX_HOST_LEN + 1];
	int			port;
	bool		tls;
} ArrowFlightConnection;

typedef struct ArrowFlightSecurityOptions
{
	char	   *tls_ca_file;
	char	   *tls_client_cert_file;
	char	   *tls_client_key_file;
	char	   *auth_token_file;
	char	   *endpoint_location_allowlist;
} ArrowFlightSecurityOptions;

typedef enum ArrowFlightSqlCapabilityState
{
	AF_FLIGHT_SQL_CAPABILITY_UNKNOWN = -1,
	AF_FLIGHT_SQL_CAPABILITY_UNSUPPORTED = 0,
	AF_FLIGHT_SQL_CAPABILITY_SUPPORTED = 1
} ArrowFlightSqlCapabilityState;

typedef struct ArrowFlightSqlCapabilities
{
	char	   *server_name;
	char	   *server_version;
	ArrowFlightSqlCapabilityState bulk_ingestion;
	ArrowFlightSqlCapabilityState ingest_transactions;
	int			transaction_support;
	ArrowFlightSqlCapabilityState sql_transactions;
	ArrowFlightSqlCapabilityState cancellation;
	int			default_isolation;
	bool		default_isolation_known;
} ArrowFlightSqlCapabilities;

typedef struct ArrowFlightSqlMppRoute
{
	char	   *url;
	char	   *plan_id;
	char	   *route_token;
	char	   *client_operation_id;
	char	   *schema_fingerprint;
	char	   *worker_id;
	int			segment_index;
	int			segment_count;
} ArrowFlightSqlMppRoute;


#endif /* ARROWFLIGHT_WIRE_H */
