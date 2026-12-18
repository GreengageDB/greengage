/*-------------------------------------------------------------------------
 *
 * arrowflight_internal.h
 *    Shared declarations for the experimental Flight SQL extension.
 *
 *-------------------------------------------------------------------------
 */

#ifndef ARROWFLIGHT_INTERNAL_H
#define ARROWFLIGHT_INTERNAL_H

#ifdef __cplusplus
extern "C" {
#endif

#include "postgres.h"

#include "access/htup_details.h"
#include "access/tupdesc.h"
#include "commands/explain.h"
#include "executor/tuptable.h"
#include "foreign/fdwapi.h"
#include "lib/stringinfo.h"
#include "nodes/execnodes.h"
#include "nodes/pg_list.h"
#include "nodes/pathnodes.h"
#include "nodes/plannodes.h"
#include "utils/rel.h"
#include "utils/resowner.h"

#include "arrowflight_wire.h"

#define AF_ARROW_TO_PG_EPOCH_DAYS (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE)
#define AF_ARROW_TO_PG_EPOCH_USECS \
	((int64) AF_ARROW_TO_PG_EPOCH_DAYS * USECS_PER_DAY)

typedef void (*ArrowFlightResourceCleanup) (void *resource);

typedef struct ArrowFlightSqlFdwExecState
{
	char	   *url;
	char	   *serialized_flight_info;
	bool		all_segments;
	bool		project_all;
	bool	   *projected_attrs;
	int			projected_nattrs;
	ArrowFlightSecurityOptions security_options;
	void	   *flight_state;
} ArrowFlightSqlFdwExecState;

bool		af_get_url_option(const char *url, const char *key, char *dst,
							  Size dstlen);
bool		af_get_url_bool_option(const char *url, const char *key,
								   bool default_value);
int			af_parse_int_option_value(const char *value, const char *key,
									  int min_value, int max_value);
int			af_get_url_int_option(const char *url, const char *key, int default_value,
								  int min_value, int max_value);
void		af_parse_flight_connection(const char *url,
									   ArrowFlightConnection *connection);
bool		af_type_uses_text_exchange(Oid typid);
bool		af_type_is_enum(Oid typid);
char       *af_from_utf8(const char *data, int32 len, int32 *out_len);
char       *af_to_utf8(const char *data, int32 len, int32 *out_len);
/* Views borrow the source unless *allocation is non-NULL; not necessarily NUL-terminated. */
const char *af_from_utf8_view(const char *data, int32 len, int32 *out_len,
								char **allocation);
const char *af_to_utf8_view(const char *data, int32 len, int32 *out_len,
							  char **allocation);
Datum		af_input_text_datum(Form_pg_attribute attr, const char *data, int32 len);
Datum		af_input_interval_text_exact(const char *data, int32 len);
Datum		af_input_varchar_datum(Form_pg_attribute attr, const char *data,
								   int32 len);
char	   *af_output_text_datum(Oid typid, Datum value);
Datum		af_uuid_datum_from_bytes(const unsigned char *data, Size len);
Datum		af_interval_datum_from_parts(int32 months, int32 days,
										 int64 time_usecs);

const char *af_arrow_build_info(void) AF_NOEXCEPT;
void		af_check_arrow_flight_linkage(void);
bool		af_flightsql_predicate_is_safe(Expr *expression,
										   Index scan_relid,
										   bool require_leakproof);
void		af_flightsql_append_predicates(StringInfo buf,
										   Oid foreigntableid,
										   Index scan_relid,
										   List *expressions);
void		af_flightsql_stream_close(void *flight_state);
char	   *af_flightsql_execute_query(
	const char *url, const char *query, int max_endpoints, int max_plan_bytes,
	const ArrowFlightSecurityOptions *security_options, const void *query_owner);
void af_flightsql_query_done(const void *query_owner);
TupleTableSlot *af_flightsql_stream_next_slot(
	Relation rel, const char *url, const char *serialized_flight_info,
	void **flight_state, TupleTableSlot *slot, bool project_all,
	const bool *projected_attrs,
	const ArrowFlightSecurityOptions *security_options);
void		af_flightsql_get_capabilities(
	const char *url, const ArrowFlightSecurityOptions *security_options,
	ArrowFlightSqlCapabilities *capabilities);
/*
 * Begin returns a palloc'd base64 ID or raises ERROR. End returns a palloc'd
 * error or NULL; timeout_ms > 0 overrides the configured timeout, 0 inherits it.
 * Rolling back a savepoint does not release it.
 */
char	   *af_flightsql_begin_transaction(
	const char *url, const ArrowFlightSecurityOptions *security_options);
char	   *af_flightsql_end_transaction(
	const char *url, const char *transaction_id, bool commit, int timeout_ms,
	const ArrowFlightSecurityOptions *security_options);
char	   *af_flightsql_begin_savepoint(
	const char *url, const char *transaction_id, const char *name,
	const ArrowFlightSecurityOptions *security_options);
char	   *af_flightsql_end_savepoint(
	const char *url, const char *savepoint_id, bool release, int timeout_ms,
	const ArrowFlightSecurityOptions *security_options);
bool		af_flightsql_mpp_action_supported(
	const char *url, int timeout_ms,
	const ArrowFlightSecurityOptions *security_options);
char	   *af_flightsql_mpp_create_plan(
	const char *url, const char *client_operation_id,
	const char *catalog_name, const char *schema_name,
	const char *table_name, const char *transaction_mode,
	const char *transaction_id, const char *schema_ipc,
	int schema_ipc_len, const char *schema_fingerprint,
	int segment_count, int timeout_ms, int max_plan_bytes,
	const ArrowFlightSecurityOptions *security_options,
	char **plan_id, bool *cluster_transaction);
void		af_flightsql_mpp_select_route(
	const char *origin_url, const char *serialized_plan,
	int segment_index, int segment_count,
	const ArrowFlightSecurityOptions *security_options,
	ArrowFlightSqlMppRoute *route);
char	   *af_flightsql_mpp_complete_plan(
	const char *url, const char *serialized_plan, int timeout_ms,
	int max_plan_bytes,
	const ArrowFlightSecurityOptions *security_options);
char	   *af_flightsql_mpp_abort_plan(
	const char *url, const char *serialized_plan, int timeout_ms,
	int max_plan_bytes,
	const ArrowFlightSecurityOptions *security_options);

void		af_resource_register(void *resource,
								 ArrowFlightResourceCleanup cleanup,
								 const char *description);
void		af_resource_attach(void **resource_slot);
void		af_resource_unregister(void *resource);

void	   *af_flightsql_writer_open(
	Relation rel, List *target_attrs, const char *url, const char *table_name,
	const char *schema_name, const char *catalog_name, int batch_rows,
	int max_batch_bytes, int timeout_ms, bool verify_ingested_rows,
	const char *transaction_id,
	const ArrowFlightSecurityOptions *security_options,
	const ArrowFlightSqlMppRoute *mpp_route);
char	   *af_flightsql_writer_schema(
	Relation rel, List *target_attrs, int *schema_len,
	char **schema_fingerprint);
void		af_flightsql_writer_append(void *writer_state,
									 TupleTableSlot *slot);
void		af_flightsql_writer_finish(void *writer_state);
void		af_flightsql_writer_abort(void *writer_state);

#ifdef __cplusplus
}
#endif
#endif /* ARROWFLIGHT_INTERNAL_H */
