/* PostgreSQL ownership and error handling for Flight SQL MPP routing. */
#include "arrowflight_internal.h"
#include "arrowflight_resource.h"
#include "flightsql_mpp_runtime.h"
#include "miscadmin.h"
#include "utils/memutils.h"

static bool
af_mpp_interrupted(void)
{
	return InterruptHoldoffCount == 0 &&
		(ProcDiePending || (QueryCancelPending && QueryCancelHoldoffCount == 0));
}

static void
af_mpp_discard_created(const AFMppRequest *request, const AFMppOutput *output)
{
	AFMppRequest abort_request;
	AFMppOutput ignored = {0};
	char		error[2048];

	if (request->operation != AF_MPP_CREATE || output->owner == NULL)
		return;
	abort_request = *request;
	abort_request.operation = AF_MPP_ABORT;
	abort_request.serialized_plan = output->plan;
	abort_request.timeout_ms = 5000;
	abort_request.interrupted = NULL;
	/* No PostgreSQL calls: preserve the original ERROR, including OOM. */
	(void) af_mpp_runtime_run(&abort_request, &ignored, error, sizeof(error));
	af_mpp_runtime_free(&ignored);
}

/* One C-only error boundary owns the entire runtime result, including OOM. */
static char *
af_mpp_call(const char *url, AFMppRequest *request, AFMppOutput *copy)
{
	AFMppOutput *output = palloc0(sizeof(*output));
	void	   *volatile reservation = NULL;
	MemoryContext context = CurrentMemoryContext;
	char	   *volatile error_message = NULL;
	char		error[2048];
	bool		cleanup = request->operation == AF_MPP_ABORT;

	memset(copy, 0, sizeof(*copy));
	PG_TRY();
	{
		af_check_arrow_flight_linkage();
		af_parse_flight_connection(url, &request->origin);
		if (!cleanup)
		{
			CHECK_FOR_INTERRUPTS();
			reservation = af_resource_reserve(
											  request->max_plan_bytes > 0 ? request->max_plan_bytes :
											  AF_FLIGHT_SQL_DEFAULT_MAX_PLAN_BYTES, false);
			request->memory_budget = af_resource_memory_budget(reservation);
			request->interrupted = af_mpp_interrupted;
		}
		if (!af_mpp_runtime_run(request, output, error, sizeof(error)))
			error_message = pstrdup(error);
		else
		{
			copy->flag = output->flag;
			if (request->operation == AF_MPP_CREATE)
			{
				copy->plan = pstrdup(output->plan);
				copy->route.plan_id = pstrdup(output->route.plan_id);
			}
			else if (request->operation == AF_MPP_SELECT)
			{
				copy->route.url = pstrdup(output->route.url);
				copy->route.plan_id = pstrdup(output->route.plan_id);
				copy->route.route_token = pstrdup(output->route.route_token);
				copy->route.client_operation_id = pstrdup(output->route.client_operation_id);
				copy->route.schema_fingerprint = pstrdup(output->route.schema_fingerprint);
				copy->route.worker_id = pstrdup(output->route.worker_id);
				copy->route.segment_index = output->route.segment_index;
				copy->route.segment_count = output->route.segment_count;
			}
		}
		if (!cleanup)
			CHECK_FOR_INTERRUPTS();
		af_mpp_runtime_free(output);
		af_resource_release(reservation);
		reservation = NULL;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(context);
		af_mpp_discard_created(request, output);
		af_mpp_runtime_free(output);
		af_resource_release(reservation);
		/* Cleanup APIs return errors to the transaction callback. */
		if (!cleanup)
			PG_RE_THROW();
		edata = CopyErrorData();
		FlushErrorState();
		error_message = pstrdup(edata->message);
		FreeErrorData(edata);
	}
	PG_END_TRY();
	pfree(output);
	return error_message;
}

static AFMppRequest
af_mpp_request(AFMppOperation operation, int timeout_ms,
			   const ArrowFlightSecurityOptions *security)
{
	AFMppRequest request = {0};

	request.operation = operation;
	request.timeout_ms = timeout_ms;
	request.max_plan_bytes = AF_FLIGHT_SQL_DEFAULT_MAX_PLAN_BYTES;
	if (security != NULL)
		request.security = *security;
	return request;
}

bool
af_flightsql_mpp_action_supported(const char *url, int timeout_ms,
								  const ArrowFlightSecurityOptions *security)
{
	AFMppRequest request = af_mpp_request(AF_MPP_SUPPORTED, timeout_ms, security);
	AFMppOutput result;
	char	   *error = af_mpp_call(url, &request, &result);

	if (error != NULL)
		ereport(ERROR, (errcode(ERRCODE_FDW_ERROR),
						errmsg("Flight SQL MPP action discovery failed: %s", error)));
	return result.flag;
}

char *
af_flightsql_mpp_create_plan(
							 const char *url, const char *client_operation_id,
							 const char *catalog_name, const char *schema_name,
							 const char *table_name, const char *transaction_mode,
							 const char *transaction_id, const char *schema_ipc,
							 int schema_ipc_len, const char *schema_fingerprint,
							 int segment_count, int timeout_ms, int max_plan_bytes,
							 const ArrowFlightSecurityOptions *security,
							 char **plan_id, bool *cluster_transaction)
{
	AFMppRequest request = af_mpp_request(AF_MPP_CREATE, timeout_ms, security);
	AFMppOutput result;
	char	   *error;
	int32		length;

	request.client_operation_id = client_operation_id;
	request.catalog_name = catalog_name == NULL ? NULL :
		af_to_utf8(catalog_name, strlen(catalog_name), &length);
	request.schema_name = schema_name == NULL ? NULL :
		af_to_utf8(schema_name, strlen(schema_name), &length);
	request.table_name = table_name == NULL ? NULL :
		af_to_utf8(table_name, strlen(table_name), &length);
	request.transaction_mode = transaction_mode;
	request.transaction_id = transaction_id;
	request.schema_ipc = schema_ipc;
	request.schema_ipc_len = schema_ipc_len;
	request.schema_fingerprint = schema_fingerprint;
	request.segment_count = segment_count;
	request.max_plan_bytes = max_plan_bytes;
	error = af_mpp_call(url, &request, &result);
	if (error != NULL)
		ereport(ERROR, (errcode(ERRCODE_FDW_ERROR),
						errmsg("Flight SQL MPP plan creation failed: %s", error)));
	*plan_id = result.route.plan_id;
	*cluster_transaction = result.flag;
	return (char *) result.plan;
}

void
af_flightsql_mpp_select_route(
							  const char *url, const char *serialized_plan,
							  int segment_index, int segment_count,
							  const ArrowFlightSecurityOptions *security,
							  ArrowFlightSqlMppRoute *route)
{
	AFMppRequest request = af_mpp_request(AF_MPP_SELECT, 0, security);
	AFMppOutput result;
	char	   *error;
	size_t		plan_length;

	if (serialized_plan == NULL)
		elog(ERROR, "Flight SQL MPP dispatched plan is empty");
	plan_length = strlen(serialized_plan);
	if (plan_length > ((size_t) AF_MAX_PLAN_BYTES + 2) / 3 * 4)
		elog(ERROR, "Flight SQL MPP dispatched plan exceeds the supported size");
	/* Decoding and parsing large dispatched plans need matching admission. */
	request.max_plan_bytes = Max(request.max_plan_bytes, (int) plan_length);
	request.serialized_plan = serialized_plan;
	request.segment_index = segment_index;
	request.segment_count = segment_count;
	error = af_mpp_call(url, &request, &result);
	if (error != NULL)
		ereport(ERROR, (errcode(ERRCODE_FDW_ERROR),
						errmsg("Flight SQL MPP route selection failed: %s", error)));
	*route = result.route;
}

char *
af_flightsql_mpp_complete_plan(
							   const char *url, const char *serialized_plan, int timeout_ms,
							   int max_plan_bytes, const ArrowFlightSecurityOptions *security)
{
	AFMppRequest request = af_mpp_request(AF_MPP_COMPLETE, timeout_ms, security);
	AFMppOutput result;

	request.serialized_plan = serialized_plan;
	request.max_plan_bytes = max_plan_bytes;
	return af_mpp_call(url, &request, &result);
}

char *
af_flightsql_mpp_abort_plan(
							const char *url, const char *serialized_plan, int timeout_ms,
							int max_plan_bytes, const ArrowFlightSecurityOptions *security)
{
	AFMppRequest request = af_mpp_request(AF_MPP_ABORT, timeout_ms, security);
	AFMppOutput result;

	request.serialized_plan = serialized_plan;
	request.max_plan_bytes = max_plan_bytes;
	return af_mpp_call(url, &request, &result);
}
