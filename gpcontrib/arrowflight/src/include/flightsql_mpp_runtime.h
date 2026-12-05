/* Plain C boundary for query-scoped Flight SQL ingest routing. */
#ifndef FLIGHTSQL_MPP_RUNTIME_H
#define FLIGHTSQL_MPP_RUNTIME_H
#include "arrowflight_wire.h"
#ifdef __cplusplus
extern "C" {
#endif

typedef enum AFMppOperation
{
	AF_MPP_SUPPORTED, AF_MPP_CREATE, AF_MPP_SELECT, AF_MPP_COMPLETE, AF_MPP_ABORT
} AFMppOperation;

typedef struct AFMppRequest
{
	AFMppOperation operation;
	ArrowFlightConnection origin;
	ArrowFlightSecurityOptions security;
	const char *client_operation_id;
	const char *catalog_name;
	const char *schema_name;
	const char *table_name;
	const char *transaction_mode;
	const char *transaction_id;
	const char *schema_ipc;
	const char *schema_fingerprint;
	const char *serialized_plan;
	int schema_ipc_len;
	int segment_count;
	int segment_index;
	int timeout_ms;
	int max_plan_bytes;
	int64_t memory_budget;
	/* Read flags only: must not allocate or raise a PostgreSQL error. */
	bool (*interrupted)(void);
} AFMppRequest;

typedef struct AFMppOutput
{
	void *owner;
	bool flag;
	const char *plan;
	ArrowFlightSqlMppRoute route;
} AFMppOutput;

/* Borrowed inputs remain valid until return; no worker survives this call. */
bool af_mpp_runtime_run(const AFMppRequest *request, AFMppOutput *output,
						char *error, size_t error_size) AF_NOEXCEPT;
void af_mpp_runtime_free(AFMppOutput *output) AF_NOEXCEPT;
#ifdef __cplusplus
}
#endif
#endif
