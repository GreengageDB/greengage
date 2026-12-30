/* Plain C boundary: PostgreSQL Datum conversion never runs on a C++ stack. */
#ifndef FLIGHTSQL_WRITER_ABI_H
#define FLIGHTSQL_WRITER_ABI_H

#include "arrowflight_wire.h"
#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum AFWriterKind
{
	AF_WRITER_BOOL, AF_WRITER_INT2, AF_WRITER_INT4, AF_WRITER_INT8,
	AF_WRITER_FLOAT4, AF_WRITER_FLOAT8, AF_WRITER_NUMERIC,
	AF_WRITER_STRING, AF_WRITER_BYTEA, AF_WRITER_TEXT_EXCHANGE,
	AF_WRITER_UUID, AF_WRITER_INTERVAL, AF_WRITER_TIME, AF_WRITER_MONEY,
	AF_WRITER_INET, AF_WRITER_CIDR, AF_WRITER_MACADDR, AF_WRITER_ENUM,
	AF_WRITER_DATE, AF_WRITER_TIMESTAMP, AF_WRITER_TIMESTAMPTZ
} AFWriterKind;

typedef struct AFWriterColumn
{
	const char *name;
	AFWriterKind kind;
	int32_t precision;
	int32_t scale;
} AFWriterColumn;

typedef struct AFWriterValue
{
	bool isnull;
	int64_t integer;
	double floating;
	const unsigned char *data;
	int32_t length;
	int32_t months;
	int32_t days;
} AFWriterValue;

typedef struct AFWriterOptions
{
	ArrowFlightConnection connection;
	ArrowFlightSecurityOptions security;
	const ArrowFlightSqlMppRoute *route;
	const char *table_name;
	const char *schema_name;
	const char *catalog_name;
	const char *transaction_id;
	int transaction_id_len;
	int segment_index;
	int batch_rows;
	int max_batch_bytes;
	int timeout_ms;
	int64_t memory_budget;
	bool verify_ingested_rows;
} AFWriterOptions;

typedef struct AFWriterError
{
	char message[2048];
} AFWriterError;

/*
 * 0 = ready/completed, 1 = pending (wait from C), -1 = error.
 * append may return 2 when a preceding batch needs space before the supplied
 * row can be consumed. Keep its values alive, wait, then retry that row.
 */
#define AF_WRITER_RETRY_ROW 2
int af_writer_runtime_open(const AFWriterColumn *columns, int ncolumns,
	const AFWriterOptions *options, void **out, AFWriterError *error) AF_NOEXCEPT;
int af_writer_runtime_schema(void *state, const unsigned char **data,
	int *length, AFWriterError *error) AF_NOEXCEPT;
/* row_bytes includes physical NULL slots, validity and variable offsets/data. */
int af_writer_runtime_append(void *state, const AFWriterValue *values,
	int64_t row_bytes, AFWriterError *error) AF_NOEXCEPT;
int af_writer_runtime_poll(void *state, AFWriterError *error) AF_NOEXCEPT;
/* Wait at most 10ms for queue space or completion; never calls PostgreSQL. */
int af_writer_runtime_wait(void *state, AFWriterError *error) AF_NOEXCEPT;
int af_writer_runtime_finish(void *state, AFWriterError *error) AF_NOEXCEPT;
void af_writer_runtime_context(void *state, char *buffer, size_t length) AF_NOEXCEPT;
void af_writer_runtime_abort(void *state) AF_NOEXCEPT;

#ifdef __cplusplus
}
#endif
#endif
