/*-------------------------------------------------------------------------
 * PostgreSQL half of Flight SQL ingest. All Datum conversion and ERRORs live
 * in plain C; the C++ runtime owns builders, queued batches and RPCs.
 *-------------------------------------------------------------------------
 */
#include "arrowflight_internal.h"
#include "arrowflight_resource.h"
#include "flightsql_writer_abi.h"
#include "catalog/pg_type.h"
#include "cdb/cdbvars.h"
#include "common/base64.h"
#include "common/int.h"
#include "common/sha2.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "utils/cash.h"
#include "utils/date.h"
#include "utils/inet.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

#ifdef USE_ARROW_FLIGHT

typedef struct FlightSqlPgWriter
{
	MemoryContext context;
	MemoryContext row_context;
	void	   *reservation;
	void	   *runtime;
	AFWriterColumn *columns;
	AFWriterValue *values;
	Oid		   *types;
	int		   *attnums;
	int			ncolumns;
	int			max_attnum;
	int			max_batch_bytes;
	int64		fixed_row_bytes;
	int64		batch_overhead_bytes;
	AFWriterError error;
} FlightSqlPgWriter;

static void
writer_error(int status, const AFWriterError *error)
{
	if (status < 0)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("Flight SQL ingest failed: %s", error->message)));
}

static void
writer_cleanup(void *opaque)
{
	FlightSqlPgWriter *state = opaque;
	MemoryContext context;
	void	   *reservation;

	if (state == NULL)
		return;
	context = state->context;
	reservation = state->reservation;
	af_writer_runtime_abort(state->runtime);
	state->runtime = NULL;
	af_resource_unregister(state);
	MemoryContextDelete(context);
	af_resource_release(reservation);
}

static void
writer_kind(Form_pg_attribute attr, AFWriterColumn *column)
{
	int32		typmod;

	switch (attr->atttypid)
	{
		case BOOLOID:
			column->kind = AF_WRITER_BOOL;
			break;
		case INT2OID:
			column->kind = AF_WRITER_INT2;
			break;
		case INT4OID:
			column->kind = AF_WRITER_INT4;
			break;
		case INT8OID:
			column->kind = AF_WRITER_INT8;
			break;
		case FLOAT4OID:
			column->kind = AF_WRITER_FLOAT4;
			break;
		case FLOAT8OID:
			column->kind = AF_WRITER_FLOAT8;
			break;
		case NUMERICOID:
			typmod = attr->atttypmod - VARHDRSZ;
			column->precision = (typmod >> 16) & 0xffff;
			column->scale = typmod & 0xffff;
			if (attr->atttypmod < VARHDRSZ || column->precision < 1 ||
				column->precision > 38 || column->scale > column->precision)
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
						 errmsg("column \"%s\" requires constrained numeric(p,s) with p <= 38 for Arrow Decimal128",
								NameStr(attr->attname))));
			column->kind = AF_WRITER_NUMERIC;
			break;
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
			column->kind = AF_WRITER_STRING;
			break;
		case BYTEAOID:
			column->kind = AF_WRITER_BYTEA;
			break;
		case UUIDOID:
			column->kind = AF_WRITER_UUID;
			break;
		case INTERVALOID:
			column->kind = AF_WRITER_INTERVAL;
			break;
		case TIMEOID:
			column->kind = AF_WRITER_TIME;
			break;
		case CASHOID:
			column->kind = AF_WRITER_MONEY;
			break;
		case INETOID:
			column->kind = AF_WRITER_INET;
			break;
		case CIDROID:
			column->kind = AF_WRITER_CIDR;
			break;
		case MACADDROID:
			column->kind = AF_WRITER_MACADDR;
			break;
		case DATEOID:
			column->kind = AF_WRITER_DATE;
			break;
		case TIMESTAMPOID:
			column->kind = AF_WRITER_TIMESTAMP;
			break;
		case TIMESTAMPTZOID:
			column->kind = AF_WRITER_TIMESTAMPTZ;
			break;
		default:
			if (af_type_is_enum(attr->atttypid))
				column->kind = AF_WRITER_ENUM;
			else if (af_type_uses_text_exchange(attr->atttypid))
				column->kind = AF_WRITER_TEXT_EXCHANGE;
			else
				ereport(ERROR,
						(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
						 errmsg("column \"%s\" has unsupported type oid %u for Flight SQL ingest",
								NameStr(attr->attname), attr->atttypid)));
	}
}

/* Every row has a physical slot even when NULL; reserve one validity byte. */
static int
writer_fixed_bytes(AFWriterKind kind)
{
	switch (kind)
	{
		case AF_WRITER_BOOL:
			return 2;
		case AF_WRITER_INT2:
			return 3;
		case AF_WRITER_INT4:
		case AF_WRITER_FLOAT4:
		case AF_WRITER_DATE:
		case AF_WRITER_STRING:
		case AF_WRITER_BYTEA:
		case AF_WRITER_TEXT_EXCHANGE:
		case AF_WRITER_ENUM:
			return 5;
		case AF_WRITER_INT8:
		case AF_WRITER_FLOAT8:
		case AF_WRITER_MONEY:
		case AF_WRITER_TIME:
		case AF_WRITER_TIMESTAMP:
		case AF_WRITER_TIMESTAMPTZ:
			return 9;
		case AF_WRITER_NUMERIC:
		case AF_WRITER_UUID:
		case AF_WRITER_INTERVAL:
			return 17;
		case AF_WRITER_INET:
		case AF_WRITER_CIDR:
			return 19;
		case AF_WRITER_MACADDR:
			return 7;
	}
	elog(ERROR, "invalid Flight SQL writer column kind");
	return 0;
}

static FlightSqlPgWriter *
writer_new(Relation rel, List *target_attrs, int max_batch_bytes)
{
	void	   *reservation;
	MemoryContext context;
	MemoryContext old;
	FlightSqlPgWriter *state;
	ListCell   *cell;
	TupleDesc	descriptor = RelationGetDescr(rel);
	int			maxcols = list_length(target_attrs);

	/* Zero selects the default for both admission and the runtime. */
	if (max_batch_bytes == 0)
		max_batch_bytes = AF_DEFAULT_MAX_BATCH_BYTES;
	reservation = af_resource_reserve(max_batch_bytes, true);
	context = AllocSetContextCreate(TopMemoryContext, "Flight SQL writer",
									ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(context);
	PG_TRY();
	{
		state = palloc0(sizeof(*state));
		state->context = context;
		state->reservation = reservation;
		state->max_batch_bytes = max_batch_bytes;

		/*
		 * Register before runtime allocation or potentially failing
		 * conversion.
		 */
		af_resource_register(state, writer_cleanup, "Flight SQL write");
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old);
		MemoryContextDelete(context);
		af_resource_release(reservation);
		PG_RE_THROW();
	}
	PG_END_TRY();
	state->columns = palloc0(sizeof(*state->columns) * Max(maxcols, 1));
	state->values = palloc0(sizeof(*state->values) * Max(maxcols, 1));
	state->types = palloc0(sizeof(*state->types) * Max(maxcols, 1));
	state->attnums = palloc0(sizeof(*state->attnums) * Max(maxcols, 1));
	state->row_context = AllocSetContextCreate(context, "Flight SQL row",
											   ALLOCSET_DEFAULT_SIZES);
	foreach(cell, target_attrs)
	{
		int			attnum = lfirst_int(cell);
		Form_pg_attribute attr;
		AFWriterColumn *column;
		const char *name;
		List	   *options;
		ListCell   *option;
		int			name_len;

		if (attnum <= 0 || attnum > descriptor->natts)
			elog(ERROR, "invalid Flight SQL ingest target attribute");
		attr = TupleDescAttr(descriptor, attnum - 1);
		if (attr->attisdropped)
			continue;
		column = &state->columns[state->ncolumns];
		writer_kind(attr, column);
		state->fixed_row_bytes += writer_fixed_bytes(column->kind);
		if (column->kind == AF_WRITER_STRING || column->kind == AF_WRITER_BYTEA ||
			column->kind == AF_WRITER_TEXT_EXCHANGE || column->kind == AF_WRITER_ENUM)
			/* Variable-sized arrays have one trailing offset per batch. */
			state->batch_overhead_bytes += sizeof(int32);
		name = NameStr(attr->attname);
		options = GetForeignColumnOptions(RelationGetRelid(rel), attnum);
		foreach(option, options)
		{
			DefElem    *def = lfirst(option);

			if (strcmp(def->defname, "column_name") == 0)
			{
				name = defGetString(def);
				break;
			}
		}
		column->name = af_to_utf8(name, strlen(name), &name_len);
		state->types[state->ncolumns] = attr->atttypid;
		state->attnums[state->ncolumns] = attnum;
		state->max_attnum = Max(state->max_attnum, attnum);
		state->ncolumns++;
	}
	MemoryContextSwitchTo(old);
	return state;
}

static void
writer_wait(FlightSqlPgWriter *state, int status, AFWriterError *error)
{
	while (status > 0)
	{
		/* No C++ frame or temporary batch is live during PostgreSQL longjmp. */
		CHECK_FOR_INTERRUPTS();
		status = af_writer_runtime_wait(state->runtime, error);
	}
	writer_error(status, error);
}

void *
af_flightsql_writer_open(Relation rel, List *target_attrs, const char *url,
						 const char *table_name, const char *schema_name, const char *catalog_name,
						 int batch_rows, int max_batch_bytes, int timeout_ms, bool verify_ingested_rows,
						 const char *transaction_id, const ArrowFlightSecurityOptions *security_options,
						 const ArrowFlightSqlMppRoute *mpp_route)
{
	AFWriterOptions options = {0};
	AFWriterError error = {{0}};
	FlightSqlPgWriter *state;
	int			status;
	int32		utf8_len;

	if (GpIdentity.segindex < 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("Flight SQL ingest requires QE segment execution")));
	CHECK_FOR_INTERRUPTS();
	af_parse_flight_connection(url, &options.connection);
	options.table_name = table_name ? af_to_utf8(table_name, strlen(table_name), &utf8_len) : NULL;
	options.schema_name = schema_name ? af_to_utf8(schema_name, strlen(schema_name), &utf8_len) : NULL;
	options.catalog_name = catalog_name ? af_to_utf8(catalog_name, strlen(catalog_name), &utf8_len) : NULL;
	options.route = mpp_route;
	options.segment_index = GpIdentity.segindex;
	options.batch_rows = batch_rows;
	options.max_batch_bytes = max_batch_bytes;
	options.timeout_ms = timeout_ms;
	options.verify_ingested_rows = verify_ingested_rows;
	if (security_options)
		options.security = *security_options;
	if (transaction_id && *transaction_id)
	{
		int			capacity = pg_b64_dec_len(strlen(transaction_id));
		char	   *decoded;

		if (capacity > AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES)
			elog(ERROR, "Flight SQL transaction id exceeds the supported size");
		decoded = palloc(capacity);
		options.transaction_id_len = pg_b64_decode(transaction_id, strlen(transaction_id), decoded);
		if (options.transaction_id_len <= 0)
			elog(ERROR, "Flight SQL transaction id is not valid base64");
		options.transaction_id = decoded;
	}
	state = writer_new(rel, target_attrs, max_batch_bytes);
	options.memory_budget = af_resource_memory_budget(state->reservation);
	status = af_writer_runtime_open(state->columns, state->ncolumns, &options,
									&state->runtime, &error);
	writer_error(status, &error);
	if (options.transaction_id)
		pfree((void *) options.transaction_id);
	if (options.table_name)
		pfree((void *) options.table_name);
	if (options.schema_name)
		pfree((void *) options.schema_name);
	if (options.catalog_name)
		pfree((void *) options.catalog_name);
	return state;
}

static void
writer_text(AFWriterValue *out, const char *data, int len)
{
	char	   *allocation;

	/*
	 * Borrow validated UTF-8 until append returns; conversions use
	 * row_context.
	 */
	out->data = (const unsigned char *) af_to_utf8_view(data, len, &out->length,
														&allocation);
}

/* Return additional variable-sized payload; fixed slots are counted once. */
static int32
writer_value(FlightSqlPgWriter *state, int index, Datum value, AFWriterValue *out)
{
	AFWriterKind kind = state->columns[index].kind;

	switch (kind)
	{
		case AF_WRITER_BOOL:
			out->integer = DatumGetBool(value);
			break;
		case AF_WRITER_INT2:
			out->integer = DatumGetInt16(value);
			break;
		case AF_WRITER_INT4:
			out->integer = DatumGetInt32(value);
			break;
		case AF_WRITER_INT8:
			out->integer = DatumGetInt64(value);
			break;
		case AF_WRITER_FLOAT4:
			out->floating = DatumGetFloat4(value);
			break;
		case AF_WRITER_FLOAT8:
			out->floating = DatumGetFloat8(value);
			break;
		case AF_WRITER_MONEY:
			out->integer = DatumGetCash(value);
			break;
		case AF_WRITER_NUMERIC:
		case AF_WRITER_TEXT_EXCHANGE:
		case AF_WRITER_ENUM:
			{
				char	   *text_value = af_output_text_datum(state->types[index], value);

				writer_text(out, text_value, strlen(text_value));
				/* The view may borrow this row-context allocation. */
				if (kind == AF_WRITER_NUMERIC)
					return 0;
				/* A new dictionary label also needs an offset and validity. */
				return out->length + (kind == AF_WRITER_ENUM ? 5 : 0);
			}
		case AF_WRITER_STRING:
			{
				text	   *text_value = DatumGetTextPP(value);

				writer_text(out, VARDATA_ANY(text_value), VARSIZE_ANY_EXHDR(text_value));

				/*
				 * Keep detoasted storage alive until the runtime consumes the
				 * row.
				 */
				return out->length;
			}
		case AF_WRITER_BYTEA:
			{
				bytea	   *bytes = DatumGetByteaPP(value);

				out->data = (const unsigned char *) VARDATA_ANY(bytes);
				out->length = VARSIZE_ANY_EXHDR(bytes);
				return out->length;
			}
		case AF_WRITER_UUID:
			out->data = DatumGetUUIDP(value)->data;
			out->length = UUID_LEN;
			break;
		case AF_WRITER_INTERVAL:
			{
				Interval   *interval = DatumGetIntervalP(value);

				if (pg_mul_s64_overflow(interval->time, 1000, &out->integer))
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
									errmsg("interval value is out of Arrow month_day_nano_interval range")));
				out->months = interval->month;
				out->days = interval->day;
				break;
			}
		case AF_WRITER_TIME:
			out->integer = DatumGetTimeADT(value);
			if (out->integer < 0 || out->integer >= USECS_PER_DAY)
				ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
								errmsg("time value is outside Arrow's [00:00:00, 24:00:00) range")));
			break;
		case AF_WRITER_INET:
		case AF_WRITER_CIDR:
			{
				inet	   *ip = DatumGetInetPP(value);
				unsigned char *bytes = palloc0(18);

				bytes[0] = ip_family(ip);
				bytes[1] = ip_bits(ip);
				memcpy(bytes + 2, ip_addr(ip), ip_addrsize(ip));
				out->data = bytes;
				out->length = 18;
				if ((Pointer) ip != DatumGetPointer(value))
					pfree(ip);
				break;
			}
		case AF_WRITER_MACADDR:
			{
				macaddr    *mac = DatumGetMacaddrP(value);
				unsigned char *bytes = palloc(6);

				bytes[0] = mac->a;
				bytes[1] = mac->b;
				bytes[2] = mac->c;
				bytes[3] = mac->d;
				bytes[4] = mac->e;
				bytes[5] = mac->f;
				out->data = bytes;
				out->length = 6;
				break;
			}
		case AF_WRITER_DATE:
			{
				DateADT		date = DatumGetDateADT(value);

				if (DATE_NOT_FINITE(date) || !IS_VALID_DATE(date))
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
									errmsg("date value is out of Arrow date32 range")));
				out->integer = (int64) date + AF_ARROW_TO_PG_EPOCH_DAYS;
				if (out->integer < PG_INT32_MIN || out->integer > PG_INT32_MAX)
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
									errmsg("date value is out of Arrow date32 range")));
				break;
			}
		case AF_WRITER_TIMESTAMP:
		case AF_WRITER_TIMESTAMPTZ:
			{
				Timestamp	timestamp = DatumGetTimestamp(value);

				if (TIMESTAMP_NOT_FINITE(timestamp) || !IS_VALID_TIMESTAMP(timestamp) ||
					pg_add_s64_overflow(timestamp, AF_ARROW_TO_PG_EPOCH_USECS, &out->integer))
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
									errmsg("timestamp value is out of Arrow timestamp range")));
				break;
			}
	}
	return 0;
}

void
af_flightsql_writer_append(void *opaque, TupleTableSlot *slot)
{
	FlightSqlPgWriter *state = opaque;
	MemoryContext old;
	AFWriterValue *values;
	const int  *attnums;
	const Datum *datums;
	const bool *nulls;
	int			ncolumns;
	int			i;
	int			status;
	int64		row_bytes;
	int64		row_budget;

	if (state == NULL || !af_resource_is_registered(state))
		elog(ERROR, "Flight SQL writer is not initialized");
	CHECK_FOR_INTERRUPTS();
	row_bytes = state->fixed_row_bytes;
	row_budget = state->max_batch_bytes - state->batch_overhead_bytes;
	if (row_bytes > row_budget)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("Flight SQL row exceeds max_batch_bytes")));
	old = MemoryContextSwitchTo(state->row_context);
	/* Target attribute numbers were validated when the writer was opened. */
	slot_getsomeattrs(slot, state->max_attnum);
	values = state->values;
	attnums = state->attnums;
	datums = slot->tts_values;
	nulls = slot->tts_isnull;
	ncolumns = state->ncolumns;
	/* Each column has a fixed kind: overwrite only the fields that kind uses. */
	for (i = 0; i < ncolumns; ++i)
	{
		AFWriterValue *value = &values[i];
		int			attindex = attnums[i] - 1;

		value->isnull = nulls[attindex];
		if (!value->isnull)
		{
			row_bytes += writer_value(state, i, datums[attindex], value);
			if (row_bytes > row_budget)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("Flight SQL row exceeds max_batch_bytes")));
		}
	}
	for (;;)
	{
		status = af_writer_runtime_append(state->runtime, values, row_bytes,
										  &state->error);
		if (status != AF_WRITER_RETRY_ROW)
			break;

		/*
		 * A previous batch is queued before this row; retain its borrowed
		 * views.
		 */
		writer_wait(state, 1, &state->error);
	}
	MemoryContextSwitchTo(old);
	if (!state->row_context->isReset || state->row_context->firstchild != NULL)
		MemoryContextReset(state->row_context);
	if (status != 0)
		writer_wait(state, status, &state->error);
}

void
af_flightsql_writer_finish(void *opaque)
{
	FlightSqlPgWriter *state = opaque;
	AFWriterError error = {{0}};
	int			status;
	char		context[2048];

	if (state == NULL || !af_resource_is_registered(state))
		return;
	CHECK_FOR_INTERRUPTS();
	status = af_writer_runtime_finish(state->runtime, &error);
	writer_wait(state, status, &error);
	af_writer_runtime_context(state->runtime, context, sizeof(context));
	elog(DEBUG1, "Flight SQL ingest completed%s", context);
	writer_cleanup(state);
}

void
af_flightsql_writer_abort(void *state)
{
	if (state != NULL && af_resource_is_registered(state))
		writer_cleanup(state);
}

char *
af_flightsql_writer_schema(Relation rel, List *target_attrs, int *schema_len,
						   char **schema_fingerprint)
{
	FlightSqlPgWriter *state = writer_new(rel, target_attrs, AF_DEFAULT_MAX_BATCH_BYTES);
	AFWriterError error = {{0}};
	AFWriterOptions options = {0};
	const unsigned char *data;
	pg_sha256_ctx sha;
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	static const char hex[] = "0123456789abcdef";
	char	   *result;
	char	   *fingerprint;
	int			i;

	options.memory_budget = af_resource_memory_budget(state->reservation);
	writer_error(af_writer_runtime_open(state->columns, state->ncolumns, &options,
										&state->runtime, &error), &error);
	writer_error(af_writer_runtime_schema(state->runtime, &data, schema_len, &error), &error);
	result = palloc(*schema_len);
	memcpy(result, data, *schema_len);
	pg_sha256_init(&sha);
	pg_sha256_update(&sha, data, *schema_len);
	pg_sha256_final(&sha, digest);
	fingerprint = palloc(PG_SHA256_DIGEST_STRING_LENGTH);
	for (i = 0; i < PG_SHA256_DIGEST_LENGTH; ++i)
	{
		fingerprint[i * 2] = hex[digest[i] >> 4];
		fingerprint[i * 2 + 1] = hex[digest[i] & 0xf];
	}
	fingerprint[PG_SHA256_DIGEST_STRING_LENGTH - 1] = '\0';
	*schema_fingerprint = fingerprint;
	writer_cleanup(state);
	return result;
}

#else							/* !USE_ARROW_FLIGHT */
void *
af_flightsql_writer_open(Relation rel, List *attrs, const char *url,
						 const char *table, const char *schema, const char *catalog, int rows,
						 int bytes, int timeout, bool verify, const char *transaction,
						 const ArrowFlightSecurityOptions *security, const ArrowFlightSqlMppRoute *route)
{
	af_check_arrow_flight_linkage();
	return NULL;
}
char *
af_flightsql_writer_schema(Relation rel, List *attrs, int *length, char **fingerprint)
{
	af_check_arrow_flight_linkage();
	return NULL;
}
void
af_flightsql_writer_append(void *state, TupleTableSlot *slot)
{
	af_check_arrow_flight_linkage();
}

void
af_flightsql_writer_finish(void *state)
{
}

void
af_flightsql_writer_abort(void *state)
{
}
#endif
