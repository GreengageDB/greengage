/* PostgreSQL-facing Flight reader. No C++ stack frames exist during decoding. */
#include "arrowflight_internal.h"
#include "arrowflight_resource.h"
#include "flightsql_reader_runtime.h"
#include "catalog/pg_type.h"
#include "cdb/cdbutil.h"
#include "cdb/cdbvars.h"
#include "common/int.h"
#include "miscadmin.h"
#include "mb/pg_wchar.h"
#include "portability/instr_time.h"
#include "utils/builtins.h"
#include "utils/cash.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/inet.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"
#include <limits.h>
#include <string.h>
#include <sys/stat.h>
#ifdef USE_ARROW_FLIGHT
#include <arrow/c/abi.h>

/* This object outlives portal/query contexts and is freed by its ResourceOwner. */
typedef struct AFReaderState
{
	void	   *runtime;
	void	   *reservation;
	struct ArrowArray *array;
	struct ArrowSchema *schema;
	int64		row;
	uint64_t	schema_generation;
	uint64_t	mapped_generation;
	int		   *columns;
	int			natts;
} AFReaderState;

/*
 * Capability metadata is immutable for most sessions, but is not an authority
 * for authentication. Keep a small per-backend cache: each ingest still opens
 * its own authenticated connection. Include effective user, database encoding,
 * complete connection options and credential file identities in the key, and
 * expire entries after 30 seconds to bound staleness after a server upgrade.
 * Entries contain PostgreSQL allocations only, with no runtime/client objects.
 */
#define AF_CAPABILITY_CACHE_ENTRIES 16
#define AF_CAPABILITY_CACHE_ENTRY_BYTES (64 * 1024)
#define AF_CAPABILITY_CACHE_TTL_MS 30000

typedef struct AFCapabilityCacheEntry
{
	TimestampTz created;
	TimestampTz used;
	int			key_length;
	ArrowFlightSqlCapabilities capabilities;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} AFCapabilityCacheEntry;

static AFCapabilityCacheEntry *af_capability_cache[AF_CAPABILITY_CACHE_ENTRIES];

static bool
af_capability_key_string(StringInfo key, const char *value)
{
	Size		length = value == NULL ? 0 : strlen(value);
	int			encoded_length;

	if (key->len > AF_CAPABILITY_CACHE_ENTRY_BYTES - (int) sizeof(encoded_length) ||
		length > AF_CAPABILITY_CACHE_ENTRY_BYTES - key->len - sizeof(encoded_length))
		return false;
	encoded_length = value == NULL ? -1 : (int) length;
	appendBinaryStringInfo(key, (const char *) &encoded_length, sizeof(encoded_length));
	if (length > 0)
		appendBinaryStringInfo(key, value, length);
	return true;
}

static bool
af_capability_key_file(StringInfo key, const char *path)
{
	struct stat info;

	/* Do not append struct stat itself: its padding is not a stable key. */
	int64		identity[10];

	if (!af_capability_key_string(key, path))
		return false;
	if (path == NULL || path[0] == '\0')
		return true;
	if (stat(path, &info) != 0)
		return false;
	identity[0] = info.st_dev;
	identity[1] = info.st_ino;
	identity[2] = info.st_size;
	identity[3] = info.st_mode;
	identity[4] = info.st_uid;
	identity[5] = info.st_gid;
#if defined(__APPLE__)
	identity[6] = info.st_mtimespec.tv_sec;
	identity[7] = info.st_mtimespec.tv_nsec;
	identity[8] = info.st_ctimespec.tv_sec;
	identity[9] = info.st_ctimespec.tv_nsec;
#elif defined(__linux__) || defined(__FreeBSD__)
	identity[6] = info.st_mtim.tv_sec;
	identity[7] = info.st_mtim.tv_nsec;
	identity[8] = info.st_ctim.tv_sec;
	identity[9] = info.st_ctim.tv_nsec;
#else
	/* Second-resolution timestamps cannot reliably detect token rotation. */
	return false;
#endif
	if (key->len > AF_CAPABILITY_CACHE_ENTRY_BYTES - (int) sizeof(identity))
		return false;
	appendBinaryStringInfo(key, (const char *) identity, sizeof(identity));
	return true;
}

static StringInfo
af_capability_cache_key(const char *url, const ArrowFlightSecurityOptions *security)
{
	StringInfo	key = makeStringInfo();
	Oid			userid = GetUserId();
	int			encoding = GetDatabaseEncoding();
	ArrowFlightSecurityOptions empty = {0};

	if (security == NULL)
		security = &empty;
	appendBinaryStringInfo(key, (const char *) &userid, sizeof(userid));
	appendBinaryStringInfo(key, (const char *) &encoding, sizeof(encoding));
	if (!af_capability_key_string(key, url) ||
		!af_capability_key_string(key, security->endpoint_location_allowlist) ||
		!af_capability_key_file(key, security->tls_ca_file) ||
		!af_capability_key_file(key, security->tls_client_cert_file) ||
		!af_capability_key_file(key, security->tls_client_key_file) ||
		!af_capability_key_file(key, security->auth_token_file))
	{
		pfree(key->data);
		pfree(key);
		return NULL;
	}
	return key;
}

static bool
af_capability_cache_expired(const AFCapabilityCacheEntry *entry, TimestampTz now)
{
	return now < entry->created ||
		TimestampDifferenceExceeds(entry->created, now, AF_CAPABILITY_CACHE_TTL_MS);
}

static bool
af_capability_cache_get(StringInfo key, ArrowFlightSqlCapabilities *capabilities)
{
	TimestampTz now = GetCurrentTimestamp();
	int			i;

	if (key == NULL)
		return false;
	for (i = 0; i < AF_CAPABILITY_CACHE_ENTRIES; ++i)
	{
		AFCapabilityCacheEntry *entry = af_capability_cache[i];

		if (entry != NULL && !af_capability_cache_expired(entry, now) &&
			entry->key_length == key->len &&
			memcmp(entry->data, key->data, key->len) == 0)
		{
			*capabilities = entry->capabilities;
			capabilities->server_name = pstrdup(entry->capabilities.server_name);
			capabilities->server_version = pstrdup(entry->capabilities.server_version);
			entry->used = now;
			return true;
		}
	}
	return false;
}

static void
af_capability_cache_put(StringInfo key, const ArrowFlightSqlCapabilities *capabilities)
{
	TimestampTz now = GetCurrentTimestamp();
	Size		name_length = strlen(capabilities->server_name) + 1;
	Size		version_length = strlen(capabilities->server_version) + 1;
	Size		size;
	AFCapabilityCacheEntry *entry;
	char	   *position;
	int			slot = 0;
	int			i;

	if (key == NULL)
		return;
	size = offsetof(AFCapabilityCacheEntry, data) + key->len + name_length + version_length;
	if (size > AF_CAPABILITY_CACHE_ENTRY_BYTES)
		return;
	for (i = 0; i < AF_CAPABILITY_CACHE_ENTRIES; ++i)
	{
		if (af_capability_cache[i] == NULL ||
			af_capability_cache_expired(af_capability_cache[i], now))
		{
			slot = i;
			break;
		}
		if (af_capability_cache[i]->used < af_capability_cache[slot]->used)
			slot = i;
	}
	if (af_capability_cache[slot] != NULL)
	{
		pfree(af_capability_cache[slot]);
		af_capability_cache[slot] = NULL;
	}
	entry = MemoryContextAlloc(TopMemoryContext, size);
	entry->created = now;
	entry->used = now;
	entry->key_length = key->len;
	entry->capabilities = *capabilities;
	memcpy(entry->data, key->data, key->len);
	position = entry->data + key->len;
	entry->capabilities.server_name = position;
	memcpy(position, capabilities->server_name, name_length);
	position += name_length;
	entry->capabilities.server_version = position;
	memcpy(position, capabilities->server_version, version_length);
	af_capability_cache[slot] = entry;
}

static bool
af_control_interrupted(void *ignored)
{
	(void) ignored;
	return InterruptHoldoffCount == 0 &&
		(ProcDiePending || (QueryCancelPending && QueryCancelHoldoffCount == 0));
}
static bool
af_read_interrupted(void *ignored)
{
	return QueryFinishPending || af_control_interrupted(ignored);
}
static void
af_reader_options(const char *url, const ArrowFlightSecurityOptions *security,
				  AFReaderOptions *options)
{
	memset(options, 0, sizeof(*options));
	af_parse_flight_connection(url, &options->connection);
	options->timeout_ms = af_get_url_int_option(url, "timeout_ms", -1, -1, INT_MAX);
	options->read_timeout_ms = af_get_url_int_option(url, "read_timeout_ms", -1, -1, INT_MAX);
	options->max_batch_bytes = af_get_url_int_option(
													 url, "max_batch_bytes", AF_DEFAULT_MAX_BATCH_BYTES, 0, 64 * 1024 * 1024 - 65536);
	if (options->max_batch_bytes == 0)
		options->max_batch_bytes = AF_DEFAULT_MAX_BATCH_BYTES;
	if (security != NULL)
		options->security = *security;
	options->max_endpoints = AF_FLIGHT_SQL_DEFAULT_MAX_ENDPOINTS;
	options->segment_index = GpIdentity.segindex;
	options->segment_count = getgpsegmentCount();
	options->interrupted = af_control_interrupted;
}

/* The dispatcher owns the remote statement until ExecutorEnd or abort. */
typedef struct AFQueryGuard
{
	MemoryContext context;
	const void *query_owner;
	AFReaderOptions options;
	AFReaderString output;
	char	   *encoded_info;
	struct AFQueryGuard *next;
} AFQueryGuard;

static AFQueryGuard *af_query_guards = NULL;
static bool af_query_cleanup_active = false;
static instr_time af_query_cleanup_started;

static int
af_query_cleanup_remaining_ms(void)
{
	int			remaining = af_resource_cleanup_remaining_ms();

	if (remaining >= 0)
		return remaining;
	if (af_query_cleanup_active)
	{
		instr_time	elapsed;
		double		milliseconds;

		INSTR_TIME_SET_CURRENT(elapsed);
		INSTR_TIME_SUBTRACT(elapsed, af_query_cleanup_started);
		milliseconds = INSTR_TIME_GET_MILLISEC(elapsed);
		return milliseconds >= 1000 ? 0 : 1000 - (int) milliseconds;
	}
	return 1000;
}

static void
af_query_guard_cleanup(void *opaque)
{
	AFQueryGuard *guard = opaque;
	AFQueryGuard **link;
	MemoryContext context = guard->context;
	const char *info = guard->encoded_info != NULL ?
	guard->encoded_info : guard->output.data;
	int			remaining = af_query_cleanup_remaining_ms();

	for (link = &af_query_guards; *link != NULL; link = &(*link)->next)
		if (*link == guard)
		{
			*link = guard->next;
			break;
		}
	af_resource_unregister(guard);
	if (info != NULL && remaining > 0 && !in_error_recursion_trouble())
		af_reader_discard_query(&guard->options, info, remaining);
	af_reader_string_free(&guard->output);
	if (CurrentMemoryContext == context)
		MemoryContextSwitchTo(TopMemoryContext);
	MemoryContextDelete(context);
}

static char *
af_query_guard_string(MemoryContext context, const char *value)
{
	return value == NULL ? NULL : MemoryContextStrdup(context, value);
}

static AFQueryGuard *
af_query_guard_new(const AFReaderOptions *options, const void *query_owner)
{
	MemoryContext context = AllocSetContextCreate(TopMemoryContext,
												  "Flight SQL query guard", ALLOCSET_SMALL_SIZES);
	AFQueryGuard *guard;

	PG_TRY();
	{
		guard = MemoryContextAllocZero(context, sizeof(*guard));
		guard->context = context;
		guard->query_owner = query_owner;
		guard->options = *options;
		af_resource_register(guard, af_query_guard_cleanup, "Flight SQL statement");
	}
	PG_CATCH();
	{
		MemoryContextDelete(context);
		PG_RE_THROW();
	}
	PG_END_TRY();
	guard->next = af_query_guards;
	af_query_guards = guard;
	guard->options.security.tls_ca_file =
		af_query_guard_string(context, options->security.tls_ca_file);
	guard->options.security.tls_client_cert_file =
		af_query_guard_string(context, options->security.tls_client_cert_file);
	guard->options.security.tls_client_key_file =
		af_query_guard_string(context, options->security.tls_client_key_file);
	guard->options.security.auth_token_file =
		af_query_guard_string(context, options->security.auth_token_file);
	guard->options.security.endpoint_location_allowlist =
		af_query_guard_string(context, options->security.endpoint_location_allowlist);
	return guard;
}

static void
af_reader_error(const char *operation, const AFReaderError *error)
{
	CHECK_FOR_INTERRUPTS();
	ereport(ERROR, (errcode(ERRCODE_FDW_ERROR), errmsg("%s: %s", operation, error->message)));
}
static void
af_reader_cleanup(void *resource)
{
	AFReaderState *state = resource;

	af_reader_close(state->runtime);
	if (state->columns != NULL)
		pfree(state->columns);

	/*
	 * The reservation is independently owned. Registry release order closes
	 * runtime before releasing its budget; explicit close releases both.
	 */
	pfree(state);
}
static const char *
af_format_name(const char *format)
{
	static const char *formats[] = {"b", "c", "C", "s", "S", "i", "I", "l",
	"L", "f", "g", "u", "U", "z", "Z"};
	static const char *names[] = {"bool", "int8", "uint8", "int16", "uint16",
		"int32", "uint32", "int64", "uint64", "float",
	"double", "string", "large_string", "binary", "large_binary"};
	size_t		i;

	for (i = 0; i < lengthof(formats); ++i)
		if (strcmp(format, formats[i]) == 0)
			return names[i];
	return format;
}

static void
af_reader_bad_type(Form_pg_attribute attr, const struct ArrowSchema *schema)
{
	ereport(
			ERROR,
			(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
			 errmsg("column \"%s\" expects Greengage type oid %u but Arrow Flight stream returned %s",
					NameStr(attr->attname), attr->atttypid, af_format_name(schema->format))));
}
static bool
af_string_format(const char *format)
{
	return strcmp(format, "u") == 0 || strcmp(format, "U") == 0;
}
static void
af_validate_field(Form_pg_attribute attr, const struct ArrowSchema *schema)
{
	const char *f = schema->format;
	bool		valid = false;

	if (schema->dictionary != NULL)
	{
		if (af_type_is_enum(attr->atttypid) && af_string_format(schema->dictionary->format) &&
			(strcmp(f, "c") == 0 || strcmp(f, "C") == 0 || strcmp(f, "s") == 0 ||
			 strcmp(f, "S") == 0 || strcmp(f, "i") == 0 || strcmp(f, "I") == 0 ||
			 strcmp(f, "l") == 0 || strcmp(f, "L") == 0))
			return;
		af_reader_bad_type(attr, schema);
	}
	switch (attr->atttypid)
	{
		case BOOLOID:
			valid = strcmp(f, "b") == 0;
			break;
		case INT2OID:
			valid = strcmp(f, "s") == 0;
			break;
		case INT4OID:
			valid = strcmp(f, "i") == 0;
			break;
		case INT8OID:
		case CASHOID:
			valid = strcmp(f, "l") == 0;
			break;
		case FLOAT4OID:
			valid = strcmp(f, "f") == 0;
			break;
		case FLOAT8OID:
			valid = strcmp(f, "g") == 0;
			break;
		case NUMERICOID:
			{
				int			precision,
							scale,
							bits = 128;
				int			count = sscanf(f, "d:%d,%d,%d", &precision, &scale, &bits);

				valid = count >= 2 && bits == 128 && precision > 0 && precision <= 38 && scale >= -38 &&
					scale <= 38;
				break;
			}
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
			valid = af_string_format(f);
			break;
		case BYTEAOID:
			valid = strcmp(f, "z") == 0 || strcmp(f, "Z") == 0;
			break;
		case UUIDOID:
			valid = strcmp(f, "w:16") == 0 || af_string_format(f);
			break;
		case INTERVALOID:
			valid = strcmp(f, "tin") == 0 || af_string_format(f);
			break;
		case INETOID:
		case CIDROID:
			valid = strcmp(f, "w:18") == 0;
			break;
		case MACADDROID:
			valid = strcmp(f, "w:6") == 0;
			break;
		case DATEOID:
			valid = strcmp(f, "tdD") == 0 || strcmp(f, "tdm") == 0;
			break;
		case TIMEOID:
			valid = strcmp(f, "tts") == 0 || strcmp(f, "ttm") == 0 || strcmp(f, "ttu") == 0 ||
				strcmp(f, "ttn") == 0;
			break;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			valid = strlen(f) >= 4 && f[0] == 't' && f[1] == 's' && strchr("smun", f[2]) != NULL &&
				f[3] == ':';
			if (valid && attr->atttypid == TIMESTAMPOID && f[4] != '\0')
				ereport(ERROR, (errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
								errmsg("column \"%s\" requires Arrow timestamp without timezone",
									   NameStr(attr->attname))));
			if (valid && attr->atttypid == TIMESTAMPTZOID && f[4] == '\0')
				ereport(
						ERROR,
						(errcode(ERRCODE_FDW_INVALID_DATA_TYPE),
						 errmsg("column \"%s\" requires an Arrow timestamp with an explicit timezone",
								NameStr(attr->attname))));

			/*
			 * Every timezone-bearing Arrow timestamp is an epoch-based
			 * instant.
			 */
			break;
		default:
			valid = af_type_uses_text_exchange(attr->atttypid) && af_string_format(f);
			break;
	}
	if (!valid)
		af_reader_bad_type(attr, schema);
}
static void
af_validate_schema(AFReaderState *state, TupleDesc desc, const bool *projected)
{
	int			i,
				j;
	struct ArrowSchema *schema = state->schema;

	if (schema == NULL || strcmp(schema->format, "+s") != 0)
		ereport(ERROR, (errmsg("Arrow Flight did not return a record schema")));
	for (i = 0; i < desc->natts; ++i)
		state->columns[i] = -1;
	for (j = 0; j < schema->n_children; ++j)
	{
		struct ArrowSchema *field = schema->children[j];
		int32		namelen;
		char	   *name = af_from_utf8(field->name, strlen(field->name), &namelen);

		for (i = 0; i < desc->natts; ++i)
		{
			Form_pg_attribute attr = TupleDescAttr(desc, i);

			if (attr->attisdropped || (projected != NULL && !projected[i]) ||
				strcmp(NameStr(attr->attname), name) != 0)
				continue;
			if (state->columns[i] >= 0)
				ereport(ERROR,
						(errmsg("Arrow Flight stream returned duplicate column \"%s\"", name)));
			af_validate_field(attr, field);
			state->columns[i] = j;
		}
		pfree(name);
	}
	for (i = 0; i < desc->natts; ++i)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);

		if (!attr->attisdropped && (projected == NULL || projected[i]) && state->columns[i] < 0)
			ereport(ERROR, (errmsg("Arrow Flight stream did not return requested column \"%s\"",
								   NameStr(attr->attname))));
	}
}
static bool
af_array_null(const struct ArrowArray *array, int64 index)
{
	const unsigned char *bits = array->buffers[0];

	index += array->offset;
	return bits != NULL && (bits[index >> 3] & (1u << (index & 7))) == 0;
}

/* Values have been validated before export. memcpy also permits unaligned buffers. */
#define AF_LOAD(type, array, index, target)                                                        \
	memcpy(&(target),                                                                              \
		   (const char *)(array)->buffers[1] + ((array)->offset + (index)) * sizeof(type),         \
		   sizeof(type))
static int64
af_integer(const struct ArrowArray *array, const char *format, int64 index)
{
	switch (*format)
	{
		case 'c':
			{
				int8		v;

				AF_LOAD(int8, array, index, v);
				return v;
			}
		case 'C':
			{
				uint8		v;

				AF_LOAD(uint8, array, index, v);
				return v;
			}
		case 's':
			{
				int16		v;

				AF_LOAD(int16, array, index, v);
				return v;
			}
		case 'S':
			{
				uint16		v;

				AF_LOAD(uint16, array, index, v);
				return v;
			}
		case 'i':
			{
				int32		v;

				AF_LOAD(int32, array, index, v);
				return v;
			}
		case 'I':
			{
				uint32		v;

				AF_LOAD(uint32, array, index, v);
				return v;
			}
		case 'l':
			{
				int64		v;

				AF_LOAD(int64, array, index, v);
				return v;
			}
		case 'L':
			{
				uint64		v;

				AF_LOAD(uint64, array, index, v);
				if (v > PG_INT64_MAX)
					ereport(ERROR, (errmsg("Arrow dictionary index is out of range")));
				return (int64) v;
			}
	}
	elog(ERROR, "invalid Arrow integer format");
	return 0;
}
static const char *
af_bytes(const struct ArrowArray *array, const char *format, int64 index, int32 *length)
{
	int64		begin,
				end;

	index += array->offset;
	if (*format == 'U' || *format == 'Z')
	{
		memcpy(&begin, (const char *) array->buffers[1] + index * sizeof(int64), sizeof(int64));
		memcpy(&end, (const char *) array->buffers[1] + (index + 1) * sizeof(int64), sizeof(int64));
	}
	else
	{
		int32		first,
					last;

		memcpy(&first, (const char *) array->buffers[1] + index * sizeof(int32), sizeof(int32));
		memcpy(&last, (const char *) array->buffers[1] + (index + 1) * sizeof(int32), sizeof(int32));
		begin = first;
		end = last;
	}
	if (begin < 0 || end < begin || end - begin > (int64) MaxAllocSize - VARHDRSZ)
		ereport(ERROR, (errmsg("Arrow Flight value exceeds maximum varlena length")));
	*length = (int32) (end - begin);
	/* An empty array may legally have a NULL values buffer. */
	return *length == 0 ? "" : (const char *) array->buffers[2] + begin;
}
static int64
af_time_usecs(Form_pg_attribute attr, int64 value, char unit)
{
	int64		usecs;

	if (unit == 'n')
	{
		if (value % 1000 != 0)
			ereport(ERROR, (errmsg("column \"%s\" Arrow nanoseconds cannot be represented exactly "
								   "as Greengage microseconds",
								   NameStr(attr->attname))));
		usecs = value / 1000;
	}
	else if (unit == 'u')
		usecs = value;
	else if (pg_mul_s64_overflow(value, unit == 's' ? USECS_PER_SEC : 1000, &usecs))
		ereport(ERROR,
				(errmsg("column \"%s\" time value is out of range", NameStr(attr->attname))));
	return usecs;
}
static void
af_time_precision(Form_pg_attribute attr, int64 value)
{
	static const int64 units[] = {1000000, 100000, 10000, 1000, 100, 10, 1};

	if (attr->atttypmod >= 0 && attr->atttypmod <= 6 && value % units[attr->atttypmod] != 0)
		ereport(
				ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("column \"%s\" value cannot be represented exactly at declared time precision",
						NameStr(attr->attname))));
}
static Datum
af_interval_precision(Form_pg_attribute attr, Datum original)
{
	static const int64 units[] = {1000000, 100000, 10000, 1000, 100, 10, 1};
	Interval   *value = DatumGetIntervalP(original);
	int			range;
	int			precision;
	bool		exact = true;

	if (attr->atttypmod < 0)
		return original;
	range = INTERVAL_RANGE(attr->atttypmod);
	precision = INTERVAL_PRECISION(attr->atttypmod);
	/*
	 * Follow AdjustIntervalForTypmod's least-significant-field rules, checking
	 * rather than rounding.  Calling interval_scale first is unsafe even for
	 * exact values: its signed rounding offset (or -INT64_MIN) can overflow.
	 * Fields to the left of the specified range are intentionally retained.
	 */
	switch (range)
	{
		case INTERVAL_MASK(YEAR):
			exact = value->month % MONTHS_PER_YEAR == 0 &&
				value->day == 0 && value->time == 0;
			break;
		case INTERVAL_MASK(MONTH):
		case INTERVAL_MASK(YEAR) | INTERVAL_MASK(MONTH):
			exact = value->day == 0 && value->time == 0;
			break;
		case INTERVAL_MASK(DAY):
			exact = value->time == 0;
			break;
		case INTERVAL_MASK(HOUR):
		case INTERVAL_MASK(DAY) | INTERVAL_MASK(HOUR):
			exact = value->time % USECS_PER_HOUR == 0;
			break;
		case INTERVAL_MASK(MINUTE):
		case INTERVAL_MASK(DAY) | INTERVAL_MASK(HOUR) | INTERVAL_MASK(MINUTE):
		case INTERVAL_MASK(HOUR) | INTERVAL_MASK(MINUTE):
			exact = value->time % USECS_PER_MINUTE == 0;
			break;
		case INTERVAL_MASK(SECOND):
		case INTERVAL_MASK(DAY) | INTERVAL_MASK(HOUR) | INTERVAL_MASK(MINUTE) | INTERVAL_MASK(SECOND):
		case INTERVAL_MASK(HOUR) | INTERVAL_MASK(MINUTE) | INTERVAL_MASK(SECOND):
		case INTERVAL_MASK(MINUTE) | INTERVAL_MASK(SECOND):
		case INTERVAL_FULL_RANGE:
			break;
		default:
			elog(ERROR, "unrecognized interval typmod: %d", attr->atttypmod);
	}
	if (precision != INTERVAL_FULL_PRECISION)
	{
		if (precision < 0 || precision > MAX_INTERVAL_PRECISION)
			ereport(
					ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("interval(%d) precision must be between %d and %d",
							precision, 0, MAX_INTERVAL_PRECISION)));
		exact = exact && value->time % units[precision] == 0;
	}
	if (!exact)
		ereport(
				ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("column \"%s\" interval cannot be represented exactly at declared precision",
						NameStr(attr->attname))));
	return original;
}
static Datum
af_decode_value(Form_pg_attribute attr, const struct ArrowSchema *schema,
				const struct ArrowArray *array, int64 row, bool *isnull)
{
	const char *f = schema->format;
	const char *data;
	int32		len;
	int64		value;

	*isnull = af_array_null(array, row);
	if (*isnull)
		return (Datum) 0;
	if (schema->dictionary != NULL)
	{
		value = af_integer(array, f, row);
		if (value < 0 || value >= array->dictionary->length ||
			af_array_null(array->dictionary, value))
			ereport(ERROR, (errmsg("column \"%s\" has an invalid Arrow dictionary index",
								   NameStr(attr->attname))));
		return af_decode_value(attr, schema->dictionary, array->dictionary, value, isnull);
	}
	if (af_string_format(f))
	{
		const char *converted;
		char	   *allocation;
		Datum		result;

		data = af_bytes(array, f, row, &len);
		converted = af_from_utf8_view(data, len, &len, &allocation);
		if (attr->atttypid == TEXTOID)
			result = PointerGetDatum(cstring_to_text_with_len(converted, len));
		else if (attr->atttypid == VARCHAROID)
			result = af_input_varchar_datum(attr, converted, len);
		else if (attr->atttypid == INTERVALOID)
			result = af_interval_precision(attr, af_input_interval_text_exact(converted, len));
		else
			result = af_input_text_datum(attr, converted, len);
		if (allocation != NULL)
			pfree(allocation);
		return result;
	}
	switch (attr->atttypid)
	{
		case BOOLOID:
			return BoolGetDatum((((const uint8 *) array->buffers[1])[(row + array->offset) >> 3] &
								 (1u << ((row + array->offset) & 7))) != 0);
		case INT2OID:
			return Int16GetDatum((int16) af_integer(array, f, row));
		case INT4OID:
			return Int32GetDatum((int32) af_integer(array, f, row));
		case INT8OID:
			return Int64GetDatum(af_integer(array, f, row));
		case CASHOID:
			return CashGetDatum(af_integer(array, f, row));
		case FLOAT4OID:
			{
				float4		v;

				AF_LOAD(float4, array, row, v);
				return Float4GetDatum(v);
			}
		case FLOAT8OID:
			{
				float8		v;

				AF_LOAD(float8, array, row, v);
				return Float8GetDatum(v);
			}
		case NUMERICOID:
			{
				unsigned	__int128 coefficient;
				char		digits[42],
				text[		96];
				int			end = sizeof(digits) - 1,
							precision,
							scale;
				bool		negative;
				Datum		original,
							adjusted;

				AF_LOAD(unsigned __int128, array, row, coefficient);
				negative = (coefficient >> 127) != 0;
				if (negative)
					coefficient = ~coefficient + 1;
				digits[end] = '\0';
				do
				{
					digits[--end] = '0' + coefficient % 10;
					coefficient /= 10;
				} while (coefficient != 0);
				if (sscanf(f, "d:%d,%d", &precision, &scale) != 2)
					elog(ERROR, "invalid Arrow decimal format");
				snprintf(text, sizeof(text), "%s%se%d", negative ? "-" : "", digits + end, -scale);
				original = DirectFunctionCall3(numeric_in, CStringGetDatum(text),
											   ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
				if (attr->atttypmod < 0)
					return original;
				adjusted = DirectFunctionCall2(numeric, original, Int32GetDatum(attr->atttypmod));
				if (cmp_numerics(DatumGetNumeric(original), DatumGetNumeric(adjusted)) != 0)
					ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
									errmsg("column \"%s\" numeric value cannot be represented exactly "
										   "at declared precision and scale",
										   NameStr(attr->attname))));
				return adjusted;
			}
		case BYTEAOID:
			{
				bytea	   *result;

				data = af_bytes(array, f, row, &len);
				result = palloc(VARHDRSZ + len);
				SET_VARSIZE(result, VARHDRSZ + len);
				memcpy(VARDATA(result), data, len);
				return PointerGetDatum(result);
			}
		case UUIDOID:
			return af_uuid_datum_from_bytes((const unsigned char *) array->buffers[1] +
											(row + array->offset) * UUID_LEN,
											UUID_LEN);
		case INTERVALOID:
			{
				int32		months,
							days;
				int64		nanos;

				data = (const char *) array->buffers[1] + (row + array->offset) * 16;
				memcpy(&months, data, 4);
				memcpy(&days, data + 4, 4);
				memcpy(&nanos, data + 8, 8);
				if (nanos % 1000 != 0)
					ereport(ERROR, (errmsg("column \"%s\" Arrow interval is not microsecond-aligned",
										   NameStr(attr->attname))));
				return af_interval_precision(attr,
											 af_interval_datum_from_parts(months, days, nanos / 1000));
			}
		case TIMEOID:
			if (f[2] == 's' || f[2] == 'm')
			{
				int32		v;

				AF_LOAD(int32, array, row, v);
				value = v;
			}
			else
				AF_LOAD(int64, array, row, value);
			value = af_time_usecs(attr, value, f[2]);
			if (value < 0 || value >= USECS_PER_DAY)
				ereport(ERROR, (errmsg("column \"%s\" Arrow time value is out of range",
									   NameStr(attr->attname))));
			af_time_precision(attr, value);
			return TimeADTGetDatum(value);
		case DATEOID:
			{
				int64		days;

				if (strcmp(f, "tdD") == 0)
				{
					int32		v;

					AF_LOAD(int32, array, row, v);
					days = v;
				}
				else
				{
					AF_LOAD(int64, array, row, value);
					if (value % INT64CONST(86400000) != 0)
						ereport(ERROR, (errmsg("column \"%s\" Arrow date64 value is not day-aligned",
											   NameStr(attr->attname))));
					days = value / INT64CONST(86400000);
				}
				days -= AF_ARROW_TO_PG_EPOCH_DAYS;
				if (days < PG_INT32_MIN || days > PG_INT32_MAX || DATE_NOT_FINITE((DateADT) days) ||
					!IS_VALID_DATE(days))
					ereport(ERROR, (errmsg("column \"%s\" date value is out of range",
										   NameStr(attr->attname))));
				return DateADTGetDatum((DateADT) days);
			}
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				int64		usecs;

				AF_LOAD(int64, array, row, value);
				usecs = af_time_usecs(attr, value, f[2]);
				if (pg_sub_s64_overflow(usecs, AF_ARROW_TO_PG_EPOCH_USECS, &value) ||
					!IS_VALID_TIMESTAMP(value))
					ereport(ERROR, (errmsg("column \"%s\" timestamp value is out of range",
										   NameStr(attr->attname))));
				af_time_precision(attr, value);
				return TimestampGetDatum(value);
			}
		case INETOID:
		case CIDROID:
			{
				inet	   *result = palloc0(sizeof(inet));
				const uint8 *payload = (const uint8 *) array->buffers[1] + (row + array->offset) * 18;
				int			bits,
							i;

				ip_family(result) = payload[0];
				if (ip_family(result) != PGSQL_AF_INET && ip_family(result) != PGSQL_AF_INET6)
					ereport(ERROR, (errmsg("column \"%s\" has invalid inet family in Arrow payload",
										   NameStr(attr->attname))));
				ip_bits(result) = payload[1];
				if (ip_bits(result) > ip_maxbits(result))
					ereport(ERROR,
							(errmsg("column \"%s\" has invalid inet mask length in Arrow payload",
									NameStr(attr->attname))));
				memcpy(ip_addr(result), payload + 2, ip_addrsize(result));
				if (attr->atttypid == CIDROID)
					for (bits = ip_bits(result); bits < ip_maxbits(result); ++bits)
						if (ip_addr(result)[bits / 8] & (0x80u >> (bits % 8)))
							ereport(ERROR, (errmsg("column \"%s\" cidr value has host bits set",
												   NameStr(attr->attname))));

				/*
				 * Unused bytes in the fixed-width IPv4 transport must not
				 * hide data.
				 */
				for (i = ip_addrsize(result); i < 16; ++i)
					if (payload[2 + i] != 0)
						ereport(ERROR, (errmsg("column \"%s\" IPv4 payload contains nonzero padding",
											   NameStr(attr->attname))));
				SET_INET_VARSIZE(result);
				return InetPGetDatum(result);
			}
		case MACADDROID:
			{
				macaddr    *result = palloc(sizeof(macaddr));

				memcpy(result, (const char *) array->buffers[1] + (row + array->offset) * 6, 6);
				return MacaddrPGetDatum(result);
			}
	}
	af_reader_bad_type(attr, schema);
	return (Datum) 0;
}
#endif							/* USE_ARROW_FLIGHT */

void
af_check_arrow_flight_linkage(void)
{
	if (!af_reader_compiled())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("Apache Arrow Flight support is not compiled in"),
						errhint("Build the arrowflight extension with USE_ARROW_FLIGHT=1 or "
								"with_arrow_flight=yes.")));
}

TupleTableSlot *
af_flightsql_stream_next_slot(Relation rel, const char *url, const char *serialized,
							  void **flight_state, TupleTableSlot *slot, bool project_all,
							  const bool *projected, const ArrowFlightSecurityOptions *security)
{
#ifdef USE_ARROW_FLIGHT
	AFReaderState *state;
	AFReaderError error = {{0}};
	TupleDesc	desc = RelationGetDescr(rel);
	int			i;

	if (flight_state == NULL)
		elog(ERROR, "flightsql_fdw: invalid Flight stream state pointer");
	CHECK_FOR_INTERRUPTS();
	if (QueryFinishPending)
	{
		af_flightsql_stream_close(*flight_state);
		*flight_state = NULL;
		return slot;
	}
	if (*flight_state == NULL)
	{
		AFReaderOptions options;
		void	   *reservation;

		af_reader_options(url, security, &options);
		options.interrupted = af_read_interrupted;
		reservation =
			af_resource_reserve(Max(options.max_batch_bytes, (int) strlen(serialized)), false);
		options.memory_budget = af_resource_memory_budget(reservation);
		state = MemoryContextAllocZero(TopMemoryContext, sizeof(*state));
		state->reservation = reservation;
		PG_TRY();
		{
			af_resource_register(state, af_reader_cleanup, "Flight SQL read");
		}
		PG_CATCH();
		{
			pfree(state);
			PG_RE_THROW();
		}
		PG_END_TRY();
		*flight_state = state;
		state->natts = desc->natts;
		state->columns = MemoryContextAlloc(TopMemoryContext, sizeof(int) * desc->natts);
		if (!af_reader_open(&options, serialized, &state->runtime, &state->schema,
							&state->schema_generation, &error))
		{
			af_flightsql_stream_close(state);
			*flight_state = NULL;
			if (QueryFinishPending)
				return slot;
			af_reader_error("Flight SQL read failed", &error);
		}
		af_validate_schema(state, desc, project_all ? NULL : projected);
		state->mapped_generation = state->schema_generation;
	}
	state = *flight_state;
	if (state->array == NULL || state->row >= state->array->length)
	{
		if (!af_reader_next(state->runtime, &state->array, &state->schema,
							&state->schema_generation, &error))
		{
			af_flightsql_stream_close(state);
			*flight_state = NULL;
			if (QueryFinishPending)
				return slot;
			af_reader_error("Flight SQL read failed", &error);
		}
		CHECK_FOR_INTERRUPTS();
		if (state->array == NULL || QueryFinishPending)
		{
			af_flightsql_stream_close(state);
			*flight_state = NULL;
			return slot;
		}
		if (state->mapped_generation != state->schema_generation)
		{
			af_validate_schema(state, desc, project_all ? NULL : projected);
			state->mapped_generation = state->schema_generation;
		}
		state->row = 0;
	}
	for (i = 0; i < desc->natts; ++i)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, i);
		int			column = state->columns[i];

		if (attr->attisdropped || (!project_all && !projected[i]))
		{
			slot->tts_values[i] = (Datum) 0;
			slot->tts_isnull[i] = true;
			continue;
		}
		slot->tts_values[i] =
			af_decode_value(attr, state->schema->children[column], state->array->children[column],
							state->row, &slot->tts_isnull[i]);
	}
	++state->row;
	return ExecStoreVirtualTuple(slot);
#else
	af_check_arrow_flight_linkage();
	return slot;
#endif
}
void
af_flightsql_stream_close(void *flight_state)
{
#ifdef USE_ARROW_FLIGHT
	AFReaderState *state = flight_state;
	void	   *reservation;

	if (state == NULL || !af_resource_is_registered(state))
		return;
	reservation = state->reservation;
	af_resource_unregister(state);
	af_reader_cleanup(state);
	af_resource_release(reservation);
#endif
}

char *
af_flightsql_execute_query(const char *url, const char *query, int max_endpoints,
						   int max_plan_bytes, const ArrowFlightSecurityOptions *security,
						   const void *query_owner)
{
#ifdef USE_ARROW_FLIGHT
	AFReaderOptions options;
	AFReaderError error = {{0}};
	AFQueryGuard *guard;
	char	   *utf8;
	int32		length;
	void	   *reservation;

	CHECK_FOR_INTERRUPTS();
	if (query_owner == NULL)
		elog(ERROR, "Flight SQL query discovery requires a dispatcher owner");
	af_reader_options(url, security, &options);
	utf8 = af_to_utf8(query, strlen(query), &length);
	options.max_batch_bytes = Max(options.max_batch_bytes, max_plan_bytes);
	options.max_endpoints = max_endpoints;
	reservation = af_resource_reserve(options.max_batch_bytes, false);
	options.memory_budget = af_resource_memory_budget(reservation);
	guard = af_query_guard_new(&options, query_owner);
	PG_TRY();
	{
		if (!af_reader_execute(&guard->options, utf8, max_endpoints, max_plan_bytes,
							   &guard->output, &error))
			af_reader_error("Flight SQL query discovery failed", &error);
		CHECK_FOR_INTERRUPTS();
		guard->encoded_info = MemoryContextStrdup(guard->context, guard->output.data);
		af_reader_string_free(&guard->output);
		af_resource_release(reservation);
	}
	PG_CATCH();
	{
		af_query_guard_cleanup(guard);
		af_resource_release(reservation);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(utf8);
	/* The plan borrows this string until query_done after ExecutorEnd. */
	return guard->encoded_info;
#else
	af_check_arrow_flight_linkage();
	return NULL;
#endif
}

void
af_flightsql_query_done(const void *query_owner)
{
#ifdef USE_ARROW_FLIGHT
	AFQueryGuard *guard;

	INSTR_TIME_SET_CURRENT(af_query_cleanup_started);
	af_query_cleanup_active = true;
	for (;;)
	{
		for (guard = af_query_guards; guard != NULL; guard = guard->next)
			if (guard->query_owner == query_owner)
				break;
		if (guard == NULL)
			break;
		af_query_guard_cleanup(guard);
	}
	af_query_cleanup_active = false;
#endif
}

void
af_flightsql_get_capabilities(const char *url, const ArrowFlightSecurityOptions *security,
							  ArrowFlightSqlCapabilities *capabilities)
{
#ifdef USE_ARROW_FLIGHT
	AFReaderOptions options;
	AFReaderError error = {{0}};
	ArrowFlightSqlCapabilities *output;
	StringInfo	key;
	StringInfo	final_key;
	void	   *reservation;

	CHECK_FOR_INTERRUPTS();
	af_reader_options(url, security, &options);
	key = af_capability_cache_key(url, security);
	if (af_capability_cache_get(key, capabilities))
	{
		pfree(key->data);
		pfree(key);
		return;
	}
	output = palloc0(sizeof(*output));
	reservation = af_resource_reserve(options.max_batch_bytes, false);
	options.memory_budget = af_resource_memory_budget(reservation);
	PG_TRY();
	{
		int32		length;

		if (!af_reader_capabilities(&options, output, &error))
			af_reader_error("Flight SQL capability discovery failed", &error);
		CHECK_FOR_INTERRUPTS();
		*capabilities = *output;
		capabilities->server_name =
			af_from_utf8(output->server_name, strlen(output->server_name), &length);
		capabilities->server_version =
			af_from_utf8(output->server_version, strlen(output->server_version), &length);
		af_reader_capabilities_free(output);
		af_resource_release(reservation);
	}
	PG_CATCH();
	{
		af_reader_capabilities_free(output);
		af_resource_release(reservation);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(output);
	if (key != NULL)
	{
		/* Do not publish metadata under credentials changed during discovery. */
		final_key = af_capability_cache_key(url, security);
		if (final_key != NULL)
		{
			if (key->len == final_key->len && memcmp(key->data, final_key->data, key->len) == 0)
				af_capability_cache_put(key, capabilities);
			pfree(final_key->data);
			pfree(final_key);
		}
		pfree(key->data);
		pfree(key);
	}
#else
	af_check_arrow_flight_linkage();
#endif
}

#ifdef USE_ARROW_FLIGHT
static char *
af_control(const char *url, int operation, const char *id, const char *name, int timeout_ms,
		   const ArrowFlightSecurityOptions *security, bool return_error)
{
	AFReaderOptions *options = palloc0(sizeof(*options));
	AFReaderError error = {{0}};
	AFReaderString *output = palloc0(sizeof(*output));
	char	   *result = NULL;
	void	   *volatile reservation = NULL;
	MemoryContext context = CurrentMemoryContext;

	PG_TRY();
	{
		bool		ok;

		af_reader_options(url, security, options);
		if (timeout_ms > 0)
			options->timeout_ms = timeout_ms;

		/*
		 * Rollback/release during abort must finish even with a pending
		 * cancel.
		 */
		if (operation == 2 || operation == 5)
			options->interrupted = NULL;
		else
			CHECK_FOR_INTERRUPTS();
		reservation = af_resource_reserve(options->max_batch_bytes, false);
		options->memory_budget = af_resource_memory_budget(reservation);
		ok = af_reader_control(options, operation, id, name, output, &error);
		if (!return_error)
			CHECK_FOR_INTERRUPTS();
		if (!ok && !return_error)
			af_reader_error("Flight SQL transaction operation failed", &error);
		if (!ok)
			result = pstrdup(error.message);
		else if (output->data != NULL)
			result = pstrdup(output->data);
		af_reader_string_free(output);
		af_resource_release(reservation);
		reservation = NULL;
	}
	PG_CATCH();
	{
		if ((operation == 0 || operation == 3) && output->data != NULL)
		{
			AFReaderString discarded = {0};
			AFReaderError cleanup_error = {{0}};

			options->interrupted = NULL;
			options->timeout_ms = 1000;
			options->max_batch_bytes = 65536;
			options->memory_budget = 131072;
			(void) af_reader_control(options, operation == 0 ? 2 : 5, output->data, NULL, &discarded,
									 &cleanup_error);
			if (operation == 3)
				(void) af_reader_control(options, 4, output->data, NULL, &discarded, &cleanup_error);
			af_reader_string_free(&discarded);
		}
		af_reader_string_free(output);
		if (reservation != NULL)
			af_resource_release(reservation);
		if (!return_error)
			PG_RE_THROW();
		else
		{
			ErrorData  *edata;

			MemoryContextSwitchTo(context);
			edata = CopyErrorData();
			FlushErrorState();
			result = pstrdup(edata->message);
			FreeErrorData(edata);
		}
	}
	PG_END_TRY();
	pfree(output);
	pfree(options);
	return result;
}
#endif
char *
af_flightsql_begin_transaction(const char *url, const ArrowFlightSecurityOptions *security)
{
#ifdef USE_ARROW_FLIGHT
	return af_control(url, 0, NULL, NULL, 0, security, false);
#else
	af_check_arrow_flight_linkage();
	return NULL;
#endif
}
char *
af_flightsql_end_transaction(const char *url, const char *id, bool commit, int timeout_ms,
							 const ArrowFlightSecurityOptions *security)
{
#ifdef USE_ARROW_FLIGHT
	return af_control(url, commit ? 1 : 2, id, NULL, timeout_ms, security, true);
#else
	return pstrdup("Arrow Flight SQL support is not compiled in");
#endif
}
char *
af_flightsql_begin_savepoint(const char *url, const char *id, const char *name,
							 const ArrowFlightSecurityOptions *security)
{
#ifdef USE_ARROW_FLIGHT
	return af_control(url, 3, id, name, 0, security, false);
#else
	af_check_arrow_flight_linkage();
	return NULL;
#endif
}
char *
af_flightsql_end_savepoint(const char *url, const char *id, bool release, int timeout_ms,
						   const ArrowFlightSecurityOptions *security)
{
#ifdef USE_ARROW_FLIGHT
	return af_control(url, release ? 4 : 5, id, NULL, timeout_ms, security, true);
#else
	return pstrdup("Arrow Flight SQL support is not compiled in");
#endif
}
