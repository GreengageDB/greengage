/* PostgreSQL-free C ABI. All returned buffers are owned by the runtime. */
#ifndef FLIGHTSQL_READER_RUNTIME_H
#define FLIGHTSQL_READER_RUNTIME_H
#include "arrowflight_wire.h"

#ifdef __cplusplus
extern "C"
{
#endif
	struct ArrowArray;
	struct ArrowSchema;

	typedef struct AFReaderOptions
	{
		ArrowFlightConnection connection;
		ArrowFlightSecurityOptions security;
		int timeout_ms;
		int read_timeout_ms;
		int max_batch_bytes;
		int max_endpoints;
		int64_t memory_budget;
		int segment_index;
		int segment_count;
		bool (*interrupted)(void *);
		void *interrupt_context;
	} AFReaderOptions;

	typedef struct AFReaderError
	{
		char message[2048];
	} AFReaderError;
	typedef struct AFReaderString
	{
		char *data;
		size_t size;
	} AFReaderString;

	bool af_reader_open(const AFReaderOptions *, const char *, void **, struct ArrowSchema **,
						uint64_t *, AFReaderError *) AF_NOEXCEPT;
	bool af_reader_next(void *, struct ArrowArray **, struct ArrowSchema **,
						uint64_t *, AFReaderError *) AF_NOEXCEPT;
	void af_reader_close(void *) AF_NOEXCEPT;
	bool af_reader_execute(const AFReaderOptions *, const char *, int, int, AFReaderString *,
						   AFReaderError *) AF_NOEXCEPT;
	/* Dispatcher statement cleanup only; never called by a QE. */
	void af_reader_discard_query(const AFReaderOptions *, const char *, int) AF_NOEXCEPT;
	bool af_reader_capabilities(const AFReaderOptions *, ArrowFlightSqlCapabilities *,
								AFReaderError *) AF_NOEXCEPT;
	bool af_reader_control(const AFReaderOptions *, int, const char *, const char *,
						   AFReaderString *, AFReaderError *) AF_NOEXCEPT;
	void af_reader_string_free(AFReaderString *) AF_NOEXCEPT;
	void af_reader_capabilities_free(ArrowFlightSqlCapabilities *) AF_NOEXCEPT;
	bool af_reader_compiled(void) AF_NOEXCEPT;
#ifdef __cplusplus
}
#endif
#endif
