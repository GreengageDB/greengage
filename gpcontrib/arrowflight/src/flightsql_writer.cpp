/*-------------------------------------------------------------------------
 * Flight SQL bulk ingest runtime. No PostgreSQL headers, calls or callbacks.
 * Every exported function catches exceptions before returning to plain C.
 *-------------------------------------------------------------------------
 */
#include "flightsql_writer_abi.h"

#ifdef USE_ARROW_FLIGHT
#include "flightsql_read_client.h"
#include "flightsql_memory_pool.h"
#include "flightsql_security.h"
#include <arrow/api.h>
#include <arrow/array/builder_dict.h>
#include <arrow/flight/sql/client.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/decimal.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <pthread.h>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace
{
template <class T>
T
Value(arrow::Result<T> result)
{
	if (!result.ok())
		throw std::runtime_error(result.status().ToString());
	return std::move(result).ValueOrDie();
}
[[noreturn]] __attribute__((cold, noinline)) void
ThrowStatus(const arrow::Status &status)
{
	throw std::runtime_error(status.ToString());
}

inline void
Check(const arrow::Status &status)
{
	if (!status.ok())
		ThrowStatus(status);
}

template <class Builder>
inline void
AppendScalar(arrow::ArrayBuilder *base, typename Builder::value_type value)
{
	auto *builder = static_cast<Builder *>(base);

	/* Match Arrow's checked Append without constructing an OK Status per value. */
	if (builder->length() >= builder->capacity())
		Check(builder->Reserve(1));
	builder->UnsafeAppend(value);
}

std::string
Text(const char *s)
{
	return s ? s : "";
}
std::string
ReadFile(const char *path, const char *label)
{
	return FlightSqlReadFileBounded(path, label, kFlightSqlMaxPemBytes);
}
std::string
ReadToken(const char *path)
{
	std::string token =
		FlightSqlReadFileBounded(path, "auth_token", kFlightSqlMaxTokenFileBytes);
	while (!token.empty() && (token.back() == '\n' || token.back() == '\r'))
		token.pop_back();
	if (token.empty() || token.size() > AF_MAX_TOKEN_BYTES)
		throw std::runtime_error("Arrow Flight auth_token_file has invalid size");
	FlightSqlCheckTokenBytes(token);
	return token;
}

class BatchReader : public arrow::RecordBatchReader
{
  public:
	BatchReader(std::shared_ptr<arrow::Schema> schema, int64_t limit)
		: schema_(std::move(schema)), limit_(limit)
	{
	}
	std::shared_ptr<arrow::Schema>
	schema() const override
	{
		return schema_;
	}
	arrow::Status
	ReadNext(std::shared_ptr<arrow::RecordBatch> *batch) override
	{
		std::unique_lock<std::mutex> lock(mutex_);
		ready_.wait(lock,
					[this] { return !queue_.empty() || finished_; });
		if (queue_.empty())
		{
			*batch = nullptr;
			return arrow::Status::OK();
		}
		*batch = std::move(queue_.front().batch);
		bytes_ -= queue_.front().bytes;
		queue_.pop_front();
		space_.notify_one();
		return arrow::Status::OK();
	}
	bool
	TryPush(const std::shared_ptr<arrow::RecordBatch> &batch, int64_t bytes)
	{
		std::lock_guard<std::mutex> lock(mutex_);
		if (finished_)
			throw std::runtime_error("Flight SQL ingest reader is closed");
		if (bytes > limit_)
			throw std::runtime_error(
				"Flight SQL completed batch exceeds the queue byte limit");
		if (queue_.size() >= kMaxQueuedBatches || bytes_ + bytes > limit_)
			return false;
		queue_.push_back({batch, bytes});
		bytes_ += bytes;
		peak_bytes_ = std::max(peak_bytes_, bytes_);
		peak_batches_ = std::max(peak_batches_, queue_.size());
		ready_.notify_one();
		return true;
	}
	void
	WaitForSpace(int64_t bytes)
	{
		std::unique_lock<std::mutex> lock(mutex_);
		space_.wait_for(lock, std::chrono::milliseconds(10), [this, bytes] {
			return (queue_.size() < kMaxQueuedBatches && bytes_ + bytes <= limit_) ||
				finished_;
		});
	}
	void
	Stats(int64_t *queued, int64_t *peak, size_t *batches, size_t *peak_batches)
	{
		std::lock_guard<std::mutex> lock(mutex_);
		*queued = bytes_;
		*peak = peak_bytes_;
		*batches = queue_.size();
		*peak_batches = peak_batches_;
	}
	void
	Finish()
	{
		std::lock_guard<std::mutex> lock(mutex_);
		finished_ = true;
		ready_.notify_all();
		space_.notify_all();
	}
  private:
	/* Byte credit alone cannot bound metadata for empty or very small batches. */
	static constexpr size_t kMaxQueuedBatches = 64;
	std::shared_ptr<arrow::Schema> schema_;
	int64_t limit_, bytes_ = 0, peak_bytes_ = 0;
	size_t peak_batches_ = 0;
	struct QueuedBatch
	{
		std::shared_ptr<arrow::RecordBatch> batch;
		int64_t bytes;
	};
	std::deque<QueuedBatch> queue_;
	std::mutex mutex_;
	std::condition_variable ready_;
	std::condition_variable space_;
	bool finished_ = false;
};

struct Column
{
	AFWriterKind kind;
	int32_t precision, scale;
	std::shared_ptr<arrow::DataType> type;
	std::unique_ptr<arrow::ArrayBuilder> builder;
};

std::shared_ptr<arrow::DataType>
ArrowType(const AFWriterColumn &column)
{
	switch (column.kind)
	{
	case AF_WRITER_BOOL:
		return arrow::boolean();
	case AF_WRITER_INT2:
		return arrow::int16();
	case AF_WRITER_INT4:
		return arrow::int32();
	case AF_WRITER_INT8:
	case AF_WRITER_MONEY:
		return arrow::int64();
	case AF_WRITER_FLOAT4:
		return arrow::float32();
	case AF_WRITER_FLOAT8:
		return arrow::float64();
	case AF_WRITER_NUMERIC:
		return arrow::decimal128(column.precision, column.scale);
	case AF_WRITER_STRING:
	case AF_WRITER_TEXT_EXCHANGE:
		return arrow::utf8();
	case AF_WRITER_BYTEA:
		return arrow::binary();
	case AF_WRITER_UUID:
		return arrow::fixed_size_binary(16);
	case AF_WRITER_INTERVAL:
		return arrow::month_day_nano_interval();
	case AF_WRITER_TIME:
		return arrow::time64(arrow::TimeUnit::MICRO);
	case AF_WRITER_INET:
	case AF_WRITER_CIDR:
		return arrow::fixed_size_binary(18);
	case AF_WRITER_MACADDR:
		return arrow::fixed_size_binary(6);
	case AF_WRITER_ENUM:
		return arrow::dictionary(arrow::int32(), arrow::utf8());
	case AF_WRITER_DATE:
		return arrow::date32();
	case AF_WRITER_TIMESTAMP:
		return arrow::timestamp(arrow::TimeUnit::MICRO);
	case AF_WRITER_TIMESTAMPTZ:
		return arrow::timestamp(arrow::TimeUnit::MICRO, "UTC");
	}
	throw std::runtime_error("unsupported Flight SQL writer column kind");
}

struct Writer
{
	/* The allocator outlives every Arrow buffer and builder using it. */
	std::shared_ptr<FlightSqlMemoryPool> pool;
	std::vector<Column> columns;
	std::shared_ptr<arrow::Schema> schema;
	std::shared_ptr<arrow::Buffer> serialized_schema;
	std::shared_ptr<FlightSqlReadCancellation> cancellation =
		std::make_shared<FlightSqlReadCancellation>();
	std::shared_ptr<arrow::flight::FlightClient> client;
	std::shared_ptr<BatchReader> reader;
	std::shared_ptr<arrow::RecordBatch> pending;
	arrow::flight::FlightCallOptions call_options;
	std::thread thread;
	std::atomic<bool> done{false};
	std::mutex completion_mutex;
	std::condition_variable completion;
	arrow::Status status;
	/* Construct before starting the worker; moving it during OOM cannot allocate. */
	arrow::Status exception_status = arrow::Status::UnknownError(
		"Flight SQL ingest failed while handling a runtime exception");
	std::string table, schema_name, catalog, transaction, endpoint, worker_id;
	int segment_index = -1;
	bool tls = false, auth_enabled = false, mpp_planned = false;
	int64_t batches = 0, queue_wait_nanos = 0;
	std::optional<std::chrono::steady_clock::time_point> queue_wait_started;
	std::unordered_map<std::string, std::string> ingest_options;
	int batch_rows = AF_DEFAULT_BATCH_ROWS;
	int64_t batch_limit = AF_DEFAULT_MAX_BATCH_BYTES;
	int64_t rows = 0, bytes = 0, total_rows = 0, ingested_rows = -1;
	int64_t batch_overhead_bytes = 0;
	int64_t pending_bytes = 0;
	bool finishing = false, finish_sent = false, verify_rows = true;

	explicit Writer(int64_t memory_budget)
		: pool(std::make_shared<FlightSqlMemoryPool>(memory_budget))
	{
	}

	~Writer()
	{
		/* A real transport cancellation handle also covers the initial DoPut. */
		if (cancellation)
			cancellation->Cancel();
		if (reader)
			/* Cancellation stops transport; EOF wakes a worker waiting for input. */
			reader->Finish();
		if (thread.joinable())
			thread.join();
		client.reset();
		cancellation->WaitForPendingWrites();
	}
	void
	Init(const AFWriterColumn *input, int count)
	{
		std::vector<std::shared_ptr<arrow::Field>> fields;
		for (int i = 0; i < count; ++i)
		{
			Column col{input[i].kind, input[i].precision, input[i].scale,
					   ArrowType(input[i]), nullptr};
			ResetBuilder(col);
			fields.push_back(arrow::field(input[i].name, col.type));
			if (col.kind == AF_WRITER_STRING || col.kind == AF_WRITER_BYTEA ||
				col.kind == AF_WRITER_TEXT_EXCHANGE || col.kind == AF_WRITER_ENUM)
				batch_overhead_bytes += sizeof(int32_t);
			columns.push_back(std::move(col));
		}
		schema = arrow::schema(fields);
		bytes = batch_overhead_bytes;
	}
	void
	ResetBuilder(Column &column)
	{
		if (column.kind == AF_WRITER_ENUM)
			column.builder =
				std::make_unique<arrow::Dictionary32Builder<arrow::StringType>>(
					arrow::utf8(), pool.get());
		else
			column.builder = Value(arrow::MakeBuilder(column.type, pool.get()));
	}
	void
	Connect(const AFWriterOptions &options)
	{
		table = Text(options.table_name);
		schema_name = Text(options.schema_name);
		catalog = Text(options.catalog_name);
		if (options.transaction_id_len > 0)
			transaction.assign(options.transaction_id, options.transaction_id_len);
		batch_rows = options.batch_rows;
		batch_limit = options.max_batch_bytes > 0 ? options.max_batch_bytes
												  : AF_DEFAULT_MAX_BATCH_BYTES;
		verify_rows = options.verify_ingested_rows;
		segment_index = options.segment_index;
		tls = options.connection.tls;
		if (table.empty())
			throw std::runtime_error("Flight SQL ingest table name is empty");
		if (options.route)
		{
			const auto &route = *options.route;
			mpp_planned = true;
			worker_id = Text(route.worker_id);
			ingest_options = {
				{AF_FLIGHT_SQL_MPP_OPTION_VERSION,
				 std::to_string(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION)},
				{AF_FLIGHT_SQL_MPP_OPTION_PLAN_ID, Text(route.plan_id)},
				{AF_FLIGHT_SQL_MPP_OPTION_ROUTE_TOKEN, Text(route.route_token)},
				{AF_FLIGHT_SQL_MPP_OPTION_SEGMENT_INDEX,
				 std::to_string(route.segment_index)},
				{AF_FLIGHT_SQL_MPP_OPTION_SEGMENT_COUNT,
				 std::to_string(route.segment_count)},
				{AF_FLIGHT_SQL_MPP_OPTION_CLIENT_OPERATION_ID,
				 Text(route.client_operation_id)},
				{AF_FLIGHT_SQL_MPP_OPTION_SCHEMA_FINGERPRINT,
				 Text(route.schema_fingerprint)}};
		}
		arrow::flight::FlightClientOptions client_options =
			arrow::flight::FlightClientOptions::Defaults();
		client_options.generic_options.emplace_back(
			"grpc.max_receive_message_length",
			static_cast<int>(std::min<int64_t>(batch_limit + 65536, 64 * 1024 * 1024)));
		const auto &security = options.security;
		bool ca = !Text(security.tls_ca_file).empty(),
			 cert = !Text(security.tls_client_cert_file).empty();
		bool key = !Text(security.tls_client_key_file).empty(),
			 auth = !Text(security.auth_token_file).empty();
		if (!options.connection.tls && (ca || cert || key || auth))
			throw std::runtime_error("Flight SQL TLS/auth options require tls=true");
		if (cert != key)
			throw std::runtime_error(
				"tls_client_cert_file and tls_client_key_file must be set together");
		if (ca)
			client_options.tls_root_certs =
				ReadFile(security.tls_ca_file, "tls_ca_file");
		if (cert)
		{
			client_options.cert_chain =
				ReadFile(security.tls_client_cert_file, "tls_client_cert_file");
			client_options.private_key =
				ReadFile(security.tls_client_key_file, "tls_client_key_file");
		}
		auth_enabled = auth;
		if (auth)
			call_options.headers.push_back(
				{"authorization", "Bearer " + ReadToken(security.auth_token_file)});
		if (options.timeout_ms > 0)
			call_options.timeout =
				arrow::flight::TimeoutDuration(options.timeout_ms / 1000.0);
		call_options.read_options.memory_pool = pool.get();
		call_options.write_options.memory_pool = pool.get();
		auto location =
			Value(options.connection.tls
					  ? arrow::flight::Location::ForGrpcTls(options.connection.host,
															options.connection.port)
					  : arrow::flight::Location::ForGrpcTcp(options.connection.host,
															options.connection.port));
		endpoint = location.ToString();
		/* Leave room for the in-flight batch and builder reallocation peaks. */
		reader = std::make_shared<BatchReader>(schema, batch_limit);
		/* Channel construction also starts gRPC workers: mask before either. */
		sigset_t signals, previous;
		sigfillset(&signals);
		if (pthread_sigmask(SIG_BLOCK, &signals, &previous) != 0)
			throw std::runtime_error(
				"could not block signals for Flight SQL ingest worker");
		try
		{
			client = Value(FlightSqlConnectReadClient(
				location, client_options, cancellation, pool));
			thread = std::thread([this] { Ingest(); });
		}
		catch (...)
		{
			pthread_sigmask(SIG_SETMASK, &previous, nullptr);
			throw;
		}
		pthread_sigmask(SIG_SETMASK, &previous, nullptr);
	}
	void
	Ingest() noexcept
	{
		try
		{
			arrow::flight::sql::FlightSqlClient sql(client);
			arrow::flight::sql::TableDefinitionOptions definition{
				arrow::flight::sql::TableDefinitionOptionsTableNotExistOption::kFail,
				arrow::flight::sql::TableDefinitionOptionsTableExistsOption::kAppend};
			auto result = sql.ExecuteIngest(
				call_options, reader, definition, table,
				schema_name.empty() ? std::nullopt
									: std::optional<std::string>(schema_name),
				catalog.empty() ? std::nullopt : std::optional<std::string>(catalog),
				false,
				transaction.empty() ? arrow::flight::sql::no_transaction()
									: arrow::flight::sql::Transaction(transaction),
				ingest_options);
			if (result.ok())
				ingested_rows = std::move(result).ValueOrDie();
			else
				status = result.status();
		}
		catch (const std::bad_alloc &)
		{
			status = std::move(exception_status);
		}
		catch (const std::exception &ex)
		{
			try
			{
				status = arrow::Status::UnknownError(ex.what());
			}
			catch (...)
			{
				status = std::move(exception_status);
			}
		}
		catch (...)
		{
			status = std::move(exception_status);
		}
		{
			std::lock_guard<std::mutex> lock(completion_mutex);
			done.store(true, std::memory_order_release);
		}
		completion.notify_one();
		/* Publish status first, then wake a producer waiting for queue space. */
		reader->Finish();
	}
	void
	Flush()
	{
		if (!rows)
			return;
		std::vector<std::shared_ptr<arrow::Array>> arrays;
		for (auto &column : columns)
			arrays.push_back(Value(column.builder->Finish()));
		pending = arrow::RecordBatch::Make(schema, rows, arrays);
		Check(pending->ValidateFull());
		pending_bytes = arrow::util::TotalBufferSize(*pending);
		if (pending_bytes > batch_limit)
			throw std::runtime_error(
				"Flight SQL completed batch exceeds max_batch_bytes");
		rows = 0;
		bytes = batch_overhead_bytes;
		/* Dictionary builders otherwise retain every label across batches. */
		for (auto &column : columns)
			ResetBuilder(column);
	}
	int
	Poll()
	{
		if (done.load(std::memory_order_acquire))
		{
			Check(status);
			if (!finishing)
				throw std::runtime_error(
					"Flight SQL server completed ingest before input was finished");
		}
		if (pending)
		{
			if (!reader->TryPush(pending, pending_bytes))
			{
				if (!queue_wait_started)
					queue_wait_started = std::chrono::steady_clock::now();
				return 1;
			}
			if (queue_wait_started)
			{
				queue_wait_nanos +=
					std::chrono::duration_cast<std::chrono::nanoseconds>(
						std::chrono::steady_clock::now() - *queue_wait_started)
						.count();
				queue_wait_started.reset();
			}
			++batches;
			pending.reset();
		}
		if (!finishing)
			return 0;
		if (!finish_sent)
		{
			reader->Finish();
			finish_sent = true;
		}
		if (!done.load(std::memory_order_acquire))
			return 1;
		if (thread.joinable())
			thread.join();
		Check(status);
		if (verify_rows && ingested_rows >= 0 && ingested_rows != total_rows)
			throw std::runtime_error(
				"Flight SQL server reported " + std::to_string(ingested_rows) +
				" ingested rows, sent " + std::to_string(total_rows));
		return 0;
	}
	int
	Wait()
	{
		int result = Poll();
		if (result == 0)
			return 0;
		if (pending)
			reader->WaitForSpace(pending_bytes);
		else
		{
			std::unique_lock<std::mutex> lock(completion_mutex);
			completion.wait_for(lock, std::chrono::milliseconds(10), [this] {
				return done.load(std::memory_order_acquire);
			});
		}
		return Poll();
	}
	void
	AppendValue(Column &col, const AFWriterValue &value)
	{
		if (value.isnull)
		{
			Check(col.builder->AppendNull());
			return;
		}
		const char *text = reinterpret_cast<const char *>(value.data);
		switch (col.kind)
		{
		case AF_WRITER_BOOL:
			AppendScalar<arrow::BooleanBuilder>(col.builder.get(), value.integer != 0);
			break;
		case AF_WRITER_INT2:
			AppendScalar<arrow::Int16Builder>(col.builder.get(), value.integer);
			break;
		case AF_WRITER_INT4:
			AppendScalar<arrow::Int32Builder>(col.builder.get(), value.integer);
			break;
		case AF_WRITER_INT8:
		case AF_WRITER_MONEY:
			AppendScalar<arrow::Int64Builder>(col.builder.get(), value.integer);
			break;
		case AF_WRITER_FLOAT4:
			AppendScalar<arrow::FloatBuilder>(col.builder.get(), value.floating);
			break;
		case AF_WRITER_FLOAT8:
			AppendScalar<arrow::DoubleBuilder>(col.builder.get(), value.floating);
			break;
		case AF_WRITER_NUMERIC:
		{
			arrow::Decimal128 parsed;
			int32_t precision, scale;
			Check(arrow::Decimal128::FromString(std::string(text, value.length),
												&parsed, &precision, &scale));
			/* The input Datum's scale need not match its declared typmod. */
			auto exact = Value(parsed.Rescale(scale, col.scale));
			if (!exact.FitsInPrecision(col.precision))
				throw std::runtime_error(
					"numeric value exceeds Arrow decimal precision");
			Check(static_cast<arrow::Decimal128Builder *>(col.builder.get())
					  ->Append(exact));
			break;
		}
		case AF_WRITER_STRING:
		case AF_WRITER_TEXT_EXCHANGE:
			Check(static_cast<arrow::StringBuilder *>(col.builder.get())
					  ->Append(text, value.length));
			break;
		case AF_WRITER_BYTEA:
			Check(static_cast<arrow::BinaryBuilder *>(col.builder.get())
					  ->Append(value.data, value.length));
			break;
		case AF_WRITER_UUID:
		case AF_WRITER_INET:
		case AF_WRITER_CIDR:
		case AF_WRITER_MACADDR:
			Check(static_cast<arrow::FixedSizeBinaryBuilder *>(col.builder.get())
					  ->Append(value.data));
			break;
		case AF_WRITER_INTERVAL:
			Check(static_cast<arrow::MonthDayNanoIntervalBuilder *>(col.builder.get())
					  ->Append({value.months, value.days, value.integer}));
			break;
		case AF_WRITER_TIME:
			if (value.integer < 0 || value.integer >= INT64_C(86400000000))
				throw std::runtime_error(
					"time value is outside Arrow's [00:00:00, 24:00:00) range");
			AppendScalar<arrow::Time64Builder>(col.builder.get(), value.integer);
			break;
		case AF_WRITER_ENUM:
			Check(static_cast<arrow::Dictionary32Builder<arrow::StringType> *>(
					  col.builder.get())
					  ->Append(text, value.length));
			break;
		case AF_WRITER_DATE:
			AppendScalar<arrow::Date32Builder>(col.builder.get(), value.integer);
			break;
		case AF_WRITER_TIMESTAMP:
		case AF_WRITER_TIMESTAMPTZ:
			AppendScalar<arrow::TimestampBuilder>(col.builder.get(), value.integer);
			break;
		}
	}
};

int
Failure(AFWriterError *error, const char *message) noexcept
{
	if (error)
		std::snprintf(error->message, sizeof(error->message), "%s", message);
	return -1;
}
#define AF_WRITER_CATCH(error)                                                         \
	catch (const std::exception &ex)                                                   \
	{                                                                                  \
		return Failure(error, ex.what());                                              \
	}                                                                                  \
	catch (...)                                                                        \
	{                                                                                  \
		return Failure(error, "unknown Flight SQL ingest exception");                  \
	}
} /* namespace */

int
af_writer_runtime_open(const AFWriterColumn *columns, int ncolumns,
					   const AFWriterOptions *options, void **out,
					   AFWriterError *error) noexcept
{
	*out = nullptr;
	try
	{
		auto state = std::make_unique<Writer>(
			options ? options->memory_budget
					: static_cast<int64_t>(AF_DEFAULT_MAX_BATCH_BYTES) * 6);
		state->Init(columns, ncolumns);
		if (options && options->table_name)
			state->Connect(*options);
		*out = state.release();
		return 0;
	}
	AF_WRITER_CATCH(error)
}
int
af_writer_runtime_schema(void *opaque, const unsigned char **data, int *length,
						 AFWriterError *error) noexcept
{
	try
	{
		auto *state = static_cast<Writer *>(opaque);
		state->serialized_schema =
			Value(arrow::ipc::SerializeSchema(*state->schema, state->pool.get()));
		if (state->serialized_schema->size() <= 0 ||
			state->serialized_schema->size() > INT32_MAX)
			throw std::runtime_error(
				"serialized Flight SQL ingest schema has invalid size");
		*data = state->serialized_schema->data();
		*length = static_cast<int>(state->serialized_schema->size());
		return 0;
	}
	AF_WRITER_CATCH(error)
}
int
af_writer_runtime_append(void *opaque, const AFWriterValue *values,
						 int64_t row_bytes, AFWriterError *error) noexcept
{
	try
	{
		auto *state = static_cast<Writer *>(opaque);
		if (state->pending || state->finishing)
			throw std::runtime_error("Flight SQL writer is not ready for a row");
		if (state->done.load(std::memory_order_acquire))
		{
			Check(state->status);
			throw std::runtime_error("Flight SQL server completed ingest before input was finished");
		}
		if (row_bytes < 0 || row_bytes > state->batch_limit - state->batch_overhead_bytes)
			throw std::runtime_error("Flight SQL row exceeds max_batch_bytes");
		if (state->rows && state->bytes + row_bytes > state->batch_limit)
		{
			state->Flush();
			if (state->Poll() != 0)
				return AF_WRITER_RETRY_ROW;
		}
		const AFWriterValue *value = values;
		for (auto &column : state->columns)
			state->AppendValue(column, *value++);
		state->bytes += row_bytes;
		++state->rows;
		++state->total_rows;
		if (state->rows >= state->batch_rows || state->bytes >= state->batch_limit)
		{
			state->Flush();
			return state->Poll();
		}
		return 0;
	}
	AF_WRITER_CATCH(error)
}
int
af_writer_runtime_poll(void *opaque, AFWriterError *error) noexcept
{
	try
	{
		return static_cast<Writer *>(opaque)->Poll();
	}
	AF_WRITER_CATCH(error)
}
int
af_writer_runtime_wait(void *opaque, AFWriterError *error) noexcept
{
	try
	{
		return static_cast<Writer *>(opaque)->Wait();
	}
	AF_WRITER_CATCH(error)
}
int
af_writer_runtime_finish(void *opaque, AFWriterError *error) noexcept
{
	try
	{
		auto *state = static_cast<Writer *>(opaque);
		if (!state->finishing)
		{
			state->Flush();
			state->finishing = true;
		}
		return state->Poll();
	}
	AF_WRITER_CATCH(error)
}
void
af_writer_runtime_context(void *opaque, char *buffer, size_t length) noexcept
{
	if (!buffer || !length)
		return;
	buffer[0] = '\0';
	try
	{
		auto *state = static_cast<Writer *>(opaque);
		if (!state)
			return;
		int64_t queued = 0, peak = 0;
		size_t queued_batches = 0, peak_batches = 0;
		if (state->reader)
			state->reader->Stats(&queued, &peak, &queued_batches, &peak_batches);
		std::snprintf(
			buffer, length,
			" (endpoint=%s table=%s schema=%s catalog=%s transactional=%s routing=%s "
			"worker=%s segment=%d tls=%s auth=%s batches=%lld rows=%lld "
			"queue_bytes=%lld queue_peak_bytes=%lld queue_batches=%zu "
			"queue_peak_batches=%zu queue_wait_nanos=%lld)",
			state->endpoint.c_str(), state->table.c_str(), state->schema_name.c_str(),
			state->catalog.c_str(), state->transaction.empty() ? "false" : "true",
			state->mpp_planned ? "planned" : "origin",
			state->worker_id.empty() ? "origin" : state->worker_id.c_str(),
			state->segment_index, state->tls ? "true" : "false",
			state->auth_enabled ? "true" : "false",
			static_cast<long long>(state->batches),
			static_cast<long long>(state->total_rows), static_cast<long long>(queued),
			static_cast<long long>(peak), queued_batches, peak_batches,
			static_cast<long long>(state->queue_wait_nanos));
	}
	catch (...)
	{
		buffer[0] = '\0';
	}
}
void
af_writer_runtime_abort(void *opaque) noexcept
{
	delete static_cast<Writer *>(opaque);
}
#endif /* USE_ARROW_FLIGHT */
