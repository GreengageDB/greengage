/* Exercise the public writer ABI against a real Flight SQL server. */
#include "flightsql_writer_abi.h"
#include "flightsql_security.h"
#include <unistd.h>
#include <arrow/api.h>
#include <arrow/flight/sql/server.h>
#include <arrow/util/align_util.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/decimal.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <mutex>
#include <pthread.h>
#include <signal.h>
#include <stdexcept>
#include <thread>
#include <vector>

static void Require(bool value, const char *message)
{
	if (!value)
		throw std::runtime_error(message);
}

class WriterTestServer : public arrow::flight::sql::FlightSqlServerBase
{
public:
	std::mutex mutex;
	std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
	std::atomic<bool> stalled{false};

	arrow::Result<int64_t> DoPutCommandStatementIngest(
		const arrow::flight::ServerCallContext& context,
		const arrow::flight::sql::StatementIngest& command,
		arrow::flight::FlightMessageReader *reader) override
	{
		int64_t rows = 0;

		if (command.table == "stall_start")
			return Stall(context);
		for (;;)
		{
			if (command.table == "wide_batches")
				std::this_thread::sleep_for(std::chrono::milliseconds(20));
			ARROW_ASSIGN_OR_RAISE(auto chunk, reader->Next());
			if (!chunk.data && !chunk.app_metadata)
				break;
			if (!chunk.data)
				continue;
			/* Flight may return unaligned IPC buffers; typed test accessors require alignment. */
			ARROW_ASSIGN_OR_RAISE(chunk.data, arrow::util::EnsureAlignment(
				chunk.data, arrow::util::kValueAlignment, arrow::default_memory_pool()));
			ARROW_RETURN_NOT_OK(chunk.data->ValidateFull());
			rows += chunk.data->num_rows();
			if (command.table == "slow_batches")
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			std::lock_guard<std::mutex> lock(mutex);
			batches.push_back(chunk.data);
		}
		if (command.table == "stall_finish")
			return Stall(context);
		return rows;
	}

private:
	arrow::Status Stall(const arrow::flight::ServerCallContext& context)
	{
		stalled.store(true);
		while (!context.is_cancelled())
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		return arrow::Status::Cancelled("test ingest cancelled");
	}
};

static int Wait(void *writer, int status, AFWriterError *error)
{
	const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);

	while (status > 0)
	{
		Require(std::chrono::steady_clock::now() < end, "writer wait timed out");
		status = af_writer_runtime_wait(writer, error);
	}
	return status;
}

struct WriterGuard
{
	void *state = nullptr;
	~WriterGuard() { af_writer_runtime_abort(state); }
};

static void *Open(WriterGuard& guard, const AFWriterColumn *columns, int count,
	WriterTestServer& server, const char *table, AFWriterError *error,
	int batch_rows = 2, int max_batch_bytes = 4 * 1024 * 1024)
{
	AFWriterOptions options{};

	std::strcpy(options.connection.host, "127.0.0.1");
	options.connection.port = server.port();
	options.table_name = table;
	options.batch_rows = batch_rows;
	options.max_batch_bytes = max_batch_bytes;
	options.memory_budget = static_cast<int64_t>(max_batch_bytes) * 6;
	options.timeout_ms = -1;
	options.verify_ingested_rows = true;
	Require(af_writer_runtime_open(columns, count, &options, &guard.state, error) == 0,
		error->message);
	return guard.state;
}

#ifdef __linux__
static std::map<std::string, uint64_t> TaskSignalMasks()
{
	std::map<std::string, uint64_t> result;
	for (const auto& task : std::filesystem::directory_iterator("/proc/self/task"))
	{
		std::ifstream status(task.path() / "status");
		std::string line;
		while (std::getline(status, line))
			if (line.compare(0, 7, "SigBlk:") == 0)
				result.emplace(task.path().filename().string(),
					std::strtoull(line.c_str() + 7, nullptr, 16));
	}
	return result;
}
#endif

static void TestWriterThreadSignalMasks()
{
#ifdef __linux__
	/* Run before the server initializes gRPC, so this writer creates its workers. */
	const auto before = TaskSignalMasks();
	sigset_t caller_before, caller_after;
	Require(pthread_sigmask(SIG_SETMASK, nullptr, &caller_before) == 0,
		"read caller signal mask");
	AFWriterOptions options{};
	AFWriterError error{};
	WriterGuard guard;
	std::strcpy(options.connection.host, "127.0.0.1");
	options.connection.port = 1;
	options.table_name = "signal_masks";
	options.batch_rows = 1;
	options.max_batch_bytes = 65536;
	options.memory_budget = 6 * 65536;
	options.timeout_ms = 5000;
	Require(af_writer_runtime_open(nullptr, 0, &options, &guard.state, &error) == 0,
		error.message);
	Require(pthread_sigmask(SIG_SETMASK, nullptr, &caller_after) == 0,
		"read restored caller signal mask");
	for (int signal = 1; signal < NSIG; ++signal)
		Require(sigismember(&caller_before, signal) == sigismember(&caller_after, signal),
			"writer changed the backend signal mask");
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	uint64_t backend_signals = 0;
	for (int signal : {SIGHUP, SIGINT, SIGTERM, SIGALRM, SIGUSR1, SIGUSR2})
		backend_signals |= UINT64_C(1) << (signal - 1);
	int workers = 0;
	for (const auto& [id, blocked] : TaskSignalMasks())
		if (before.find(id) == before.end())
		{
			Require((blocked & backend_signals) == backend_signals,
				"gRPC or ingest worker can receive PostgreSQL backend signals");
			++workers;
		}
	Require(workers > 0, "writer signal test did not observe any new worker");
#endif
}

static void TestExactDecimal(WriterTestServer& server)
{
	AFWriterColumn column{"amount", AF_WRITER_NUMERIC, 10, 2};
	AFWriterError error{};
	WriterGuard guard;
	auto writer = Open(guard, &column, 1, server, "values", &error);

	for (const char *text : {"1.2", "-0.01", "123.4500"})
	{
		AFWriterValue value{};
		value.data = reinterpret_cast<const unsigned char *>(text);
		value.length = std::strlen(text);
		Require(Wait(writer, af_writer_runtime_append(writer, &value, value.length + 17, &error), &error) == 0,
			error.message);
	}
	Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0,
		error.message);
	std::vector<std::string> actual;
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		for (const auto& batch : server.batches)
		{
			auto values = std::static_pointer_cast<arrow::Decimal128Array>(batch->column(0));
			for (int64_t row = 0; row < values->length(); ++row)
				actual.push_back(values->FormatValue(row));
		}
		server.batches.clear();
	}
	Require(actual == std::vector<std::string>{"1.20", "-0.01", "123.45"},
		"numeric scale changed during Flight SQL ingest");
}

static void TestRejectedValues(WriterTestServer& server)
{
	AFWriterError error{};
	AFWriterColumn decimal{"amount", AF_WRITER_NUMERIC, 10, 2};

	for (int attempt = 0; attempt < 16; ++attempt)
	{
		WriterGuard guard;
		auto writer = Open(guard, &decimal, 1, server, "values", &error);
		const char *text = attempt % 2 ? "1.234" : "123456789.00";
		AFWriterValue value{};
		value.data = reinterpret_cast<const unsigned char *>(text);
		value.length = std::strlen(text);
		Require(af_writer_runtime_append(writer, &value, value.length + 17, &error) == -1,
			"inexact/overflowing numeric accepted");
	}
	AFWriterColumn time{"clock", AF_WRITER_TIME, 0, 0};
	WriterGuard guard;
	auto writer = Open(guard, &time, 1, server, "values", &error);
	AFWriterValue value{};
	value.integer = INT64_C(86400000000);
	Require(af_writer_runtime_append(writer, &value, value.length + 17, &error) == -1,
		"Arrow-invalid 24:00 time accepted");
}

static void TestCancellation(WriterTestServer& server, const char *phase)
{
	AFWriterColumn column{"id", AF_WRITER_INT4, 0, 0};
	AFWriterError error{};
	WriterGuard guard;
	server.stalled.store(false);
	auto writer = Open(guard, &column, 1, server, phase, &error);
	AFWriterValue value{};
	value.integer = 1;
	Require(Wait(writer, af_writer_runtime_append(writer, &value, value.length + 17, &error), &error) == 0,
		error.message);
	int status = af_writer_runtime_finish(writer, &error);
	Require(status > 0, "stalled ingest finished unexpectedly");
	const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (!server.stalled.load())
	{
		Require(std::chrono::steady_clock::now() < end, "stalled server not reached");
		std::this_thread::sleep_for(std::chrono::milliseconds(5));
	}
	const auto start = std::chrono::steady_clock::now();
	af_writer_runtime_abort(guard.state);
	guard.state = nullptr;
	Require(std::chrono::steady_clock::now() - start < std::chrono::seconds(2),
		"no-deadline writer cancellation blocked");
}

static void TestPoolExhaustionCleanup(WriterTestServer& server)
{
	AFWriterColumn column{"text", AF_WRITER_STRING, 0, 0};
	std::string text(32768, 'x');
	AFWriterValue value{};
	value.data = reinterpret_cast<const unsigned char *>(text.data());
	value.length = text.size();

	/* Exercise admission OOM while a no-deadline DoPut is blocked remotely. */
	for (int attempt = 0; attempt < 16; ++attempt)
	{
		AFWriterOptions options{};
		AFWriterError error{};
		WriterGuard guard;
		std::strcpy(options.connection.host, "127.0.0.1");
		options.connection.port = server.port();
		options.table_name = "stall_start";
		options.batch_rows = 8192;
		options.max_batch_bytes = 65536;
		options.memory_budget = 4096;
		options.timeout_ms = -1;
		options.verify_ingested_rows = true;
		server.stalled.store(false);
		Require(af_writer_runtime_open(&column, 1, &options, &guard.state, &error) == 0,
			error.message);
		const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (!server.stalled.load())
		{
			Require(std::chrono::steady_clock::now() < end, "OOM cleanup server not reached");
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		Require(af_writer_runtime_append(guard.state, &value, value.length + 5, &error) == -1,
			"bounded-pool exhaustion did not return a writer error");
		Require(std::strstr(error.message, "memory budget") != nullptr,
			"bounded-pool exhaustion returned an unrelated error");
		const auto start = std::chrono::steady_clock::now();
		af_writer_runtime_abort(guard.state);
		guard.state = nullptr;
		Require(std::chrono::steady_clock::now() - start < std::chrono::seconds(2),
			"writer cancellation after pool exhaustion blocked");
	}
}

static void TestScalarCapacity(WriterTestServer& server)
{
	AFWriterColumn columns[] = {
		{"boolean", AF_WRITER_BOOL, 0, 0},
		{"int2", AF_WRITER_INT2, 0, 0},
		{"int4", AF_WRITER_INT4, 0, 0},
		{"int8", AF_WRITER_INT8, 0, 0},
		{"money", AF_WRITER_MONEY, 0, 0},
		{"float4", AF_WRITER_FLOAT4, 0, 0},
		{"float8", AF_WRITER_FLOAT8, 0, 0},
		{"time", AF_WRITER_TIME, 0, 0},
		{"date", AF_WRITER_DATE, 0, 0},
		{"timestamp", AF_WRITER_TIMESTAMP, 0, 0},
		{"timestamptz", AF_WRITER_TIMESTAMPTZ, 0, 0}};
	constexpr int ncolumns = sizeof(columns) / sizeof(columns[0]);
	constexpr int row_count = 2057;
	const double float_values[] = {
		std::numeric_limits<float>::lowest(), std::numeric_limits<float>::max(),
		0.0, -0.0, std::numeric_limits<float>::infinity(),
		-std::numeric_limits<float>::infinity(),
		std::numeric_limits<float>::quiet_NaN(), 1.25};
	const double double_values[] = {
		std::numeric_limits<double>::lowest(), std::numeric_limits<double>::max(),
		0.0, -0.0, std::numeric_limits<double>::infinity(),
		-std::numeric_limits<double>::infinity(),
		std::numeric_limits<double>::quiet_NaN(), std::numeric_limits<double>::denorm_min()};
	auto fill_values = [&](int row, AFWriterValue *values)
	{
		for (int col = 0; col < ncolumns; ++col)
			values[col].isnull = (row + col) % 5 == 0;
		values[0].integer = row % 2;
		values[1].integer = row % 3 == 0 ? INT16_MIN : row % 3 == 1 ? INT16_MAX : row;
		values[2].integer = row % 3 == 0 ? INT32_MIN : row % 3 == 1 ? INT32_MAX : -row;
		values[3].integer = row % 3 == 0 ? INT64_MIN : row % 3 == 1 ? INT64_MAX : row;
		values[4].integer = row % 3 == 0 ? INT64_MAX : row % 3 == 1 ? INT64_MIN : -row;
		values[5].floating = float_values[row % 8];
		values[6].floating = double_values[row % 8];
		values[7].integer = row % 3 == 0 ? 0 : row % 3 == 1 ? INT64_C(86399999999) : row;
		values[8].integer = row % 2 ? 20000 + row : -20000 - row;
		values[9].integer = -INT64_C(2208988800000000) + row;
		values[10].integer = INT64_C(253402300799999999) - row;
	};
	auto check_float = [](double actual, double expected)
	{
		Require((std::isnan(actual) && std::isnan(expected)) || actual == expected,
			"scalar floating value changed across capacity growth");
		if (expected == 0)
			Require(std::signbit(actual) == std::signbit(expected), "scalar signed zero changed");
	};

	/* Both limits cross a power-of-two allocation and several validity words. */
	for (int batch_rows : {257, 513})
	{
		AFWriterError error{};
		AFWriterValue values[ncolumns]{};
		WriterGuard guard;
		{
			std::lock_guard<std::mutex> lock(server.mutex);
			server.batches.clear();
		}
		auto writer = Open(guard, columns, ncolumns, server, "scalar_capacity", &error,
			batch_rows, 65536);
		for (int row = 0; row < row_count; ++row)
		{
			fill_values(row, values);
			for (;;)
			{
				/* Physical fixed slots plus a conservative validity byte each. */
				int status = af_writer_runtime_append(writer, values, 74, &error);
				if (status == AF_WRITER_RETRY_ROW)
				{
					Require(Wait(writer, 1, &error) == 0, error.message);
					continue;
				}
				Require(Wait(writer, status, &error) == 0, error.message);
				break;
			}
		}
		Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0,
			error.message);
		int row = 0;
		{
			std::lock_guard<std::mutex> lock(server.mutex);
			Require(server.batches.size() == static_cast<size_t>((row_count + batch_rows - 1) / batch_rows),
				"scalar batch flush count changed");
			for (const auto& batch : server.batches)
			{
				Require(batch->num_rows() == std::min(batch_rows, row_count - row),
					"scalar batch row count changed");
				for (int64_t i = 0; i < batch->num_rows(); ++i, ++row)
				{
					fill_values(row, values);
					for (int col = 0; col < ncolumns; ++col)
					{
						const auto& array = batch->column(col);
						Require(array->IsNull(i) == values[col].isnull,
							"scalar validity changed across capacity growth");
						if (values[col].isnull)
							continue;
						int64_t actual;
						switch (columns[col].kind)
						{
						case AF_WRITER_BOOL:
							actual = std::static_pointer_cast<arrow::BooleanArray>(array)->Value(i);
							break;
						case AF_WRITER_INT2:
							actual = std::static_pointer_cast<arrow::Int16Array>(array)->Value(i);
							break;
						case AF_WRITER_INT4:
							actual = std::static_pointer_cast<arrow::Int32Array>(array)->Value(i);
							break;
						case AF_WRITER_INT8:
						case AF_WRITER_MONEY:
							actual = std::static_pointer_cast<arrow::Int64Array>(array)->Value(i);
							break;
						case AF_WRITER_FLOAT4:
							check_float(std::static_pointer_cast<arrow::FloatArray>(array)->Value(i), values[col].floating);
							continue;
						case AF_WRITER_FLOAT8:
							check_float(std::static_pointer_cast<arrow::DoubleArray>(array)->Value(i), values[col].floating);
							continue;
						case AF_WRITER_TIME:
							actual = std::static_pointer_cast<arrow::Time64Array>(array)->Value(i);
							break;
						case AF_WRITER_DATE:
							actual = std::static_pointer_cast<arrow::Date32Array>(array)->Value(i);
							break;
						case AF_WRITER_TIMESTAMP:
						case AF_WRITER_TIMESTAMPTZ:
							actual = std::static_pointer_cast<arrow::TimestampArray>(array)->Value(i);
							break;
						default:
							throw std::runtime_error("unexpected scalar test column kind");
						}
						Require(actual == values[col].integer, "scalar integer/temporal value changed");
					}
				}
			}
			server.batches.clear();
		}
		Require(row == row_count, "scalar capacity growth lost or duplicated rows");
	}
}

static void TestBorrowedRowsAndBackpressure(WriterTestServer& server)
{
	AFWriterColumn columns[] = {
		{"text", AF_WRITER_STRING, 0, 0},
		{"bytes", AF_WRITER_BYTEA, 0, 0}};
	AFWriterError error;
	WriterGuard guard;
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		server.batches.clear();
	}
	auto writer = Open(guard, columns, 2, server, "slow_batches", &error,
		1000000, 65536);
	AFWriterValue values[2]{};
	int retries = 0;
	const int row_count = 4096;
	std::vector<std::string> expected_text, expected_bytes;
	for (int row = 0; row < row_count; ++row)
	{
		/* Reuse slots, alternating NULL and non-NULL with binary NUL and UTF-8. */
		std::string text = "Unicode: \xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd0\xb5\xd1\x82 " + std::to_string(row);
		text.resize(8192, 'x');
		std::string bytes(32, static_cast<char>(row % 256));
		values[0].isnull = row % 3 == 0;
		values[1].isnull = row % 3 == 1;
		if (!values[0].isnull)
		{
			values[0].data = reinterpret_cast<const unsigned char *>(text.data());
			values[0].length = text.size();
		}
		if (!values[1].isnull)
		{
			values[1].data = reinterpret_cast<const unsigned char *>(bytes.data());
			values[1].length = bytes.size();
		}
		int status;
		for (;;)
		{
			status = af_writer_runtime_append(writer, values,
				10 + (values[0].isnull ? 0 : text.size()) +
				(values[1].isnull ? 0 : bytes.size()), &error);
			if (status == AF_WRITER_RETRY_ROW)
			{
				++retries;
				Require(Wait(writer, 1, &error) == 0, error.message);
				continue;
			}
			Require(status >= 0, error.message);
			break;
		}
		expected_text.push_back(text);
		expected_bytes.push_back(bytes);
		/* Consumed rows cannot borrow caller storage, even while their batch waits. */
		std::fill(text.begin(), text.end(), '!');
		std::fill(bytes.begin(), bytes.end(), '\0');
		Require(Wait(writer, status, &error) == 0, error.message);
	}
	Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0,
		error.message);
	Require(retries > 0, "byte-limited append did not exercise queued-row retries");
	int row = 0;
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		for (const auto& batch : server.batches)
		{
			auto texts = std::static_pointer_cast<arrow::StringArray>(batch->column(0));
			auto bytes = std::static_pointer_cast<arrow::BinaryArray>(batch->column(1));
			for (int64_t i = 0; i < batch->num_rows(); ++i, ++row)
			{
				Require(texts->IsNull(i) == (row % 3 == 0), "reused text null flag changed");
				Require(bytes->IsNull(i) == (row % 3 == 1), "reused binary null flag changed");
				if (!texts->IsNull(i))
					Require(texts->GetView(i) == expected_text[row], "borrowed text changed during retry");
				if (!bytes->IsNull(i))
					Require(bytes->GetView(i) == expected_bytes[row], "borrowed binary changed during retry");
			}
		}
		server.batches.clear();
	}
	Require(row == row_count, "queued-row retry lost or duplicated a row");
}

static void TestWideBuilderPeaks(WriterTestServer& server, int batch_bytes)
{
	AFWriterColumn columns[] = {
		{"id", AF_WRITER_INT4, 0, 0},
		{"external", AF_WRITER_STRING, 0, 0},
		{"compressed", AF_WRITER_STRING, 0, 0},
		{"unicode", AF_WRITER_STRING, 0, 0},
		{"binary", AF_WRITER_BYTEA, 0, 0},
		{"scalar", AF_WRITER_INT8, 0, 0}};
	const bool small_batches = batch_bytes == 65536;
	const int row_count = small_batches ? 1536 : 384;
	/* The ninth small row grows one buffer, then Finish shrinks all four. */
	AFWriterError error{};
	AFWriterValue values[6]{};
	std::string storage[4];
	WriterGuard guard;
	auto fill_values = [small_batches](int row, AFWriterValue *values, std::string *storage)
	{
		storage[0].assign(small_batches ? 4090 : 65536, 'a' + row % 26);
		storage[1].assign(small_batches ? 1000 : 8192 * (12 + row % 3), 'A' + row % 26);
		storage[2] = "\xd0\xbf\xd1\x80\xd0\xb8\xd0\xb2\xd0\xb5\xd1\x82 " + std::to_string(row);
		storage[2].resize(small_batches ? 1000 : 8192 + (row % 17) * 256, 'u');
		storage[3].assign(small_batches ? 1000 : 16388, static_cast<char>(row % 256));
		storage[3][0] = '\0';
		values[0].isnull = false;
		values[0].integer = row;
		values[5].isnull = !small_batches && row % 5 == 4;
		values[5].integer = static_cast<int64_t>(row) * 1000000000;
		int64_t row_bytes = 34;
		for (int col = 1; col <= 4; ++col)
		{
			values[col].isnull = !small_batches && row % 5 == col - 1;
			values[col].data = reinterpret_cast<const unsigned char *>(storage[col - 1].data());
			values[col].length = storage[col - 1].size();
			row_bytes += values[col].isnull ? 1 : values[col].length + 9;
		}
		return row_bytes;
	};
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		server.batches.clear();
	}
	auto writer = Open(guard, columns, 6, server, "wide_batches", &error, 64, batch_bytes);
	for (int row = 0; row < row_count; ++row)
	{
		int64_t row_bytes = fill_values(row, values, storage);
		int status;
		for (;;)
		{
			status = af_writer_runtime_append(writer, values, row_bytes, &error);
			if (status != AF_WRITER_RETRY_ROW)
				break;
			Require(Wait(writer, 1, &error) == 0, error.message);
		}
		Require(status >= 0, error.message);
		for (auto& value : storage)
			std::fill(value.begin(), value.end(), '!');
		Require(Wait(writer, status, &error) == 0, error.message);
	}
	Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0,
		error.message);
	int row = 0;
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		Require(server.batches.size() > 2, "wide writer did not flush overlapping batches");
		for (const auto& batch : server.batches)
		{
			for (int64_t i = 0; i < batch->num_rows(); ++i, ++row)
			{
				fill_values(row, values, storage);
				Require(std::static_pointer_cast<arrow::Int32Array>(batch->column(0))->Value(i) == row,
					"wide writer row order changed");
				for (int col = 1; col <= 5; ++col)
				{
					const auto& array = batch->column(col);
					Require(array->IsNull(i) == values[col].isnull, "wide writer null flag changed");
					if (values[col].isnull)
						continue;
					if (col == 5)
						Require(std::static_pointer_cast<arrow::Int64Array>(array)->Value(i) == values[col].integer,
							"wide writer scalar value changed");
					else if (col == 4)
						Require(std::static_pointer_cast<arrow::BinaryArray>(array)->GetView(i) == storage[col - 1],
							"wide writer binary value changed");
					else
						Require(std::static_pointer_cast<arrow::StringArray>(array)->GetView(i) == storage[col - 1],
							"wide writer text value changed");
				}
			}
		}
		server.batches.clear();
	}
	Require(row == row_count, "wide writer lost or duplicated rows");
}

static void TestPhysicalBatchBudget(WriterTestServer& server)
{
	AFWriterColumn columns[] = {
		{"i0", AF_WRITER_INT8, 0, 0}, {"i1", AF_WRITER_INT8, 0, 0},
		{"i2", AF_WRITER_INT8, 0, 0}, {"i3", AF_WRITER_INT8, 0, 0},
		{"i4", AF_WRITER_INT8, 0, 0}, {"i5", AF_WRITER_INT8, 0, 0},
		{"i6", AF_WRITER_INT8, 0, 0}, {"i7", AF_WRITER_INT8, 0, 0},
		{"decimal", AF_WRITER_NUMERIC, 10, 2},
		{"text", AF_WRITER_STRING, 0, 0}, {"binary", AF_WRITER_BYTEA, 0, 0}};
	constexpr int row_count = 4097;
	for (bool all_null : {true, false})
	{
		WriterGuard guard;
		AFWriterError error{};
		AFWriterValue values[11]{};
		{
			std::lock_guard<std::mutex> lock(server.mutex);
			server.batches.clear();
		}
		auto writer = Open(guard, columns, 11, server, "physical_budget", &error, 8192, 65536);
		for (int row = 0; row < row_count; ++row)
		{
			std::string text = "row-\xd1\x8f-" + std::to_string(row);
			std::string binary(16, static_cast<char>(row % 256));
			binary[0] = '\0';
			for (int col = 0; col < 11; ++col)
				values[col].isnull = all_null || (row + col) % 3 == 0;
			for (int col = 0; col < 8; ++col)
				values[col].integer = static_cast<int64_t>(row) * 100 + col;
			values[8].data = reinterpret_cast<const unsigned char *>("1.2");
			values[8].length = 3;
			values[9].data = reinterpret_cast<const unsigned char *>(text.data());
			values[9].length = text.size();
			values[10].data = reinterpret_cast<const unsigned char *>(binary.data());
			values[10].length = binary.size();
			/* 8 int64 slots, Decimal128, two offsets and eleven validity bytes. */
			int64_t row_bytes = 99 + (values[9].isnull ? 0 : text.size()) +
				(values[10].isnull ? 0 : binary.size());
			for (;;)
			{
				int status = af_writer_runtime_append(writer, values, row_bytes, &error);
				if (status == AF_WRITER_RETRY_ROW)
				{
					Require(Wait(writer, 1, &error) == 0, error.message);
					continue;
				}
				Require(Wait(writer, status, &error) == 0, error.message);
				break;
			}
		}
		Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0,
			error.message);
		int row = 0;
		{
			std::lock_guard<std::mutex> lock(server.mutex);
			Require(server.batches.size() > 1, "physical byte limit did not split NULL/wide batches");
			for (const auto& batch : server.batches)
			{
				Require(arrow::util::TotalBufferSize(*batch) <= 65536,
					"physical batch exceeded max_batch_bytes");
				for (int64_t i = 0; i < batch->num_rows(); ++i, ++row)
				{
					for (int col = 0; col < 11; ++col)
					{
						const auto& array = batch->column(col);
						bool isnull = all_null || (row + col) % 3 == 0;
						Require(array->IsNull(i) == isnull, "physical budget changed validity");
						if (isnull)
							continue;
						if (col < 8)
							Require(std::static_pointer_cast<arrow::Int64Array>(array)->Value(i) ==
								static_cast<int64_t>(row) * 100 + col, "physical budget changed int64");
						else if (col == 8)
							Require(std::static_pointer_cast<arrow::Decimal128Array>(array)->FormatValue(i) == "1.20",
								"physical budget changed decimal");
						else if (col == 9)
							Require(std::static_pointer_cast<arrow::StringArray>(array)->GetView(i) ==
								"row-\xd1\x8f-" + std::to_string(row), "physical budget changed text");
						else
						{
							std::string binary(16, static_cast<char>(row % 256));
							binary[0] = '\0';
							Require(std::static_pointer_cast<arrow::BinaryArray>(array)->GetView(i) == binary,
								"physical budget changed binary");
						}
					}
				}
			}
			server.batches.clear();
		}
		Require(row == row_count, "physical budget lost or duplicated rows");
	}

	/* The trailing offset must fit too, before any builder is changed. */
	WriterGuard guard;
	AFWriterColumn column{"text", AF_WRITER_STRING, 0, 0};
	AFWriterError error{};
	auto writer = Open(guard, &column, 1, server, "physical_budget", &error, 8192, 65536);
	std::string oversized(65528, 'x');
	AFWriterValue value{};
	value.data = reinterpret_cast<const unsigned char *>(oversized.data());
	value.length = oversized.size();
	Require(af_writer_runtime_append(writer, &value, value.length + 5, &error) == -1,
		"row plus trailing offset exceeded batch budget without rejection");
	value.data = reinterpret_cast<const unsigned char *>("ok");
	value.length = 2;
	Require(Wait(writer, af_writer_runtime_append(writer, &value, 7, &error), &error) == 0,
		error.message);
	Require(Wait(writer, af_writer_runtime_finish(writer, &error), &error) == 0, error.message);
	{
		std::lock_guard<std::mutex> lock(server.mutex);
		Require(server.batches.size() == 1 && server.batches[0]->num_rows() == 1,
			"oversized row partially changed the builder");
		Require(std::static_pointer_cast<arrow::StringArray>(server.batches[0]->column(0))->GetView(0) == "ok",
			"valid row after pre-append rejection changed");
		server.batches.clear();
	}
}

static void TestQueueEntryLimit(WriterTestServer& server)
{
	for (int ncolumns : {0, 1})
	{
		WriterGuard guard;
		AFWriterError error{};
		AFWriterColumn column{"boolean", AF_WRITER_BOOL, 0, 0};
		AFWriterValue value{};
		server.stalled.store(false);
		auto writer = Open(guard, &column, ncolumns, server, "stall_start", &error, 1);
		const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
		while (!server.stalled.load())
		{
			Require(std::chrono::steady_clock::now() < end, "queue-limit server not reached");
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		int status = 0;
		for (int row = 0; row < 10000 && status == 0; ++row)
			status = af_writer_runtime_append(writer, &value, ncolumns ? 2 : 0, &error);
		Require(status == 1, "empty/tiny batches bypassed queue entry backpressure");
		char context[2048];
		af_writer_runtime_context(writer, context, sizeof(context));
		const char *peak = std::strstr(context, "queue_peak_batches=");
		Require(peak != nullptr && std::strtoul(peak + std::strlen("queue_peak_batches="), nullptr, 10) <= 64,
			"empty/tiny batch metadata exceeded queue entry cap");
	}
}

static void TestCredentialLimits()
{
	char path[] = "/tmp/flightsql-credential-XXXXXX";
	int fd = mkstemp(path);
	Require(fd >= 0, "create credential fixture");
	close(fd);
	struct Cleanup
	{
		const char *path;
		~Cleanup() { unlink(path); }
	} cleanup{path};
	{
		std::ofstream file(path, std::ios::binary);
		file << "token\r\n";
	}
	Require(FlightSqlReadFileBounded(path, "auth_token", kFlightSqlMaxTokenFileBytes) ==
		"token\r\n", "bounded credential read changed content");
	for (const char *token : {"\xc3\xa9", "token\ttoken", "\x7f"})
	{
		{
			std::ofstream file(path, std::ios::binary);
			file << token;
		}
		AFWriterOptions options{};
		AFWriterError error{};
		WriterGuard guard;
		std::strcpy(options.connection.host, "127.0.0.1");
		options.connection.port = 1;
		options.connection.tls = true;
		options.security.auth_token_file = path;
		options.table_name = "invalid_token";
		options.batch_rows = 1;
		options.max_batch_bytes = 65536;
		options.memory_budget = 6 * 65536;
		Require(af_writer_runtime_open(nullptr, 0, &options, &guard.state, &error) == -1,
			"invalid gRPC metadata token was accepted");
		Require(guard.state == nullptr && std::strstr(error.message, "control or non-ASCII") != nullptr,
			"invalid token did not fail before channel creation");
	}
	for (size_t limit : {kFlightSqlMaxTokenFileBytes, kFlightSqlMaxPemBytes})
	{
		{
			std::ofstream file(path, std::ios::binary);
			file << std::string(limit + 1, 'x');
		}
		bool rejected = false;
		try { (void) FlightSqlReadFileBounded(path, "credential", limit); }
		catch (const std::runtime_error& error)
		{
			rejected = std::string(error.what()).find("too large") != std::string::npos;
		}
		Require(rejected, "oversized credential file was accepted");
	}
}

int main()
{
	try
	{
		TestCredentialLimits();
		TestWriterThreadSignalMasks();
		WriterTestServer server;
		auto location = arrow::flight::Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
		Require(server.Init(arrow::flight::FlightServerOptions(location)).ok(), "start writer test server");
		TestExactDecimal(server);
		TestRejectedValues(server);
		TestScalarCapacity(server);
		TestBorrowedRowsAndBackpressure(server);
		TestWideBuilderPeaks(server, 4 * 1024 * 1024);
		TestWideBuilderPeaks(server, 65536);
		TestPhysicalBatchBudget(server);
		TestQueueEntryLimit(server);
		TestPoolExhaustionCleanup(server);
		TestCancellation(server, "stall_start");
		TestCancellation(server, "stall_finish");
		Require(server.Shutdown().ok(), "stop writer test server");
		std::cout << "PASS writer signal masks, exact decimals, rejected values, physical batch budgets, bounded queue entries, OOM cleanup and cancellation, scalar/wide growth, credential limits and borrowed-row backpressure\n";
		return 0;
	}
	catch (const std::exception& ex)
	{
		std::cerr << ex.what() << '\n';
		return 1;
	}
}
