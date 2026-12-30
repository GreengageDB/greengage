/* Exercise production reader ownership and capability parsing without PostgreSQL. */
#include "../src/flightsql_reader.cpp"
#include <arrow/api.h>
#include <arrow/flight/sql/server.h>
#include <algorithm>
#include <atomic>
#include <iostream>

static void Require(bool condition, const char *message)
{
	if (!condition)
		throw std::runtime_error(message);
}

/* Two individually valid batches: the second has an invalid SQL-info value type. */
class ChainedInfoStream : public arrow::flight::FlightDataStream
{
public:
	std::vector<std::unique_ptr<arrow::flight::FlightDataStream>> streams;
	std::shared_ptr<arrow::Schema> schema() override { return streams.front()->schema(); }
	arrow::Result<arrow::flight::FlightPayload> GetSchemaPayload() override
	{
		return streams.front()->GetSchemaPayload();
	}
	arrow::Result<arrow::flight::FlightPayload> Next() override
	{
		while (index < streams.size())
		{
			ARROW_ASSIGN_OR_RAISE(auto payload, streams[index]->Next());
			if (payload.ipc_message.metadata || payload.app_metadata)
				return payload;
			++index;
		}
		return arrow::flight::FlightPayload{};
	}
	arrow::Status Close() override
	{
		for (auto &stream : streams)
			ARROW_RETURN_NOT_OK(stream->Close());
		return arrow::Status::OK();
	}
private:
	size_t index = 0;
};

class ReaderTestServer : public arrow::flight::sql::FlightSqlServerBase
{
public:
	std::atomic<int> cancellations{0};
	std::atomic<bool> stall_cancel{false};
	ReaderTestServer()
	{
		using namespace arrow::flight::sql;
		RegisterSqlInfo(SqlInfoOptions::FLIGHT_SQL_SERVER_NAME, std::string("reader-test"));
		RegisterSqlInfo(SqlInfoOptions::FLIGHT_SQL_SERVER_VERSION, std::string("1"));
		RegisterSqlInfo(SqlInfoOptions::FLIGHT_SQL_SERVER_TRANSACTION, int32_t(0));
		RegisterSqlInfo(SqlInfoOptions::FLIGHT_SQL_SERVER_CANCEL, true);
		RegisterSqlInfo(SqlInfoOptions::FLIGHT_SQL_SERVER_BULK_INGESTION, true);
		RegisterSqlInfo(SqlInfoOptions::SQL_TRANSACTIONS_SUPPORTED, int32_t(1));
	}
	arrow::Result<std::unique_ptr<arrow::flight::FlightInfo>> GetFlightInfoStatement(
		const arrow::flight::ServerCallContext &,
		const arrow::flight::sql::StatementQuery &command,
		const arrow::flight::FlightDescriptor &descriptor) override
	{
		const std::string handle = command.query == "oversized" ? std::string(4096, 'x') : "rows";
		ARROW_ASSIGN_OR_RAISE(auto ticket, arrow::flight::sql::CreateStatementQueryTicket(handle));
		auto schema = arrow::schema({arrow::field("value", arrow::int32())});
		std::vector<arrow::flight::FlightEndpoint> endpoints = {
			{arrow::flight::Ticket{ticket}, {}, std::nullopt, ""}};
		ARROW_ASSIGN_OR_RAISE(auto info, arrow::flight::FlightInfo::Make(
			*schema, descriptor, endpoints, 1, -1, false));
		return std::make_unique<arrow::flight::FlightInfo>(std::move(info));
	}
	arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> DoGetStatement(
		const arrow::flight::ServerCallContext &,
		const arrow::flight::sql::StatementQueryTicket &) override
	{
		arrow::Int32Builder builder;
		ARROW_RETURN_NOT_OK(builder.Append(42));
		ARROW_ASSIGN_OR_RAISE(auto values, builder.Finish());
		auto batch = arrow::RecordBatch::Make(
			arrow::schema({arrow::field("value", arrow::int32())}), 1, {values});
		ARROW_ASSIGN_OR_RAISE(auto reader, arrow::RecordBatchReader::Make({batch}));
		return std::make_unique<arrow::flight::RecordBatchStream>(reader);
	}
	arrow::Result<arrow::flight::CancelFlightInfoResult> CancelFlightInfo(
		const arrow::flight::ServerCallContext &context,
		const arrow::flight::CancelFlightInfoRequest &) override
	{
		++cancellations;
		while (stall_cancel.load() && !context.is_cancelled())
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		return arrow::flight::CancelFlightInfoResult(arrow::flight::CancelStatus::kCancelled);
	}
	arrow::Result<std::unique_ptr<arrow::flight::FlightDataStream>> DoGetSqlInfo(
		const arrow::flight::ServerCallContext &context,
		const arrow::flight::sql::GetSqlInfo &command) override
	{
		using namespace arrow::flight::sql;
		const int bulk = SqlInfoOptions::FLIGHT_SQL_SERVER_BULK_INGESTION;
		if (command.info.size() == 1)
			return arrow::Status::NotImplemented("optional capabilities unavailable");
		if (std::find(command.info.begin(), command.info.end(), bulk) != command.info.end())
		{
			auto stream = std::make_unique<ChainedInfoStream>();
			for (int id : {bulk, int(SqlInfoOptions::SQL_TRANSACTIONS_SUPPORTED)})
			{
				ARROW_ASSIGN_OR_RAISE(auto part, FlightSqlServerBase::DoGetSqlInfo(
					context, GetSqlInfo{{id}}));
				stream->streams.push_back(std::move(part));
			}
			return stream;
		}
		return FlightSqlServerBase::DoGetSqlInfo(context, command);
	}
};

static AFReaderOptions Options(const ReaderTestServer &server)
{
	AFReaderOptions options{};
	std::strcpy(options.connection.host, "127.0.0.1");
	options.connection.port = server.port();
	options.timeout_ms = 1000;
	options.read_timeout_ms = 1000;
	options.max_batch_bytes = AF_DEFAULT_MAX_BATCH_BYTES;
	options.max_endpoints = AF_FLIGHT_SQL_DEFAULT_MAX_ENDPOINTS;
	options.memory_budget = 2 * AF_DEFAULT_MAX_BATCH_BYTES;
	options.segment_index = 0;
	options.segment_count = 1;
	return options;
}

static void TestQueryOwnership(ReaderTestServer &server)
{
	auto options = Options(server);
	AFReaderString output{};
	AFReaderError error{};
	const int before = server.cancellations.load();
	Require(!af_reader_execute(&options, "oversized", 1, 1024, &output, &error),
		"oversized encoded discovery unexpectedly succeeded");
	Require(std::strstr(error.message, "max_plan_bytes") != nullptr,
		"encoded plan rejection lost its original error");
	Require(server.cancellations.load() == before + 1,
		"rejected Execute result was not cancelled");
	Require(af_reader_execute(&options, "rows", 1, 65536, &output, &error), error.message);
	void *reader = nullptr;
	ArrowSchema *schema = nullptr;
	ArrowArray *array = nullptr;
	uint64_t generation;
	Require(af_reader_open(&options, output.data, &reader, &schema, &generation, &error), error.message);
	Require(af_reader_next(reader, &array, &schema, &generation, &error), error.message);
	Require(array && array->length == 1, "reader lost its row");
	af_reader_close(reader);
	Require(server.cancellations.load() == before + 1,
		"QE stream close cancelled the whole statement");
	/* Simulate a successful C++ result whose PostgreSQL handoff failed. */
	af_reader_discard_query(&options, output.data, 1000);
	Require(server.cancellations.load() == before + 2, "unaccepted handoff was not cancelled");
	server.stall_cancel.store(true);
	const auto start = std::chrono::steady_clock::now();
	af_reader_discard_query(&options, output.data, 30);
	Require(std::chrono::steady_clock::now() - start < std::chrono::seconds(1),
		"discard did not respect its caller's remaining cleanup budget");
	server.stall_cancel.store(false);
	af_reader_string_free(&output);
}

static void TestAtomicCapabilities(ReaderTestServer &server)
{
	using namespace arrow::flight::sql;
	auto options = Options(server);
	Reader state(options);
	state.Origin();
	FlightSqlCapabilitiesData candidate;
	bool failed = false;
	try
	{
		FetchInfo(state, {SqlInfoOptions::FLIGHT_SQL_SERVER_BULK_INGESTION,
			SqlInfoOptions::SQL_TRANSACTIONS_SUPPORTED}, &candidate);
	}
	catch (const std::exception &)
	{
		failed = true;
	}
	Require(failed, "malformed SQL-info batch was accepted");
	Require(candidate.bulk_ingestion == AF_FLIGHT_SQL_CAPABILITY_UNKNOWN,
		"failed multi-batch discovery published a partial capability");
	ArrowFlightSqlCapabilities result{};
	AFReaderError error{};
	Require(af_reader_capabilities(&options, &result, &error), error.message);
	Require(result.bulk_ingestion == AF_FLIGHT_SQL_CAPABILITY_UNKNOWN,
		"legacy fallback retained a positive capability from a failed request");
	af_reader_capabilities_free(&result);
}

int main()
{
	try
	{
		ReaderTestServer server;
		auto location = arrow::flight::Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
		Require(server.Init(arrow::flight::FlightServerOptions(location)).ok(), "start reader test server");
		TestQueryOwnership(server);
		TestAtomicCapabilities(server);
		Require(server.Shutdown().ok(), "stop reader test server");
		std::cout << "PASS reader Execute compensation, QE isolation, cleanup deadline and atomic capabilities\n";
		return 0;
	}
	catch (const std::exception &error)
	{
		std::cerr << error.what() << '\n';
		return 1;
	}
}
