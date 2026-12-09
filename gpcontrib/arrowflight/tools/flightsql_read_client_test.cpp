/* Standalone tests of the production read transport, without a PG backend. */

#include "../src/flightsql_read_client.cpp"
#include "flightsql_memory_pool.h"
#include "flightsql_security.h"
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_dict.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

static void
Require(bool condition, const char *message)
{
	if (!condition)
		throw std::runtime_error(message);
}

static std::string
Field(int number, const std::string& value)
{
	std::string result;
	google::protobuf::io::StringOutputStream output(&result);
	{
		google::protobuf::io::CodedOutputStream encoded(&output);

		encoded.WriteTag((number << 3) | 2);
		encoded.WriteVarint32(value.size());
		encoded.WriteRaw(value.data(), value.size());
	}
	return result;
}

static void
TestCredentialFiles()
{
	char directory[] = "/tmp/flightsql-credentials-XXXXXX";
	Require(mkdtemp(directory) != nullptr, "create credential test directory");
	struct Directory
	{
		const char *path;
		~Directory()
		{
			std::error_code ignored;
			std::filesystem::remove_all(path, ignored);
		}
	} cleanup{directory};
	const std::string path = std::string(directory) + "/token";
	const std::string link = std::string(directory) + "/link";
	const std::string fifo = std::string(directory) + "/fifo";
	auto write = [](const std::string& name, const std::string& value)
	{
		std::ofstream file(name, std::ios::binary);
		file << value;
		Require(file.good(), "write credential fixture");
	};
	auto reject = [](const std::string& name, size_t limit, const char *expected)
	{
		try
		{
			(void) FlightSqlReadFileBounded(name, "test token", limit);
		}
		catch (const std::exception& ex)
		{
			Require(std::string(ex.what()).find(expected) != std::string::npos,
				"unexpected credential read failure");
			return;
		}
		throw std::runtime_error("invalid credential file accepted");
	};
	write(path, "original");
	FlightSqlCheckTokenBytes("printable-ASCII_123.~+/=");
	for (const std::string& invalid : {std::string("\xc3\xa9"), std::string("\x7f"),
		std::string("\x80"), std::string("\n")})
	{
		bool rejected = false;
		try { FlightSqlCheckTokenBytes(invalid); }
		catch (const std::exception&) { rejected = true; }
		Require(rejected, "invalid gRPC authorization metadata accepted");
	}
	Require(FlightSqlReadFileBounded(path, "test token", 8) == "original",
		"regular credential file changed");
	Require(symlink(path.c_str(), link.c_str()) == 0, "create credential symlink");
	Require(FlightSqlReadFileBounded(link, "test token", 8) == "original",
		"symlink to a regular credential file rejected");
	write(path + ".new", "rotated");
	Require(rename((path + ".new").c_str(), path.c_str()) == 0, "rotate credential file");
	Require(FlightSqlReadFileBounded(link, "test token", 8) == "rotated",
		"credential rotation used stale contents");
	write(path, std::string(9, 'x'));
	reject(path, 8, "too large");
	reject(directory, 8, "regular file");
	reject("/dev/zero", 8, "regular file");
	Require(mkfifo(fifo.c_str(), 0600) == 0, "create credential FIFO");
	const auto started = std::chrono::steady_clock::now();
	reject(fifo, 8, "regular file");
	Require(std::chrono::steady_clock::now() - started < std::chrono::seconds(1),
		"credential FIFO open blocked without a writer");
}

static void
TestEndpointPreflight()
{
	const std::string endpoint = Field(3, "");
	auto check = [](const std::string& wire, int limit)
	{
		return CheckFlightInfoEndpoints(*arrow::Buffer::FromString(wire), limit);
	};
	Require(check(endpoint + endpoint, 2).ok(), "valid endpoint boundary rejected");
	Require(!check(endpoint + endpoint, 1).ok(), "endpoint limit not enforced");
	Require(check(Field(99, endpoint + endpoint), 1).ok(), "nested unknown field counted as endpoints");
	Require(!check(std::string("\x1a\xff", 2), 1).ok(), "malformed endpoint field accepted");
	std::string many;
	for (int i = 0; i < 50000; ++i)
		many += endpoint;
	Require(!check(many, 10000).ok(), "tiny wire endpoints bypassed preflight limit");
	Require(check(many, 50000).ok(), "larger configured endpoint limit ignored");
}

class ReadTestServer : public FlightServerBase
{
public:
	std::shared_ptr<arrow::RecordBatch> batch;
	int batches = 2;
	int put_delay_ms = 0;
	std::atomic<bool> stalled{false};
	std::atomic<bool> stall_actions{false};
	std::atomic<int64_t> written_rows{0};
	std::atomic<int> endpoint_count{1};
	std::atomic<int> action_description_bytes{0};

	Status Stall(const ServerCallContext& context)
	{
		stalled = true;
		while (!context.is_cancelled())
			std::this_thread::sleep_for(std::chrono::milliseconds(2));
		return Status::Cancelled("cancelled stalled test RPC");
	}

	Status DoPut(const ServerCallContext& context,
				 std::unique_ptr<FlightMessageReader> reader,
				 std::unique_ptr<FlightMetadataWriter> writer) override
	{
		if (reader->descriptor().cmd == "stall")
			return Stall(context);
		int64_t count = 0;

		for (;;)
		{
			ARROW_ASSIGN_OR_RAISE(auto chunk, reader->Next());
			if (!chunk.data)
				break;
			if (put_delay_ms)
				std::this_thread::sleep_for(std::chrono::milliseconds(put_delay_ms));
			if (!chunk.data->Equals(*batch))
				return Status::Invalid("DoPut round trip mismatch");
			count += chunk.data->num_rows();
		}
		written_rows = count;
		return writer->WriteMetadata(*arrow::Buffer::FromString("written"));
	}

	Status DoAction(const ServerCallContext& context, const Action& action,
					std::unique_ptr<ResultStream> *results) override
	{
		if (action.type == "stall")
			return Stall(context);
		if (action.type == "error")
			return Status::Invalid("action test error");
		*results = std::make_unique<SimpleResultStream>(
			std::vector<Result>{{arrow::Buffer::FromString("action result")}});
		return Status::OK();
	}

	Status ListActions(const ServerCallContext& context,
					   std::vector<ActionType> *actions) override
	{
		if (stall_actions)
			return Stall(context);
		if (const int bytes = action_description_bytes.load())
		{
			actions->clear();
			for (int i = 0; i < 8; ++i)
				actions->push_back({"test" + std::to_string(i), std::string(bytes, 'x')});
			return Status::OK();
		}
		*actions = {{"test", "test action"}};
		return Status::OK();
	}

	Status GetFlightInfo(const ServerCallContext& context, const FlightDescriptor& descriptor,
						 std::unique_ptr<FlightInfo> *out) override
	{
		if (descriptor.cmd == "stall")
			return Stall(context);
		if (descriptor.cmd == "error")
			return Status::Invalid("discovery test error");
		ARROW_ASSIGN_OR_RAISE(auto info,
			FlightInfo::Make(*batch->schema(), descriptor,
				std::vector<FlightEndpoint>(endpoint_count.load(),
					FlightEndpoint{Ticket{"test"}, {}, std::nullopt, ""}),
				batch->num_rows() * batches, -1));
		*out = std::make_unique<FlightInfo>(std::move(info));
		return Status::OK();
	}

	Status DoGet(const ServerCallContext&, const Ticket& ticket,
				 std::unique_ptr<FlightDataStream> *out) override
	{
		if (ticket.ticket == "error")
			return Status::Invalid("stream test error");
		ARROW_ASSIGN_OR_RAISE(auto reader,
			arrow::RecordBatchReader::Make(
				std::vector<std::shared_ptr<arrow::RecordBatch>>(batches, batch), batch->schema()));
		*out = std::make_unique<RecordBatchStream>(reader);
		return Status::OK();
	}
};

static void
TestStream()
{
	auto pool = std::make_shared<FlightSqlMemoryPool>(64 * 1024 * 1024);
	ReadTestServer server;
	arrow::StringBuilder strings(pool.get());
	arrow::StringDictionaryBuilder dictionary(pool.get());
	std::string large(4096, 'x');

	for (int row = 0; row < 1000; row++)
	{
		Require((row % 3 ? strings.Append(large) : strings.AppendNull()).ok(), "append string");
		Require((row % 3 ? dictionary.Append("label") : dictionary.AppendNull()).ok(), "append dictionary");
	}
	auto text = strings.Finish().ValueOrDie();
	auto labels = dictionary.Finish().ValueOrDie();
	auto schema = arrow::schema({arrow::field("text", text->type()),
		arrow::field("labels", labels->type())});

	server.batch = arrow::RecordBatch::Make(schema, 1000, {text, labels});
	auto location = Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
	Require(server.Init(FlightServerOptions(location)).ok(), "start test server");
	location = Location::ForGrpcTcp("127.0.0.1", server.port()).ValueOrDie();
	auto client_cancellation = std::make_shared<FlightSqlReadCancellation>();
	auto client = FlightSqlConnectReadClient(location, FlightClientOptions::Defaults(),
		client_cancellation, pool).ValueOrDie();
	FlightCallOptions options;

	options.timeout = TimeoutDuration(5);
	auto info = client->GetFlightInfo(options, FlightDescriptor::Command("test"));
	Require(info.ok(), "discover test stream");
	auto error = client->GetFlightInfo(options, FlightDescriptor::Command("error"));
	Require(error.status().IsInvalid(), "lost Arrow discovery status trailers");
	for (int attempt = 0; attempt < 3; attempt++)
	{
		auto reader = client->DoGet(options, Ticket{"test"}).ValueOrDie();

		Require(reader->GetSchema().ValueOrDie()->Equals(*schema), "wrong stream schema");
		for (int index = 0; index < 2; index++)
		{
			auto chunk = reader->Next().ValueOrDie();

			Require(chunk.data && chunk.data->Equals(*server.batch), "dictionary/null/large stream mismatch");
		}
		Require(!reader->Next().ValueOrDie().data, "unexpected trailing batch");
	}
	auto stream_error = client->DoGet(options, Ticket{"error"});
	Require(stream_error.status().IsInvalid(), "lost Arrow stream status trailers");
	{
		auto stream = client->DoPut(options, FlightDescriptor::Command("write"), schema).ValueOrDie();

		Require(stream.writer->WriteRecordBatch(*server.batch).ok(), "write dictionary batch");
		Require(stream.writer->WriteRecordBatch(*server.batch).ok(), "write second dictionary batch");
		Require(stream.writer->DoneWriting().ok(), "finish writing");
		std::shared_ptr<arrow::Buffer> metadata;

		Require(stream.reader->ReadMetadata(&metadata).ok(), "read write acknowledgment");
		Require(metadata && metadata->ToString() == "written", "wrong acknowledgment");
		Require(stream.writer->Close().ok(), "finish write RPC");
		Require(server.written_rows == 2000, "wrong DoPut row count");
	}
	{
		auto actions = client->ListActions(options).ValueOrDie();

		Require(actions.size() == 1 && actions[0].type == "test", "list actions mismatch");
		auto results = client->DoAction(options, Action{"test", nullptr}).ValueOrDie();
		auto result = results->Next().ValueOrDie();

		Require(result && result->body->ToString() == "action result", "action result mismatch");
		Require(!results->Next().ValueOrDie(), "unexpected action result");
	}
	{
		auto results = client->DoAction(options, Action{"error", nullptr}).ValueOrDie();

		Require(results->Next().status().IsInvalid(), "lost Arrow action status trailers");
	}
	for (bool unwind : {false, true})
	{
		server.stalled = false;
		std::chrono::steady_clock::time_point cleanup_started;
		auto scoped_action = [&]
		{
			FlightCallOptions no_deadline;
			auto results = client->DoAction(no_deadline, Action{"stall", nullptr}).ValueOrDie();

			for (int wait = 0; wait < 1000 && !server.stalled; ++wait)
				std::this_thread::sleep_for(std::chrono::milliseconds(1));
			Require(server.stalled, "destructor test action did not enter server");
			cleanup_started = std::chrono::steady_clock::now();
			if (unwind)
				throw std::bad_alloc();
		};
		try { scoped_action(); }
		catch (const std::bad_alloc&) {}
		Require(std::chrono::steady_clock::now() - cleanup_started < std::chrono::seconds(2),
			"stalled action destructor did not cancel promptly");
	}
	Require(client->Close().ok(), "close test client");
	client_cancellation->WaitForPendingWrites();
	{
		auto limits = FlightClientOptions::Defaults();

		limits.generic_options.emplace_back("grpc.max_receive_message_length", 128 * 1024);
		auto small = FlightSqlConnectReadClient(location, limits,
			std::make_shared<FlightSqlReadCancellation>()).ValueOrDie();
		auto reader = small->DoGet(options, Ticket{"test"}).ValueOrDie();

		Require(!reader->Next().ok(), "oversized server message accepted");
		reader.reset();
		server.action_description_bytes = 32768;
		Require(!small->ListActions(options).ok(), "streamed actions exceeded aggregate receive budget");
		server.action_description_bytes = 0;
		Require(small->Close().ok(), "close size-limited client");
		limits.generic_options.clear();
		limits.generic_options.emplace_back("grpc.max_receive_message_length", -1);
		Require(!FlightSqlConnectReadClient(location, limits,
			std::make_shared<FlightSqlReadCancellation>()).ok(), "unbounded receive option accepted");
	}
	{
		server.endpoint_count = 2;
		auto options_limit = FlightClientOptions::Defaults();
		options_limit.generic_options.emplace_back("greengage.max_flight_endpoints", 1);
		auto limited = FlightSqlConnectReadClient(location, options_limit,
			std::make_shared<FlightSqlReadCancellation>()).ValueOrDie();
		auto result = limited->GetFlightInfo(options, FlightDescriptor::Command("test"));
		Require(!result.ok() && result.status().ToString().find("max_endpoints") != std::string::npos,
			"transport did not enforce the configured endpoint limit");
		Require(limited->Close().ok(), "close endpoint-limited client");
		options_limit.generic_options.clear();
		options_limit.generic_options.emplace_back("greengage.max_flight_endpoints", 50000);
		limited = FlightSqlConnectReadClient(location, options_limit,
			std::make_shared<FlightSqlReadCancellation>()).ValueOrDie();
		Require(limited->GetFlightInfo(options, FlightDescriptor::Command("test")).ok(),
			"larger configured endpoint limit rejected");
		Require(limited->Close().ok(), "close endpoint boundary client");
		server.endpoint_count = 1;
	}
	for (int operation = 0; operation < 4; operation++)
	{
		server.stalled = false;
		server.stall_actions = operation == 3;
		auto cancellation = std::make_shared<FlightSqlReadCancellation>();
		auto stalled_client = FlightSqlConnectReadClient(location,
			FlightClientOptions::Defaults(), cancellation, pool).ValueOrDie();
		Status status;
		std::thread worker([&]
		{
			FlightCallOptions no_deadline;

			if (operation == 0)
				status = stalled_client->GetFlightInfo(no_deadline,
					FlightDescriptor::Command("stall")).status();
			else if (operation == 1)
			{
				auto stream_result = stalled_client->DoPut(no_deadline,
					FlightDescriptor::Command("stall"), schema);
				if (!stream_result.ok())
				{
					status = stream_result.status();
					return;
				}
				auto stream = std::move(*stream_result);

				/* Fill flow control while the server does not consume rows. */
				for (int i = 0; i < 100; i++)
				{
					status = stream.writer->WriteRecordBatch(*server.batch);
					if (!status.ok())
						return;
				}
				status = stream.writer->Close();
			}
			else if (operation == 2)
			{
				auto results = stalled_client->DoAction(no_deadline, Action{"stall", nullptr});

				status = results.ok() ? (*results)->Next().status() : results.status();
			}
			else
				status = stalled_client->ListActions(no_deadline).status();
		});
		for (int wait = 0; wait < 5000 && !server.stalled; wait++)
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		const bool entered = server.stalled.load();
		auto start = std::chrono::steady_clock::now();

		cancellation->Cancel();
		worker.join();
		Require(entered, "stalled RPC did not reach server");
		Require(!status.ok(), "cancelled RPC succeeded");
		Require(std::chrono::steady_clock::now() - start < std::chrono::seconds(2),
			"stalled RPC cancellation took more than two seconds");
		Require(stalled_client->Close().ok(), "close stalled client");
		stalled_client.reset();
		cancellation->WaitForPendingWrites();
	}
	server.stall_actions = false;
	auto cancelled = std::make_shared<FlightSqlReadCancellation>();

	cancelled->Cancel();
	client = FlightSqlConnectReadClient(location, FlightClientOptions::Defaults(),
		cancelled).ValueOrDie();
	Require(client->GetFlightInfo(options, FlightDescriptor::Command("test")).status().IsCancelled(),
			"pre-cancelled discovery started");
	Require(client->DoGet(options, Ticket{"test"}).status().IsCancelled(),
			"pre-cancelled stream started");
	Require(client->Close().ok(), "close cancelled client");
	Require(server.Shutdown().ok(), "stop test server");
}

static void
TestWriteCompletionBudget()
{
	constexpr int batch_bytes = 512 * 1024;
	const std::string value(8192, 'x');
	auto make_batch = [&](arrow::MemoryPool *pool)
	{
		arrow::BinaryBuilder builder(pool);

		for (int row = 0; row < 64; ++row)
			Require(builder.Append(value).ok(), "append completion-budget value");
		auto array = builder.Finish().ValueOrDie();

		return arrow::RecordBatch::Make(
			arrow::schema({arrow::field("bytes", arrow::binary())}), 64, {array});
	};
	ReadTestServer server;

	server.batch = make_batch(arrow::default_memory_pool());
	server.put_delay_ms = 2;
	auto location = Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
	Require(server.Init(FlightServerOptions(location)).ok(), "start slow writer server");
	location = Location::ForGrpcTcp("127.0.0.1", server.port()).ValueOrDie();
	auto pool = std::make_shared<FlightSqlMemoryPool>(4 * batch_bytes);
	auto cancellation = std::make_shared<FlightSqlReadCancellation>();
	auto client = FlightSqlConnectReadClient(location, FlightClientOptions::Defaults(),
		cancellation, pool).ValueOrDie();
	FlightCallOptions options;

	options.timeout = TimeoutDuration(20);
	options.read_options.memory_pool = pool.get();
	options.write_options.memory_pool = pool.get();
	auto stream = client->DoPut(options, FlightDescriptor::Command("write"),
		server.batch->schema()).ValueOrDie();
	const int64_t baseline_bytes = pool->bytes_allocated();

	for (int index = 0; index < 64; ++index)
	{
		auto batch = make_batch(pool.get());

		Require(stream.writer->WriteRecordBatch(*batch).ok(), "write budgeted batch");
		batch.reset();
		Require(pool->bytes_allocated() <= baseline_bytes,
			"completed write retained a previous batch in the bounded pool");
	}
	Require(stream.writer->DoneWriting().ok(), "finish budgeted writes");
	Require(stream.writer->Close().ok(), "close budgeted writes");
	Require(server.written_rows == 64 * 64, "lost budgeted write rows");
	stream.writer.reset();
	stream.reader.reset();
	Require(client->Close().ok(), "close budgeted client");
	client.reset();
	cancellation->WaitForPendingWrites();
	Require(pool->bytes_allocated() == 0, "completed writer retained Arrow memory");
	Require(server.Shutdown().ok(), "stop slow writer server");
}

static void
TestNearLimitBatches(int max_batch)
{
	ReadTestServer server;
	std::vector<std::shared_ptr<arrow::Array>> arrays;
	std::vector<std::shared_ptr<arrow::Field>> fields;

	for (int column = 0; column < 4; ++column)
	{
		arrow::BinaryBuilder builder;
		std::string value(max_batch / 128 - 64, 'a' + column);

		for (int row = 0; row < 32; ++row)
			Require((column == 0 && row == 0 ? builder.AppendNull() :
				builder.Append(value)).ok(), "append large binary value");
		arrays.push_back(builder.Finish().ValueOrDie());
		fields.push_back(arrow::field("bytes" + std::to_string(column), arrow::binary()));
	}
	auto schema = arrow::schema(fields);

	server.batch = arrow::RecordBatch::Make(schema, 32, arrays);
	server.batches = std::max(8, 256 * 1024 * 1024 / max_batch);
	auto location = Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
	Require(server.Init(FlightServerOptions(location)).ok(), "start near-limit server");
	location = Location::ForGrpcTcp("127.0.0.1", server.port()).ValueOrDie();
	auto client_options = FlightClientOptions::Defaults();
	client_options.generic_options.emplace_back("grpc.max_receive_message_length", max_batch + 65536);
	auto client = FlightSqlConnectReadClient(location, client_options,
		std::make_shared<FlightSqlReadCancellation>()).ValueOrDie();
	FlightCallOptions options;
	options.timeout = TimeoutDuration(20);
	options.read_options.ensure_alignment = arrow::ipc::Alignment::kDataTypeSpecificAlignment;
	Require(client->GetFlightInfo(options, FlightDescriptor::Command("test")).ok(),
		"discover near-limit stream");
	auto reader = client->DoGet(options, Ticket{"test"}).ValueOrDie();
	for (int index = 0; index < server.batches; ++index)
	{
		auto chunk_result = reader->Next();
		if (!chunk_result.ok())
			throw std::runtime_error("near-limit batch " + std::to_string(index) +
				" (limit " + std::to_string(max_batch) + "): " + chunk_result.status().ToString());
		auto chunk = std::move(*chunk_result);
		Require(chunk.data && chunk.data->Equals(*server.batch), "near-limit batch mismatch");
		/* A consumer doing local decoding/join work must not exhaust the channel. */
		if (index % 16 == 0)
			std::this_thread::sleep_for(std::chrono::milliseconds(3));
	}
	Require(!reader->Next().ValueOrDie().data, "unexpected near-limit batch");
	reader.reset();
	Require(client->Close().ok(), "close near-limit client");
	Require(server.Shutdown().ok(), "stop near-limit server");
}

static void
TestWriteSliceOwnership()
{
	auto pool = std::make_shared<FlightSqlMemoryPool>(1024 * 1024);
	auto cancellation = std::make_shared<FlightSqlReadCancellation>();
	std::weak_ptr<FlightSqlMemoryPool> pool_alive = pool;
	auto allocated = arrow::AllocateBuffer(131075, pool.get()).ValueOrDie();
	std::memset(allocated->mutable_data(), 'z', allocated->size());
	std::shared_ptr<arrow::Buffer> buffer = std::move(allocated);
	const uint8_t *original = buffer->data();
	FlightPayload payload;

	payload.ipc_message.type = arrow::ipc::MessageType::RECORD_BATCH;
	payload.ipc_message.metadata = arrow::Buffer::FromString("header");
	payload.ipc_message.body_length = 131080;
	payload.ipc_message.body_buffers = {buffer};
	auto bytes = WriteFlightData(payload, pool, cancellation).ValueOrDie();
	std::vector<grpc::Slice> slices;

	Require(bytes.Dump(&slices).ok(), "dump outgoing slices");
	Require(slices.size() == 3 && slices[1].begin() == original,
		"outgoing body was copied");
	payload = {};
	buffer.reset();
	pool.reset();
	Require(!pool_alive.expired(), "pool was freed while gRPC retained its buffer");
	bytes.Clear();
	Require(!pool_alive.expired(), "copied grpc::Slice lost buffer ownership");
	Require(slices[1].begin()[131074] == 'z', "retained write buffer was corrupted");
	std::atomic<bool> waiting{false}, drained{false};
	std::thread waiter([&]
	{
		waiting.store(true);
		cancellation->WaitForPendingWrites();
		drained.store(true);
	});
	while (!waiting.load())
		std::this_thread::yield();
	const bool released_early = drained.load();
	std::thread releaser([owned = std::move(slices)]() mutable { owned.clear(); });

	releaser.join();
	waiter.join();
	Require(!released_early, "write budget drained while gRPC still held its buffer");
	Require(drained.load(), "write budget did not drain after asynchronous slice release");
	Require(pool_alive.expired(), "completed write kept its pool alive");
}

int
main()
{
	try
	{
		TestCredentialFiles();
		TestEndpointPreflight();
		TestStream();
		TestWriteCompletionBudget();
		for (int max_batch : {65536, 4 * 1024 * 1024, 16 * 1024 * 1024, 64 * 1024 * 1024})
			TestNearLimitBatches(max_batch);
		TestWriteSliceOwnership();
		{
			FlightSqlMemoryPool pool(1024);
			uint8_t *data = nullptr;

			Require(pool.Allocate(600, &data).ok(), "bounded allocation failed");
			Require(!pool.Reallocate(600, 700, &data).ok(), "reallocation peak exceeded budget");
			Require(pool.bytes_allocated() == 600, "failed realloc changed accounting");
			std::memset(data, 42, 600);
			Require(pool.Reallocate(600, 300, &data).ok(), "bounded shrink failed");
			Require(pool.bytes_allocated() == 300 && pool.max_memory() == 900,
				"shrink changed conservative peak accounting");
			Require(data[299] == 42, "reallocation lost buffer contents");
			Require(pool.Reallocate(300, 700, &data).ok(), "bounded growth failed");
			Require(pool.bytes_allocated() == 700 && pool.max_memory() == 1000,
				"growth changed conservative peak accounting");
			Require(data[299] == 42, "growth lost buffer contents");
			pool.Free(data, 700);
			Require(pool.bytes_allocated() == 0, "bounded allocation leaked");
			Require(!pool.Allocate(1025, &data).ok(), "oversized allocation accepted");
		}
		const std::string body(256 * 1024, 'x');
		const std::string encoded = Field(2, "header") + Field(77, "unknown") +
			Field(3, "application") + Field(1000, body);
		for (size_t split : {size_t(0), size_t(1), size_t(3), size_t(13),
							encoded.size() / 2, encoded.size() - 1})
		{
			grpc::Slice slices[] = {grpc::Slice(encoded.data(), split),
				grpc::Slice(encoded.data() + split, encoded.size() - split)};
			grpc::ByteBuffer bytes(slices + (split == 0 ? 1 : 0), split == 0 ? 1 : 2);
			transport::FlightData data;

			Require(ReadFlightData(&bytes, &data).ok(), "FlightData decoding failed");
			Require(data.metadata->ToString() == "header", "wrong header");
			Require(data.app_metadata->ToString() == "application", "wrong application metadata");
			Require(data.body->ToString() == body, "wrong body");
			if (split == 0)
				Require(data.body->data() == slices[1].begin() + encoded.size() - body.size(),
						"single-slice body was copied");
			bytes.Clear();
			Require(data.body->ToString() == body, "body lifetime depends on ByteBuffer");
		}
		for (const auto& value : {std::string(), Field(2, "schema"), Field(3, "metadata")})
		{
			grpc::Slice slice(value);
			grpc::ByteBuffer bytes(&slice, 1);
			transport::FlightData data;

			Require(ReadFlightData(&bytes, &data).ok(), "empty body rejected");
			Require(data.body != nullptr && data.body->size() == 0, "missing default body");
		}
		for (const auto& value : {std::string("\x12\xff", 2),
				std::string("\x12\x05x", 3), std::string("\x00", 1),
				std::string("\x0f", 1), std::string("\x12\xff\xff\xff\xff\x0f", 6)})
		{
			grpc::Slice slice(value);
			grpc::ByteBuffer bytes(&slice, 1);
			transport::FlightData data;

			Require(!ReadFlightData(&bytes, &data).ok(), "malformed FlightData accepted");
		}
		for (int i = 0; i < 1000; i++)
		{
			auto cancellation = std::make_shared<FlightSqlReadCancellation>();
			std::atomic<int> calls{0};
			if (i % 2 == 0)
				cancellation->Cancel();
			auto registration = std::make_unique<FlightSqlReadCancellation::Registration>(
				cancellation, [&] { ++calls; });
			Require(i % 2 != 0 || calls == 1, "pre-registration cancellation lost");
			std::thread cancelling([&] { cancellation->Cancel(); });

			registration.reset();
			cancelling.join();
			const int detached_calls = calls;
			cancellation->Cancel();
			Require(calls == detached_calls, "detached callback invoked");
		}
		std::cout << "PASS: read/write/control RPCs, zero-copy write ownership, bounded messages and memory, stalled RPC cancellation, buffers, malformed messages, cancellation lifetime (1000 races)\n";
		return 0;
	}
	catch (const std::exception& ex)
	{
		std::cerr << ex.what() << '\n';
		return 1;
	}
}
