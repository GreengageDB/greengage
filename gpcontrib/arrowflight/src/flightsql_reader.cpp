/* Flight runtime. This translation unit deliberately cannot call PostgreSQL. */
#include "flightsql_reader_runtime.h"

#include <cstdlib>
#include <cstring>
#include <cstdio>
#include <exception>
#include <new>
#include <string>

#ifdef USE_ARROW_FLIGHT
#include "flightsql_endpoint.h"
#include "flightsql_read_wait.h"
#include "flightsql_memory_pool.h"
#include "flightsql_security.h"
#include <arrow/c/bridge.h>
#include <arrow/flight/api.h>
#include <arrow/flight/sql/client.h>
#include <arrow/record_batch.h>
#include <arrow/scalar.h>
#include <arrow/table.h>
#include <arrow/util/byte_size.h>
#include <arrow/util/config.h>
#include <stdexcept>
#include <vector>

namespace
{
template <class T>
T
Value(arrow::Result<T> result, const char *operation)
{
	if (!result.ok())
		throw std::runtime_error(std::string(operation) + ": " + result.status().ToString());
	return std::move(result).ValueOrDie();
}
void
Check(const arrow::Status &status, const char *operation)
{
	if (!status.ok())
		throw std::runtime_error(std::string(operation) + ": " + status.ToString());
}
bool
Present(const char *s)
{
	return s != nullptr && *s != '\0';
}
const char base64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
std::string
Encode(const std::string &bytes)
{
	std::string result;
	result.reserve(((bytes.size() + 2) / 3) * 4);
	for (size_t i = 0; i < bytes.size(); i += 3)
	{
		unsigned value = static_cast<unsigned char>(bytes[i]) << 16;
		if (i + 1 < bytes.size())
			value |= static_cast<unsigned char>(bytes[i + 1]) << 8;
		if (i + 2 < bytes.size())
			value |= static_cast<unsigned char>(bytes[i + 2]);
		result.push_back(base64[value >> 18]);
		result.push_back(base64[(value >> 12) & 63]);
		result.push_back(i + 1 < bytes.size() ? base64[(value >> 6) & 63] : '=');
		result.push_back(i + 2 < bytes.size() ? base64[value & 63] : '=');
	}
	return result;
}
std::string
Decode(const char *encoded, size_t maximum, const char *label)
{
	if (!Present(encoded))
		throw std::runtime_error(std::string(label) + " is empty");
	size_t size = strnlen(encoded, maximum + 1);
	if (size > maximum || size % 4 != 0)
		throw std::runtime_error(std::string(label) +
								 " is not valid base64 or exceeds the size limit");
	std::string result;
	result.reserve(size / 4 * 3);
	for (size_t i = 0; i < size; i += 4)
	{
		unsigned value = 0;
		for (size_t j = 0; j < 4; ++j)
		{
			const char *digit =
				encoded[i + j] == '\0' ? nullptr : std::strchr(base64, encoded[i + j]);
			if (digit == nullptr && encoded[i + j] != '=')
				throw std::runtime_error(std::string(label) + " is not valid base64");
			value = (value << 6) | (digit == nullptr ? 0 : static_cast<unsigned>(digit - base64));
		}
		result.push_back(static_cast<char>(value >> 16));
		if (encoded[i + 2] != '=')
			result.push_back(static_cast<char>(value >> 8));
		if (encoded[i + 3] != '=')
			result.push_back(static_cast<char>(value));
	}
	if (Encode(result) != encoded)
		throw std::runtime_error(std::string(label) + " is not canonical base64");
	return result;
}
void
Output(const std::string &value, AFReaderString *output)
{
	char *data = static_cast<char *>(std::malloc(value.size() + 1));
	if (data == nullptr)
		throw std::bad_alloc();
	std::memcpy(data, value.data(), value.size());
	data[value.size()] = '\0';
	output->data = data;
	output->size = value.size();
}
class Reader
{
  public:
	explicit Reader(const AFReaderOptions &options)
		: options_(options), pool_(options.memory_budget)
	{
		location_ = Value(options.connection.tls
							  ? arrow::flight::Location::ForGrpcTls(options.connection.host,
																	options.connection.port)
							  : arrow::flight::Location::ForGrpcTcp(options.connection.host,
																	options.connection.port),
						  "create Flight SQL location");
		allowed_ = flightsql::ParseEndpointLocationAllowlist(
			Present(options.security.endpoint_location_allowlist)
				? options.security.endpoint_location_allowlist
				: "",
			options.connection.tls, AF_MAX_ENDPOINT_LOCATION_ALLOWLIST_BYTES);
		if (!options.connection.tls && (Present(options.security.tls_ca_file) ||
										Present(options.security.tls_client_cert_file) ||
										Present(options.security.tls_client_key_file) ||
										Present(options.security.auth_token_file)))
			throw std::runtime_error("Flight SQL TLS/auth options require tls=true");
		if (Present(options.security.tls_client_cert_file) !=
			Present(options.security.tls_client_key_file))
			throw std::runtime_error(
				"tls_client_cert_file and tls_client_key_file must be set together");
		/* Control requests always have a finite deadline, including abort cleanup. */
		call_.timeout = arrow::flight::TimeoutDuration(
			(options.timeout_ms > 0 ? options.timeout_ms : AF_DEFAULT_CONTROL_TIMEOUT_MS) / 1000.0);
		if (Present(options.security.auth_token_file))
		{
			std::string token = FlightSqlReadFileBounded(options.security.auth_token_file,
														 "auth_token", kFlightSqlMaxTokenFileBytes);
			while (!token.empty() && (token.back() == '\n' || token.back() == '\r'))
				token.pop_back();
			if (token.empty() || token.size() > AF_MAX_TOKEN_BYTES)
				throw std::runtime_error("invalid Flight SQL auth token length");
			FlightSqlCheckTokenBytes(token);
			call_.headers.emplace_back("authorization", "Bearer " + token);
		}
		call_.read_options.memory_pool = &pool_;
		/* gRPC protobuf slices need not align Arrow offsets or numeric buffers. */
		call_.read_options.ensure_alignment =
			arrow::ipc::Alignment::kDataTypeSpecificAlignment;
		read_call_ = call_;
		read_call_.timeout = arrow::flight::TimeoutDuration(
			options.read_timeout_ms > 0 ? options.read_timeout_ms / 1000.0 : -1);
	}
	~Reader()
	{
		cancellation_->Cancel();
		if (reader_)
			reader_->Cancel();
		ReleaseBatch();
		if (schema_.release)
			schema_.release(&schema_);
		/* A QE owns only its DoGet RPCs, never the whole remote statement. */
	}
	bool
	Interrupted() const
	{
		return options_.interrupted != nullptr && options_.interrupted(options_.interrupt_context);
	}
	template <class Call>
	auto
	Run(Call call)
	{
		auto result = wait_.Run(std::move(call), cancellation_, [this] { return Interrupted(); });
		if (Interrupted())
			throw std::runtime_error("Flight SQL operation interrupted");
		return result;
	}
	std::shared_ptr<arrow::flight::FlightClient>
	Connect(const arrow::flight::Location &location)
	{
		if (options_.connection.tls && location.scheme() != "grpc+tls")
			throw std::runtime_error("Flight SQL endpoint attempted to downgrade a TLS connection");
		if (!flightsql::EndpointLocationAllowed(location_, allowed_, location))
			throw std::runtime_error("Flight SQL endpoint location is not allowed: " +
									 location.ToString());
		auto options = arrow::flight::FlightClientOptions::Defaults();
		options.generic_options.emplace_back("grpc.max_receive_message_length",
											 options_.max_batch_bytes + 65536);
		options.generic_options.emplace_back("greengage.max_flight_endpoints",
			options_.max_endpoints > 0 ? options_.max_endpoints
				: AF_FLIGHT_SQL_DEFAULT_MAX_ENDPOINTS);
		if (location.scheme() == "grpc+tls")
		{
			if (Present(options_.security.tls_ca_file))
				options.tls_root_certs = FlightSqlReadFileBounded(
					options_.security.tls_ca_file, "tls_ca_file", kFlightSqlMaxPemBytes);
			if (Present(options_.security.tls_client_cert_file))
			{
				options.cert_chain =
					FlightSqlReadFileBounded(options_.security.tls_client_cert_file,
											 "tls_client_cert_file", kFlightSqlMaxPemBytes);
				options.private_key =
					FlightSqlReadFileBounded(options_.security.tls_client_key_file,
											 "tls_client_key_file", kFlightSqlMaxPemBytes);
			}
		}
		return Value(
			Run([&] { return FlightSqlConnectReadClient(location, options, cancellation_); }),
			"connect to Flight SQL endpoint");
	}
	void
	Origin()
	{
		client_ = Connect(location_);
		client_location_ = location_.ToString();
	}
	void
	SetSchema(const std::shared_ptr<arrow::Schema> &schema)
	{
		if (!schema)
			throw std::runtime_error("Flight SQL stream returned no schema");
		for (const auto &field : schema->fields())
			if (field->name().find('\0') != std::string::npos)
				throw std::runtime_error("Arrow Flight field name contains NUL");
		/* Schema identity is stable across batches, and often across endpoints. */
		if (current_schema_ && schema->Equals(*current_schema_, true))
			return;
		if (schema_.release)
			schema_.release(&schema_);
		schema_ = {};
		Check(arrow::ExportSchema(*schema, &schema_), "export Flight SQL schema");
		current_schema_ = schema;
		++schema_generation_;
	}
	void
	ReleaseBatch()
	{
		if (array_.release)
			array_.release(&array_);
		array_ = {};
		batch_.reset();
	}
	void
	Open(const char *serialized)
	{
		Check(arrow::flight::FlightInfo::Deserialize(
				  Decode(serialized, AF_MAX_PLAN_BYTES, "FlightInfo"), &info_),
			  "deserialize FlightInfo");
		if (options_.segment_index < 0 || options_.segment_count <= 0)
			throw std::runtime_error("Flight SQL endpoint assignment requires a QE segment id");
		arrow::ipc::DictionaryMemo memo;
		SetSchema(Value(info_->GetSchema(&memo), "read FlightInfo schema"));
	}
	bool
	Next()
	{
		ReleaseBatch();
		for (;;)
		{
			if (!reader_)
			{
				bool found = false;
				while (next_endpoint_ < info_->endpoints().size())
				{
					size_t index = next_endpoint_++;
					if (index % options_.segment_count !=
						static_cast<size_t>(options_.segment_index))
						continue;
					const auto &endpoint = info_->endpoints()[index];
					if (endpoint.ticket.ticket.empty())
						throw std::runtime_error("Flight SQL returned an empty endpoint ticket");
					auto locations = endpoint.locations;
					if (locations.empty())
						locations.push_back(location_);
					std::string last_error;
					for (const auto &advertised : locations)
					{
						auto location =
							advertised.Equals(arrow::flight::Location::ReuseConnection())
								? location_
								: advertised;
						try
						{
							const std::string location_text = location.ToString();
							if (!client_ || client_location_ != location_text)
							{
								client_ = Connect(location);
								client_location_ = location_text;
							}
							reader_ = Value(
								Run([&] { return client_->DoGet(read_call_, endpoint.ticket); }),
								"open Flight SQL DoGet stream");
							SetSchema(Value(Run([&] { return reader_->GetSchema(); }),
											"read Flight SQL stream schema"));
							found = true;
							break;
						}
						catch (const std::exception &ex)
						{
							if (Interrupted())
								throw;
							reader_.reset();
							client_.reset();
							client_location_.clear();
							last_error = ex.what();
						}
					}
					if (!found)
						throw std::runtime_error("could not open Flight SQL endpoint " +
												 std::to_string(index) + ": " + last_error);
					break;
				}
				if (!found)
					return false;
			}
			auto chunk =
				Value(Run([&] { return reader_->Next(); }), "read Arrow Flight record batch");
			if (!chunk.data)
			{
				if (chunk.app_metadata)
					continue; /* Metadata is not end-of-stream. */
				reader_.reset();
				/* Keep this scan's channel for another ticket at the same endpoint. */
				continue;
			}
			Check(chunk.data->ValidateFull(), "validate Arrow Flight record batch");
			if (!chunk.data->schema()->Equals(*current_schema_, false))
				throw std::runtime_error(
					"Arrow Flight record batch schema changed within a stream");
			if (arrow::util::TotalBufferSize(*chunk.data) > options_.max_batch_bytes)
				throw std::runtime_error("Arrow Flight record batch exceeds max_batch_bytes");
			if (chunk.data->num_rows() == 0)
				continue;
			batch_ = std::move(chunk.data);
			Check(arrow::ExportRecordBatch(*batch_, &array_), "export Arrow Flight record batch");
			return true;
		}
	}
	AFReaderOptions options_;
	arrow::flight::Location location_;
	std::vector<arrow::flight::Location> allowed_;
	FlightSqlMemoryPool pool_;
	arrow::flight::FlightCallOptions call_, read_call_;
	std::shared_ptr<FlightSqlReadCancellation> cancellation_ =
		std::make_shared<FlightSqlReadCancellation>();
	FlightSqlReadWait wait_;
	std::shared_ptr<arrow::flight::FlightClient> client_;
	std::string client_location_;
	std::unique_ptr<arrow::flight::FlightInfo> info_;
	std::unique_ptr<arrow::flight::FlightStreamReader> reader_;
	std::shared_ptr<arrow::Schema> current_schema_;
	std::shared_ptr<arrow::RecordBatch> batch_;
	ArrowArray array_{};
	ArrowSchema schema_{};
	uint64_t schema_generation_ = 0;
	size_t next_endpoint_ = 0;
};

struct FlightSqlCapabilitiesData
{
	std::string server_name;
	std::string server_version;
	int bulk_ingestion = AF_FLIGHT_SQL_CAPABILITY_UNKNOWN;
	int ingest_transactions = AF_FLIGHT_SQL_CAPABILITY_UNKNOWN;
	int transaction_support = AF_FLIGHT_SQL_CAPABILITY_UNKNOWN;
	int sql_transactions = AF_FLIGHT_SQL_CAPABILITY_UNKNOWN;
	int cancellation = AF_FLIGHT_SQL_CAPABILITY_UNKNOWN;
	int default_isolation = 0;
	bool default_isolation_known = false;
};

static int32_t
af_flightsql_sql_info_id(const std::shared_ptr<arrow::Scalar> &scalar)
{
	if (!scalar || !scalar->is_valid)
		throw std::runtime_error("Flight SQL GetSqlInfo returned a null identifier");
	if (auto value = std::dynamic_pointer_cast<arrow::Int32Scalar>(scalar))
		return value->value;
	if (auto value = std::dynamic_pointer_cast<arrow::UInt32Scalar>(scalar))
		return static_cast<int32_t>(value->value);
	if (auto value = std::dynamic_pointer_cast<arrow::Int64Scalar>(scalar))
	{
		if (value->value < INT32_MIN || value->value > INT32_MAX)
			throw std::runtime_error("Flight SQL GetSqlInfo id is out of range");
		return static_cast<int32_t>(value->value);
	}

	throw std::runtime_error("Flight SQL GetSqlInfo returned an invalid id type");
}

static std::shared_ptr<arrow::Scalar>
af_flightsql_sql_info_value(const std::shared_ptr<arrow::Scalar> &scalar)
{
	auto value = std::dynamic_pointer_cast<arrow::DenseUnionScalar>(scalar);

	if (value == nullptr || !value->is_valid || value->value == nullptr)
		throw std::runtime_error("Flight SQL GetSqlInfo returned an invalid value");
	return value->value;
}

static int
af_flightsql_sql_info_bool(const std::shared_ptr<arrow::Scalar> &scalar, const char *name)
{
	auto value = std::dynamic_pointer_cast<arrow::BooleanScalar>(scalar);

	if (value == nullptr || !value->is_valid)
		throw std::runtime_error(std::string("Flight SQL GetSqlInfo ") + name + " is not boolean");
	return value->value ? AF_FLIGHT_SQL_CAPABILITY_SUPPORTED : AF_FLIGHT_SQL_CAPABILITY_UNSUPPORTED;
}

static int32_t
af_flightsql_sql_info_int32(const std::shared_ptr<arrow::Scalar> &scalar, const char *name)
{
	auto value = std::dynamic_pointer_cast<arrow::Int32Scalar>(scalar);

	if (value == nullptr || !value->is_valid)
		throw std::runtime_error(std::string("Flight SQL GetSqlInfo ") + name + " is not int32");
	return value->value;
}

static std::string
af_flightsql_sql_info_string(const std::shared_ptr<arrow::Scalar> &scalar, const char *name)
{
	auto value = std::dynamic_pointer_cast<arrow::StringScalar>(scalar);

	if (value == nullptr || !value->is_valid)
		throw std::runtime_error(std::string("Flight SQL GetSqlInfo ") + name + " is not UTF-8");
	if (value->view().find('\0') != std::string_view::npos)
		throw std::runtime_error("Flight SQL server information contains NUL");
	return std::string(value->view());
}

static void
af_flightsql_parse_sql_info_table(const std::shared_ptr<arrow::Table> &table,
								  FlightSqlCapabilitiesData *capabilities)
{
	if (table == nullptr || capabilities == nullptr || table->num_columns() != 2)
		throw std::runtime_error("Flight SQL GetSqlInfo returned an invalid table");

	for (int64_t row = 0; row < table->num_rows(); row++)
	{
		std::shared_ptr<arrow::Scalar> id_scalar =
			Value(table->column(0)->GetScalar(row), "read Flight SQL GetSqlInfo id");
		std::shared_ptr<arrow::Scalar> union_scalar =
			Value(table->column(1)->GetScalar(row), "read Flight SQL GetSqlInfo value");
		int32_t id = af_flightsql_sql_info_id(id_scalar);
		std::shared_ptr<arrow::Scalar> value = af_flightsql_sql_info_value(union_scalar);

		switch (id)
		{
			case arrow::flight::sql::SqlInfoOptions::FLIGHT_SQL_SERVER_NAME:
				capabilities->server_name = af_flightsql_sql_info_string(value, "server name");
				break;
			case arrow::flight::sql::SqlInfoOptions::FLIGHT_SQL_SERVER_VERSION:
				capabilities->server_version =
					af_flightsql_sql_info_string(value, "server version");
				break;
			case arrow::flight::sql::SqlInfoOptions::FLIGHT_SQL_SERVER_TRANSACTION:
				capabilities->transaction_support =
					af_flightsql_sql_info_int32(value, "transaction support");
				break;
			case arrow::flight::sql::SqlInfoOptions::FLIGHT_SQL_SERVER_CANCEL:
				capabilities->cancellation =
					af_flightsql_sql_info_bool(value, "cancellation support");
				break;
			case arrow::flight::sql::SqlInfoOptions::FLIGHT_SQL_SERVER_BULK_INGESTION:
				capabilities->bulk_ingestion =
					af_flightsql_sql_info_bool(value, "bulk ingestion support");
				break;
			case arrow::flight::sql::SqlInfoOptions::
				FLIGHT_SQL_SERVER_INGEST_TRANSACTIONS_SUPPORTED:
				capabilities->ingest_transactions =
					af_flightsql_sql_info_bool(value, "ingest transaction support");
				break;
			case arrow::flight::sql::SqlInfoOptions::SQL_DEFAULT_TRANSACTION_ISOLATION:
				capabilities->default_isolation =
					af_flightsql_sql_info_int32(value, "default transaction isolation");
				capabilities->default_isolation_known = true;
				break;
			case arrow::flight::sql::SqlInfoOptions::SQL_TRANSACTIONS_SUPPORTED:
				capabilities->sql_transactions =
					af_flightsql_sql_info_bool(value, "SQL transaction support");
				break;
			default:
				break;
		}
	}
}

void
FetchInfo(Reader &state, const std::vector<int> &ids, FlightSqlCapabilitiesData *capabilities)
{
	FlightSqlCapabilitiesData candidate = *capabilities;
	arrow::flight::sql::FlightSqlClient sql(state.client_);
	auto info = Value(state.Run([&] { return sql.GetSqlInfo(state.call_, ids); }),
					  "get Flight SQL server capabilities");
	if (!info || info->endpoints().empty())
		throw std::runtime_error("Flight SQL GetSqlInfo returned no endpoints");
	int64_t total_bytes = 0;
	for (const auto &endpoint : info->endpoints())
	{
		if (endpoint.ticket.ticket.empty())
			throw std::runtime_error("Flight SQL GetSqlInfo returned an empty ticket");
		auto client = state.client_;
		if (!endpoint.locations.empty() &&
			!endpoint.locations.front().Equals(arrow::flight::Location::ReuseConnection()))
			client = state.Connect(endpoint.locations.front());
		auto reader = Value(state.Run([&] { return client->DoGet(state.call_, endpoint.ticket); }),
							"read Flight SQL capabilities");
		for (;;)
		{
			auto chunk = Value(state.Run([&] { return reader->Next(); }),
							   "read Flight SQL capability batch");
			if (!chunk.data)
			{
				if (chunk.app_metadata)
					continue;
				break;
			}
			Check(chunk.data->ValidateFull(), "validate Flight SQL capabilities");
			int64_t bytes = arrow::util::TotalBufferSize(*chunk.data);
			if (bytes > state.options_.max_batch_bytes - total_bytes)
				throw std::runtime_error("Flight SQL capabilities exceed max_batch_bytes");
			total_bytes += bytes;
			auto table = Value(arrow::Table::FromRecordBatches({chunk.data}),
							   "materialize Flight SQL capabilities");
			af_flightsql_parse_sql_info_table(table, &candidate);
		}
	}
	*capabilities = std::move(candidate);
}
FlightSqlCapabilitiesData
Capabilities(Reader &state)
{
	using namespace arrow::flight::sql;
	const std::vector<int> ids = {SqlInfoOptions::FLIGHT_SQL_SERVER_NAME,
								  SqlInfoOptions::FLIGHT_SQL_SERVER_VERSION,
								  SqlInfoOptions::FLIGHT_SQL_SERVER_TRANSACTION,
								  SqlInfoOptions::FLIGHT_SQL_SERVER_CANCEL,
								  SqlInfoOptions::FLIGHT_SQL_SERVER_BULK_INGESTION,
								  SqlInfoOptions::FLIGHT_SQL_SERVER_INGEST_TRANSACTIONS_SUPPORTED,
								  SqlInfoOptions::SQL_DEFAULT_TRANSACTION_ISOLATION,
								  SqlInfoOptions::SQL_TRANSACTIONS_SUPPORTED};
	FlightSqlCapabilitiesData capabilities;
	try
	{
		FetchInfo(state, ids, &capabilities);
	}
	catch (const std::exception &)
	{
		if (state.Interrupted())
			throw;
		/* A failed combined request must not seed optional fallback results. */
		capabilities = {};
		FetchInfo(state, std::vector<int>(ids.begin(), ids.begin() + 4), &capabilities);
		for (size_t i = 4; i < ids.size(); ++i)
		{
			try
			{
				FetchInfo(state, {ids[i]}, &capabilities);
			}
			catch (const std::exception &)
			{
				if (state.Interrupted())
					throw;
			}
		}
	}
	return capabilities;
}
/* A newly created remote handle has no PostgreSQL owner until C accepts it.
 * Compensation uses a fresh cancellation context: the original one is sticky. */
void
DiscardCreated(const AFReaderOptions &original, const std::string &id, bool savepoint) noexcept
{
	try
	{
		AFReaderOptions options = original;
		options.interrupted = nullptr;
		options.timeout_ms = 1000;
		options.max_batch_bytes = 65536;
		options.memory_budget = 131072;
		Reader cleanup(options);
		cleanup.Origin();
		arrow::flight::sql::FlightSqlClient sql(cleanup.client_);
		if (savepoint)
		{
			arrow::flight::sql::Savepoint handle(id);
			(void)cleanup.Run([&] { return sql.Rollback(cleanup.call_, handle); });
			(void)cleanup.Run([&] { return sql.Release(cleanup.call_, handle); });
		}
		else
		{
			arrow::flight::sql::Transaction handle(id);
			(void)cleanup.Run([&] { return sql.Rollback(cleanup.call_, handle); });
		}
	}
	catch (...)
	{
	}
}

/* Only the dispatcher owns an Execute result; QEs cancel their DoGet RPCs. */
void
DiscardQuery(const AFReaderOptions &original,
			 std::unique_ptr<arrow::flight::FlightInfo> info, int timeout_ms) noexcept
{
	if (!info || timeout_ms <= 0)
		return;
	try
	{
		AFReaderOptions options = original;
		options.interrupted = nullptr;
		options.timeout_ms = timeout_ms;
		options.max_batch_bytes = 65536;
		options.memory_budget = 131072;
		Reader cleanup(options);
		cleanup.Origin();
		arrow::flight::sql::FlightSqlClient sql(cleanup.client_);
		arrow::flight::CancelFlightInfoRequest request(std::move(info));
		(void) cleanup.Run([&] { return sql.CancelFlightInfo(cleanup.call_, request); });
	}
	catch (...)
	{
	}
}
} // namespace
#endif

/* Exceptions never cross this ABI; PostgreSQL ERROR is issued only by C callers. */
#define AF_READER_TRY try
#define AF_READER_CATCH(error)                                                                     \
	catch (const std::exception &ex)                                                               \
	{                                                                                              \
		std::snprintf((error)->message, sizeof((error)->message), "%s", ex.what());                \
	}                                                                                              \
	catch (...)                                                                                    \
	{                                                                                              \
		std::snprintf((error)->message, sizeof((error)->message), "%s",                            \
					  "unknown Flight SQL runtime exception");                                     \
	}                                                                                              \
	return false

bool
af_reader_open(const AFReaderOptions *options, const char *serialized, void **stream,
			   ArrowSchema **schema, uint64_t *schema_generation, AFReaderError *error) noexcept
{
#ifdef USE_ARROW_FLIGHT
	AF_READER_TRY
	{
		auto state = std::make_unique<Reader>(*options);
		state->Open(serialized);
		*schema = &state->schema_;
		*schema_generation = state->schema_generation_;
		*stream = state.release();
		return true;
	}
	AF_READER_CATCH(error);
#else
	return false;
#endif
}
bool
af_reader_next(void *stream, ArrowArray **array, ArrowSchema **schema,
			   uint64_t *schema_generation, AFReaderError *error) noexcept
{
#ifdef USE_ARROW_FLIGHT
	AF_READER_TRY
	{
		auto &state = *static_cast<Reader *>(stream);
		bool next = state.Next();
		*schema = &state.schema_;
		*schema_generation = state.schema_generation_;
		*array = next ? &state.array_ : nullptr;
		return true;
	}
	AF_READER_CATCH(error);
#else
	return false;
#endif
}
void
af_reader_close(void *stream) noexcept
{
#ifdef USE_ARROW_FLIGHT
	try
	{
		delete static_cast<Reader *>(stream);
	}
	catch (...)
	{
	}
#endif
}
bool
af_reader_execute(const AFReaderOptions *options, const char *query, int max_endpoints,
				  int max_plan_bytes, AFReaderString *output, AFReaderError *error) noexcept
{
#ifdef USE_ARROW_FLIGHT
	AF_READER_TRY
	{
		if (!Present(query))
			throw std::runtime_error("Flight SQL query is empty");
		AFReaderOptions query_options = *options;
		query_options.max_endpoints = max_endpoints;
		Reader state(query_options);
		state.Origin();
		arrow::flight::sql::FlightSqlClient sql(state.client_);
		/* Preserve a successful handle before checking a concurrent interrupt. */
		auto info = Value(state.wait_.Run([&] { return sql.Execute(state.call_, query); },
										  state.cancellation_, [&] { return state.Interrupted(); }),
						  "execute Flight SQL query");
		try
		{
			if (state.Interrupted())
				throw std::runtime_error("Flight SQL query discovery interrupted");
			if (!info)
				throw std::runtime_error("Flight SQL query returned no FlightInfo");
			if (info->endpoints().size() > static_cast<size_t>(max_endpoints))
				throw std::runtime_error("Flight SQL endpoint count exceeds max_endpoints");
			std::string serialized;
			Check(info->SerializeToString(&serialized), "serialize FlightInfo");
			if (((serialized.size() + 2) / 3) * 4 > static_cast<size_t>(max_plan_bytes))
				throw std::runtime_error("serialized Flight SQL FlightInfo exceeds max_plan_bytes");
			Output(Encode(serialized), output);
		}
		catch (...)
		{
			DiscardQuery(*options, std::move(info), 1000);
			throw;
		}
		return true;
	}
	AF_READER_CATCH(error);
#else
	return false;
#endif
}
void
af_reader_discard_query(const AFReaderOptions *options, const char *encoded_info,
						int timeout_ms) noexcept
{
#ifdef USE_ARROW_FLIGHT
	try
	{
		std::unique_ptr<arrow::flight::FlightInfo> info;
		Check(arrow::flight::FlightInfo::Deserialize(
				  Decode(encoded_info, AF_MAX_PLAN_BYTES, "FlightInfo"), &info),
			  "deserialize discarded FlightInfo");
		DiscardQuery(*options, std::move(info), timeout_ms);
	}
	catch (...)
	{
		/* Compensation must preserve the PostgreSQL error that caused it. */
	}
#endif
}
bool
af_reader_capabilities(const AFReaderOptions *options, ArrowFlightSqlCapabilities *output,
					   AFReaderError *error) noexcept
{
#ifdef USE_ARROW_FLIGHT
	AF_READER_TRY
	{
		Reader state(*options);
		state.Origin();
		auto source = Capabilities(state);
		AFReaderString name{}, version{};
		try
		{
			Output(source.server_name, &name);
			Output(source.server_version, &version);
		}
		catch (...)
		{
			std::free(name.data);
			throw;
		}
		output->server_name = name.data;
		output->server_version = version.data;
		output->bulk_ingestion = static_cast<ArrowFlightSqlCapabilityState>(source.bulk_ingestion);
		output->ingest_transactions =
			static_cast<ArrowFlightSqlCapabilityState>(source.ingest_transactions);
		output->transaction_support = source.transaction_support;
		output->sql_transactions =
			static_cast<ArrowFlightSqlCapabilityState>(source.sql_transactions);
		output->cancellation = static_cast<ArrowFlightSqlCapabilityState>(source.cancellation);
		output->default_isolation = source.default_isolation;
		output->default_isolation_known = source.default_isolation_known;
		return true;
	}
	AF_READER_CATCH(error);
#else
	return false;
#endif
}
bool
af_reader_control(const AFReaderOptions *options, int operation, const char *encoded_id,
				  const char *name, AFReaderString *output, AFReaderError *error) noexcept
{
#ifdef USE_ARROW_FLIGHT
	AF_READER_TRY
	{
		Reader state(*options);
		state.Origin();
		arrow::flight::sql::FlightSqlClient sql(state.client_);
		std::string id;
		if (operation != 0)
		{
			id = Decode(encoded_id, ((AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES + 2) / 3) * 4,
						"control id");
			if (id.empty() || id.size() > AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES)
				throw std::runtime_error("invalid Flight SQL control id length");
		}
		switch (operation)
		{
			case 0:
			{
				auto tx =
					Value(state.wait_.Run([&] { return sql.BeginTransaction(state.call_); },
										  state.cancellation_, [&] { return state.Interrupted(); }),
						  "begin Flight SQL transaction");
				try
				{
					if (state.Interrupted())
						throw std::runtime_error("Flight SQL transaction operation interrupted");
					if (tx.transaction_id().empty() ||
						tx.transaction_id().size() > AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES)
						throw std::runtime_error("invalid Flight SQL transaction id length");
					Output(Encode(tx.transaction_id()), output);
				}
				catch (...)
				{
					DiscardCreated(*options, tx.transaction_id(), false);
					throw;
				}
				break;
			}
			case 1:
			{
				arrow::flight::sql::Transaction tx(id);
				Check(state.Run([&] { return sql.Commit(state.call_, tx); }),
					  "commit Flight SQL transaction");
				break;
			}
			case 2:
			{
				arrow::flight::sql::Transaction tx(id);
				Check(state.Run([&] { return sql.Rollback(state.call_, tx); }),
					  "rollback Flight SQL transaction");
				break;
			}
			case 3:
			{
				if (!name)
					throw std::runtime_error("Flight SQL savepoint name is null");
				arrow::flight::sql::Transaction tx(id);
				auto sp =
					Value(state.wait_.Run([&] { return sql.BeginSavepoint(state.call_, tx, name); },
										  state.cancellation_, [&] { return state.Interrupted(); }),
						  "begin Flight SQL savepoint");
				try
				{
					if (state.Interrupted())
						throw std::runtime_error("Flight SQL savepoint operation interrupted");
					if (sp.savepoint_id().empty() ||
						sp.savepoint_id().size() > AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES)
						throw std::runtime_error("invalid Flight SQL savepoint id length");
					Output(Encode(sp.savepoint_id()), output);
				}
				catch (...)
				{
					DiscardCreated(*options, sp.savepoint_id(), true);
					throw;
				}
				break;
			}
			case 4:
			{
				arrow::flight::sql::Savepoint sp(id);
				Check(state.Run([&] { return sql.Release(state.call_, sp); }),
					  "release Flight SQL savepoint");
				break;
			}
			case 5:
			{
				arrow::flight::sql::Savepoint sp(id);
				Check(state.Run([&] { return sql.Rollback(state.call_, sp); }),
					  "rollback Flight SQL savepoint");
				break;
			}
			default:
				throw std::runtime_error("unknown Flight SQL control operation");
		}
		return true;
	}
	AF_READER_CATCH(error);
#else
	return false;
#endif
}
void
af_reader_string_free(AFReaderString *value) noexcept
{
	std::free(value->data);
	value->data = nullptr;
	value->size = 0;
}
void
af_reader_capabilities_free(ArrowFlightSqlCapabilities *value) noexcept
{
	std::free(value->server_name);
	std::free(value->server_version);
	value->server_name = value->server_version = nullptr;
}
bool
af_reader_compiled(void) noexcept
{
#ifdef USE_ARROW_FLIGHT
	return true;
#else
	return false;
#endif
}
extern "C" const char *
af_arrow_build_info(void) noexcept
{
#ifdef USE_ARROW_FLIGHT
	return "Apache Arrow Flight " ARROW_VERSION_STRING;
#else
	return "Apache Arrow Flight support is not compiled in";
#endif
}
