/* Flight SQL MPP protocol implementation. No PostgreSQL APIs are permitted. */
#include "flightsql_mpp_runtime.h"
#include <cstdio>
#ifdef USE_ARROW_FLIGHT
#include "flightsql_security.h"
#include "flightsql_mpp.pb.h"
#include "flightsql_endpoint.h"
#include "flightsql_read_client.h"
#include "flightsql_memory_pool.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <arrow/buffer.h>
#include <arrow/flight/api.h>
#include <arrow/util/uri.h>
#include <arrow/util/base64.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cctype>
#include <climits>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <new>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <pthread.h>
#include <signal.h>
namespace mpp = greengage::flight::sql::mpp::v1;

namespace
{

constexpr size_t kMaxPlanIdBytes = 1024;
constexpr size_t kMaxRouteLocationBytes = 2048;
constexpr size_t kMaxWorkerIdBytes = 255;
constexpr int64_t kMaxLeaseMs = 24LL * 60 * 60 * 1000;
constexpr int kMaxAbortTimeoutMs = 5000;
/* Set only inside the signal-blocked control worker. */
thread_local std::shared_ptr<FlightSqlReadCancellation> active_cancellation;
thread_local FlightSqlMemoryPool *active_memory_pool = nullptr;
thread_local int active_message_limit = AF_FLIGHT_SQL_DEFAULT_MAX_PLAN_BYTES + 65536;

struct MppClient
{
	arrow::flight::FlightCallOptions call_options;
	std::shared_ptr<arrow::flight::FlightClient> client;
};

template <typename T>
T
ValueOrThrow(arrow::Result<T> result, const char *context)
{
	if (!result.ok())
		throw std::runtime_error(std::string(context) + ": " +
								 result.status().ToString());
	return std::move(result).ValueOrDie();
}

void
StatusOrThrow(const arrow::Status &status, const char *context)
{
	if (!status.ok())
		throw std::runtime_error(std::string(context) + ": " + status.ToString());
}

int
AbortTimeoutMs(int timeout_ms)
{
	return timeout_ms > 0 && timeout_ms < kMaxAbortTimeoutMs ? timeout_ms
															 : kMaxAbortTimeoutMs;
}

std::string
ReadFile(const std::string &path, const char *label)
{
	return FlightSqlReadFileBounded(path, label, kFlightSqlMaxPemBytes);
}

std::string
ReadToken(const std::string &path)
{
	std::string token =
		FlightSqlReadFileBounded(path, "auth_token", kFlightSqlMaxTokenFileBytes);

	while (!token.empty() && (token.back() == '\n' || token.back() == '\r'))
		token.pop_back();
	if (token.empty())
		throw std::runtime_error("Flight SQL auth_token_file is empty");
	if (token.size() > AF_MAX_TOKEN_BYTES)
		throw std::runtime_error("Flight SQL auth_token_file is too large");
	FlightSqlCheckTokenBytes(token);
	return token;
}

MppClient
Connect(const ArrowFlightConnection &connection, int timeout_ms,
		const ArrowFlightSecurityOptions *security_options)
{
	arrow::flight::FlightClientOptions client_options =
		arrow::flight::FlightClientOptions::Defaults();
	MppClient result;
	client_options.generic_options.emplace_back("grpc.max_receive_message_length",
												active_message_limit);
	if (active_memory_pool != nullptr)
		result.call_options.read_options.memory_pool = active_memory_pool;
	std::string ca_file;
	std::string cert_file;
	std::string key_file;
	std::string token_file;

	if (security_options != nullptr)
	{
		ca_file = security_options->tls_ca_file == nullptr
					  ? ""
					  : security_options->tls_ca_file;
		cert_file = security_options->tls_client_cert_file == nullptr
						? ""
						: security_options->tls_client_cert_file;
		key_file = security_options->tls_client_key_file == nullptr
					   ? ""
					   : security_options->tls_client_key_file;
		token_file = security_options->auth_token_file == nullptr
						 ? ""
						 : security_options->auth_token_file;
	}
	if (!connection.tls && (!ca_file.empty() || !cert_file.empty() ||
							!key_file.empty() || !token_file.empty()))
		throw std::runtime_error("Flight SQL TLS/auth options require tls=true");
	if (cert_file.empty() != key_file.empty())
		throw std::runtime_error(
			"tls_client_cert_file and tls_client_key_file must be set together");

	if (connection.tls)
	{
		if (!ca_file.empty())
			client_options.tls_root_certs = ReadFile(ca_file, "tls_ca_file");
		if (!cert_file.empty())
		{
			client_options.cert_chain = ReadFile(cert_file, "tls_client_cert_file");
			client_options.private_key = ReadFile(key_file, "tls_client_key_file");
		}
	}
	if (!token_file.empty())
		result.call_options.headers.push_back(
			{"authorization", "Bearer " + ReadToken(token_file)});
	result.call_options.timeout = arrow::flight::TimeoutDuration(
		(double)(timeout_ms > 0 ? timeout_ms : AF_DEFAULT_CONTROL_TIMEOUT_MS) / 1000.0);

	arrow::Result<arrow::flight::Location> location_result =
		connection.tls
			? arrow::flight::Location::ForGrpcTls(connection.host, connection.port)
			: arrow::flight::Location::ForGrpcTcp(connection.host, connection.port);
	arrow::flight::Location location = ValueOrThrow(
		std::move(location_result), "create Flight SQL MPP control location");

	result.client = ValueOrThrow(
		FlightSqlConnectReadClient(location, client_options,
								   active_cancellation
									   ? active_cancellation
									   : std::make_shared<FlightSqlReadCancellation>()),
		"connect to Flight SQL MPP control endpoint");
	return result;
}

/* Recover only the bounded cleanup identity, without allocating route objects.
 * Retain a valid identity even if a later unrelated field is malformed. */
std::string
CreatedPlanId(const uint8_t *data, int64_t length)
{
	if (length <= 0 || length > FLIGHTSQL_MAX_MESSAGE_BYTES)
		return {};
	google::protobuf::io::CodedInputStream input(data, static_cast<int>(length));
	using Wire = google::protobuf::internal::WireFormatLite;
	std::string plan_id;
	uint32_t tag;

	while ((tag = input.ReadTag()) != 0)
	{
		/* CreateMppIngestPlanResponse.plan_id is field 2. */
		if (Wire::GetTagFieldNumber(tag) == 2 &&
			Wire::GetTagWireType(tag) == Wire::WIRETYPE_LENGTH_DELIMITED)
		{
			uint32_t size;
			plan_id.clear(); /* Protobuf singular fields use the last value. */
			if (!input.ReadVarint32(&size) || size > INT_MAX ||
				size > length - input.CurrentPosition())
				return {};
			if (size <= kMaxPlanIdBytes)
			{
				char value[kMaxPlanIdBytes];
				if (!input.ReadRaw(value, size))
					return {};
				plan_id.assign(value, size);
			}
			else if (!input.Skip(size))
				return {};
		}
		else if (!Wire::SkipField(&input, tag))
			break;
	}
	return plan_id;
}

std::string
DoAction(MppClient *client, const char *action_name, const std::string &request,
		 int max_response_bytes, std::string *created_plan_id = nullptr)
{
	arrow::flight::Action action{action_name, arrow::Buffer::FromString(request)};
	std::unique_ptr<arrow::flight::ResultStream> stream =
		ValueOrThrow(client->client->DoAction(client->call_options, action),
					 "start Flight SQL MPP action");
	std::unique_ptr<arrow::flight::Result> first =
		ValueOrThrow(stream->Next(), "read Flight SQL MPP action result");

	if (first == nullptr || first->body == nullptr)
		throw std::runtime_error("Flight SQL MPP action returned no result");
	if (created_plan_id != nullptr)
		*created_plan_id = CreatedPlanId(first->body->data(), first->body->size());
	if (first->body->size() <= 0 || first->body->size() > max_response_bytes)
		throw std::runtime_error(
			"Flight SQL MPP action result exceeds the supported size");

	std::string response(reinterpret_cast<const char *>(first->body->data()),
						 (size_t)first->body->size());
	std::unique_ptr<arrow::flight::Result> extra =
		ValueOrThrow(stream->Next(), "finish Flight SQL MPP action result");

	if (extra != nullptr)
		throw std::runtime_error("Flight SQL MPP action returned more than one result");
	StatusOrThrow(stream->Drain(), "drain Flight SQL MPP action result");
	return response;
}

/* Reject route-count amplification before Protobuf allocates route objects. */
void
ValidateWireRouteCount(const std::string &bytes, int route_field, int max_routes)
{
	google::protobuf::io::CodedInputStream input(
		reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size());
	using Wire = google::protobuf::internal::WireFormatLite;
	uint32_t tag;
	int routes = 0;

	while ((tag = input.ReadTag()) != 0)
	{
		if (Wire::GetTagFieldNumber(tag) == route_field && ++routes > max_routes)
			throw std::runtime_error(
				"Flight SQL MPP response contains too many routes");
		if (!Wire::SkipField(&input, tag))
			throw std::runtime_error("Flight SQL MPP response is not valid Protobuf");
	}
	if (!input.ConsumedEntireMessage())
		throw std::runtime_error("Flight SQL MPP response is not valid Protobuf");
}

std::string
EncodeBase64(const std::string &value)
{
	return arrow::util::base64_encode(value);
}

inline std::string
Base64Value(std::string value)
{
	return value;
}
inline std::string
Base64Value(arrow::Result<std::string> value)
{
	return ValueOrThrow(std::move(value), "decode base64");
}

std::string
EncodeBase64Url(const std::string &value)
{
	std::string encoded = EncodeBase64(value);

	for (char &ch : encoded)
	{
		if (ch == '+')
			ch = '-';
		else if (ch == '/')
			ch = '_';
	}
	while (!encoded.empty() && encoded.back() == '=')
		encoded.pop_back();
	return encoded;
}

std::string
DecodeBase64(const char *encoded, size_t max_decoded_bytes, const char *label)
{
	if (encoded == nullptr || encoded[0] == '\0')
		throw std::runtime_error(std::string(label) + " is empty");
	size_t length = strlen(encoded);
	if (length > (max_decoded_bytes + 2) / 3 * 4 || length % 4 != 0)
		throw std::runtime_error(std::string(label) +
								 " is too large or not valid base64");
	std::string decoded = Base64Value(arrow::util::base64_decode(encoded));
	if (decoded.size() > max_decoded_bytes || EncodeBase64(decoded) != encoded)
		throw std::runtime_error(std::string(label) + " is not valid base64");
	return decoded;
}

std::string
DecodeHex(const char *encoded, size_t expected_bytes, const char *label)
{
	std::string decoded;

	if (encoded == nullptr || strlen(encoded) != expected_bytes * 2)
		throw std::runtime_error(std::string(label) + " has invalid length");
	decoded.resize(expected_bytes);
	for (size_t i = 0; i < expected_bytes; i++)
	{
		int hi;
		int lo;
		unsigned char first = (unsigned char)encoded[i * 2];
		unsigned char second = (unsigned char)encoded[i * 2 + 1];

		hi = std::isdigit(first) ? first - '0' : std::tolower(first) - 'a' + 10;
		lo = std::isdigit(second) ? second - '0' : std::tolower(second) - 'a' + 10;
		if (hi < 0 || hi > 15 || lo < 0 || lo > 15)
			throw std::runtime_error(std::string(label) + " is not hexadecimal");
		decoded[i] = (char)((hi << 4) | lo);
	}
	return decoded;
}

std::string
EncodeHex(const std::string &value)
{
	static const char hex[] = "0123456789abcdef";
	std::string encoded;

	encoded.resize(value.size() * 2);
	for (size_t i = 0; i < value.size(); i++)
	{
		unsigned char ch = (unsigned char)value[i];

		encoded[i * 2] = hex[ch >> 4];
		encoded[i * 2 + 1] = hex[ch & 0x0f];
	}
	return encoded;
}

std::string
RouteUrl(const std::string &location)
{
	const char *prefix;
	bool tls;

	if (location.rfind("grpc+tcp://", 0) == 0)
	{
		prefix = "grpc+tcp://";
		tls = false;
	}
	else if (location.rfind("grpc+tls://", 0) == 0)
	{
		prefix = "grpc+tls://";
		tls = true;
	}
	else
		throw std::runtime_error(
			"Flight SQL MPP route uses an unsupported location scheme");

	std::string authority = location.substr(strlen(prefix));

	if (authority.empty() || authority.find_first_of("/?#") != std::string::npos)
		throw std::runtime_error(
			"Flight SQL MPP route must contain only host and port");
	if (authority.front() == '[')
		throw std::runtime_error("IPv6 Flight SQL MPP routes are not supported");
	for (unsigned char ch : authority)
	{
		if (ch <= 0x20 || ch == 0x7f)
			throw std::runtime_error(
				"Flight SQL MPP route contains invalid characters");
	}

	arrow::util::Uri uri;

	StatusOrThrow(uri.Parse(location), "parse Flight SQL MPP route location");
	if (uri.host().empty() || uri.host().size() > AF_MAX_HOST_LEN ||
		authority.find_first_of("@%") != std::string::npos)
		throw std::runtime_error("Flight SQL MPP route host is invalid");
	if (uri.port() <= 0 || uri.port() > 65535 || uri.port_text().size() >= 16)
		throw std::runtime_error("Flight SQL MPP route port is invalid");

	return std::string(AF_SCHEME) + authority + (tls ? "?tls=true" : "?tls=false");
}

void
ValidatePlan(const mpp::CreateMppIngestPlanResponse &response,
			 const char *client_operation_id, const std::string &fingerprint,
			 int segment_count, bool require_cluster_transaction,
			 const ArrowFlightConnection &origin,
			 const ArrowFlightSecurityOptions *security_options)
{
	int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
						 std::chrono::system_clock::now().time_since_epoch())
						 .count();

	if (response.protocol_version() != AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION)
		throw std::runtime_error(
			"Flight SQL MPP plan uses an unsupported protocol version");
	if (response.plan_id().empty() || response.plan_id().size() > kMaxPlanIdBytes)
		throw std::runtime_error("Flight SQL MPP plan id has invalid size");
	if (response.expires_at_unix_ms() <= now_ms ||
		response.expires_at_unix_ms() > now_ms + kMaxLeaseMs)
		throw std::runtime_error("Flight SQL MPP plan lease is invalid");
	if (response.routes_size() != segment_count)
		throw std::runtime_error(
			"Flight SQL MPP plan route count does not match Greengage segment count");
	if (require_cluster_transaction &&
		response.transaction_scope() != mpp::TRANSACTION_SCOPE_CLUSTER)
		throw std::runtime_error(
			"Flight SQL MPP planned ingest requires cluster-scoped transactions");

	std::vector<bool> seen((size_t)segment_count, false);
	arrow::flight::Location origin_location = ValueOrThrow(
		origin.tls ? arrow::flight::Location::ForGrpcTls(origin.host, origin.port)
				   : arrow::flight::Location::ForGrpcTcp(origin.host, origin.port),
		"create Flight SQL MPP origin location");
	std::vector<arrow::flight::Location> allowed_locations =
		flightsql::ParseEndpointLocationAllowlist(
			security_options == nullptr ||
					security_options->endpoint_location_allowlist == nullptr
				? ""
				: security_options->endpoint_location_allowlist,
			origin.tls, AF_MAX_ENDPOINT_LOCATION_ALLOWLIST_BYTES);

	for (const mpp::IngestRoute &route : response.routes())
	{
		if (route.segment_index() >= (uint32_t)segment_count ||
			seen[route.segment_index()])
			throw std::runtime_error(
				"Flight SQL MPP plan contains duplicate or invalid segment route");
		seen[route.segment_index()] = true;
		if (route.location().empty() ||
			route.location().size() > kMaxRouteLocationBytes)
			throw std::runtime_error("Flight SQL MPP route location has invalid size");
		if (route.route_token().empty() ||
			route.route_token().size() > AF_MAX_TOKEN_BYTES)
			throw std::runtime_error("Flight SQL MPP route token has invalid size");
		if (route.worker_id().size() > kMaxWorkerIdBytes)
			throw std::runtime_error("Flight SQL MPP worker id is too large");

		(void)RouteUrl(route.location());
		arrow::flight::Location route_location =
			ValueOrThrow(arrow::flight::Location::Parse(route.location()),
						 "parse Flight SQL MPP route location");

		if ((route_location.scheme() == "grpc+tls") != origin.tls)
			throw std::runtime_error(
				"Flight SQL MPP route TLS mode differs from the configured origin");
		if (!flightsql::EndpointLocationAllowed(origin_location, allowed_locations,
												route_location))
			throw std::runtime_error("Flight SQL MPP route location is not allowed: " +
									 route.location());
	}

	if (client_operation_id == nullptr || client_operation_id[0] == '\0' ||
		fingerprint.empty())
		throw std::runtime_error("Flight SQL MPP local plan metadata is invalid");
}

mpp::DispatchedMppIngestPlan
ParseDispatchedPlan(const char *serialized_plan)
{
	std::string decoded = DecodeBase64(serialized_plan, AF_MAX_PLAN_BYTES,
									   "Flight SQL MPP dispatched plan");
	mpp::DispatchedMppIngestPlan plan;

	if (!plan.ParseFromArray(decoded.data(), (int)decoded.size()))
		throw std::runtime_error(
			"Flight SQL MPP dispatched plan is not valid Protobuf");
	if (!plan.has_response() ||
		plan.response().protocol_version() != AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION ||
		plan.client_operation_id().empty() || plan.schema_fingerprint().empty() ||
		plan.segment_count() == 0)
		throw std::runtime_error("Flight SQL MPP dispatched plan is incomplete");
	return plan;
}

std::string
PlanAction(const ArrowFlightConnection &origin, const char *serialized_plan,
		   int timeout_ms, const ArrowFlightSecurityOptions *security_options,
		   const char *action_name, int max_response_bytes)
{
	mpp::DispatchedMppIngestPlan plan = ParseDispatchedPlan(serialized_plan);
	mpp::MppIngestPlanRequest request;
	std::string request_bytes;

	request.set_protocol_version(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION);
	request.set_client_operation_id(plan.client_operation_id());
	request.set_plan_id(plan.response().plan_id());
	if (!request.SerializeToString(&request_bytes))
		throw std::runtime_error("could not serialize Flight SQL MPP plan action");

	MppClient client = Connect(origin, timeout_ms, security_options);
	return DoAction(&client, action_name, request_bytes, max_response_bytes);
}

void
BestEffortAbortCreatedPlan(const ArrowFlightConnection &origin,
						   const std::string &client_operation_id,
						   const std::string &plan_id, int timeout_ms,
						   int max_plan_bytes,
						   const ArrowFlightSecurityOptions *security_options)
{
	if (client_operation_id.empty() || plan_id.empty())
		return;

	/* Cancellation of creation must not cancel its compensating abort too. */
	auto previous_cancellation = active_cancellation;
	struct RestoreCancellation
	{
		std::shared_ptr<FlightSqlReadCancellation> previous;
		~RestoreCancellation()
		{
			active_cancellation = std::move(previous);
		}
	} restore{previous_cancellation};
	try
	{
		active_cancellation = std::make_shared<FlightSqlReadCancellation>();
		mpp::MppIngestPlanRequest request;
		std::string request_bytes;

		request.set_protocol_version(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION);
		request.set_client_operation_id(client_operation_id);
		request.set_plan_id(plan_id);
		if (!request.SerializeToString(&request_bytes))
			return;

		MppClient client =
			Connect(origin, AbortTimeoutMs(timeout_ms), security_options);

		(void)DoAction(&client, AF_FLIGHT_SQL_MPP_ABORT_ACTION, request_bytes,
					   max_plan_bytes);
	}
	catch (...)
	{
	}
}

struct MppResult
{
	std::string plan, plan_id, url, route_token, client_operation_id;
	std::string schema_fingerprint, worker_id;
	bool flag = false;
};

bool
ActionSupported(const AFMppRequest &request)
{
	const ArrowFlightConnection &origin = request.origin;
	const ArrowFlightSecurityOptions *security_options = &request.security;
	int timeout_ms = request.timeout_ms;
	MppClient client = Connect(origin, timeout_ms, security_options);
	std::vector<arrow::flight::ActionType> actions = ValueOrThrow(
		client.client->ListActions(client.call_options), "list Flight SQL MPP actions");
	bool has_create = false;
	bool has_complete = false;
	bool has_abort = false;

	for (const arrow::flight::ActionType &action : actions)
	{
		if (action.type == AF_FLIGHT_SQL_MPP_CREATE_ACTION)
			has_create = true;
		else if (action.type == AF_FLIGHT_SQL_MPP_COMPLETE_ACTION)
			has_complete = true;
		else if (action.type == AF_FLIGHT_SQL_MPP_ABORT_ACTION)
			has_abort = true;
	}
	return has_create && has_complete && has_abort;
}

void
CreatePlan(const AFMppRequest &input, MppResult &result)
{
	const ArrowFlightConnection &origin = input.origin;
	const ArrowFlightSecurityOptions *security_options = &input.security;
	const char *client_operation_id = input.client_operation_id;
	const char *catalog_name = input.catalog_name;
	const char *schema_name = input.schema_name;
	const char *table_name = input.table_name;
	const char *transaction_mode = input.transaction_mode;
	const char *transaction_id = input.transaction_id;
	const char *schema_ipc = input.schema_ipc;
	const char *schema_fingerprint = input.schema_fingerprint;
	int schema_ipc_len = input.schema_ipc_len;
	int segment_count = input.segment_count;
	int timeout_ms = input.timeout_ms;
	int max_plan_bytes = input.max_plan_bytes;

	if (client_operation_id == nullptr || table_name == nullptr ||
		table_name[0] == '\0' || schema_ipc == nullptr || schema_ipc_len <= 0 ||
		schema_fingerprint == nullptr || transaction_mode == nullptr ||
		segment_count <= 0)
		throw std::runtime_error("Flight SQL MPP create arguments are invalid");

	bool required =
		strcmp(transaction_mode, AF_FLIGHT_SQL_WRITE_TRANSACTION_REQUIRED) == 0;
	mpp::CreateMppIngestPlanRequest request;
	mpp::Target *target = request.mutable_target();
	std::string fingerprint =
		DecodeHex(schema_fingerprint, 32, "Flight SQL MPP schema fingerprint");

	request.set_protocol_version(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION);
	request.set_client_operation_id(client_operation_id);
	target->set_catalog(catalog_name == nullptr ? "" : catalog_name);
	target->set_schema(schema_name == nullptr ? "" : schema_name);
	target->set_table(table_name);
	target->set_temporary(false);
	request.set_arrow_schema_ipc(schema_ipc, schema_ipc_len);
	request.set_schema_fingerprint(fingerprint);
	request.set_segment_count((uint32_t)segment_count);
	request.set_transaction_mode(required ? mpp::TRANSACTION_MODE_REQUIRED
										  : mpp::TRANSACTION_MODE_AUTO_COMMIT);
	if (required)
		request.set_transaction_id(DecodeBase64(transaction_id,
												AF_FLIGHT_SQL_MAX_TRANSACTION_ID_BYTES,
												"Flight SQL transaction id"));
	request.set_requested_lease_ms(AF_FLIGHT_SQL_MPP_DEFAULT_LEASE_MS);

	std::string request_bytes;

	if (!request.SerializeToString(&request_bytes))
		throw std::runtime_error("could not serialize Flight SQL MPP create request");

	MppClient client = Connect(origin, timeout_ms, security_options);
	std::string created_plan_id;
	try
	{
		std::string response_bytes = DoAction(&client, AF_FLIGHT_SQL_MPP_CREATE_ACTION,
			request_bytes, max_plan_bytes, &created_plan_id);
		mpp::CreateMppIngestPlanResponse response;

		ValidateWireRouteCount(response_bytes, 5, segment_count);
		if (!response.ParseFromArray(response_bytes.data(), (int)response_bytes.size()))
			throw std::runtime_error(
				"Flight SQL MPP create response is not valid Protobuf");
		ValidatePlan(response, client_operation_id, fingerprint, segment_count,
					 required, origin, security_options);

		mpp::DispatchedMppIngestPlan dispatched;
		std::string dispatched_bytes;

		*dispatched.mutable_response() = response;
		dispatched.set_client_operation_id(client_operation_id);
		dispatched.set_schema_fingerprint(fingerprint);
		dispatched.set_segment_count((uint32_t)segment_count);
		if (!dispatched.SerializeToString(&dispatched_bytes) ||
			dispatched_bytes.size() > (size_t)max_plan_bytes)
			throw std::runtime_error(
				"Flight SQL MPP dispatched plan exceeds the supported size");

		std::string encoded_plan = EncodeBase64(dispatched_bytes);
		std::string encoded_plan_id = EncodeBase64Url(response.plan_id());

		result.plan_id = encoded_plan_id;
		result.flag = response.transaction_scope() == mpp::TRANSACTION_SCOPE_CLUSTER;
		result.plan = encoded_plan;
		return;
	}
	catch (...)
	{
		BestEffortAbortCreatedPlan(origin, request.client_operation_id(),
								   created_plan_id, timeout_ms, max_plan_bytes,
								   security_options);
		throw;
	}
}

void
SelectRoute(const AFMppRequest &request, MppResult &result)
{
	const ArrowFlightConnection &origin = request.origin;
	const ArrowFlightSecurityOptions *security_options = &request.security;
	const char *serialized_plan = request.serialized_plan;
	int segment_index = request.segment_index;
	int segment_count = request.segment_count;

	if (segment_index < 0 || segment_count <= 0)
		throw std::runtime_error(
			"Flight SQL MPP route selection arguments are invalid");

	mpp::DispatchedMppIngestPlan plan = ParseDispatchedPlan(serialized_plan);

	if (plan.segment_count() != (uint32_t)segment_count ||
		plan.response().routes_size() != segment_count)
		throw std::runtime_error(
			"Flight SQL MPP dispatched plan segment count changed");
	ValidatePlan(plan.response(), plan.client_operation_id().c_str(),
				 plan.schema_fingerprint(), segment_count, false, origin,
				 security_options);

	const mpp::IngestRoute *selected = nullptr;

	for (const mpp::IngestRoute &candidate : plan.response().routes())
	{
		if (candidate.segment_index() == (uint32_t)segment_index)
		{
			if (selected != nullptr)
				throw std::runtime_error(
					"Flight SQL MPP dispatched plan has duplicate routes");
			selected = &candidate;
		}
	}
	if (selected == nullptr)
		throw std::runtime_error(
			"Flight SQL MPP dispatched plan has no route for this segment");

	std::string url = RouteUrl(selected->location());
	std::string plan_id = EncodeBase64Url(plan.response().plan_id());
	std::string route_token = EncodeBase64Url(selected->route_token());
	std::string fingerprint = EncodeHex(plan.schema_fingerprint());

	result.url = url;
	result.plan_id = plan_id;
	result.route_token = route_token;
	result.client_operation_id = plan.client_operation_id();
	result.schema_fingerprint = fingerprint;
	result.worker_id = selected->worker_id();

	return;
}

void
CompletePlan(const AFMppRequest &request)
{
	const ArrowFlightConnection &origin = request.origin;
	const ArrowFlightSecurityOptions *security_options = &request.security;
	const char *serialized_plan = request.serialized_plan;
	int timeout_ms = request.timeout_ms;
	int max_plan_bytes = request.max_plan_bytes;

	mpp::DispatchedMppIngestPlan plan = ParseDispatchedPlan(serialized_plan);
	std::string response_bytes =
		PlanAction(origin, serialized_plan, timeout_ms, security_options,
				   AF_FLIGHT_SQL_MPP_COMPLETE_ACTION, max_plan_bytes);
	mpp::CompleteMppIngestPlanResponse response;

	ValidateWireRouteCount(response_bytes, 6, plan.segment_count());
	if (!response.ParseFromArray(response_bytes.data(), (int)response_bytes.size()) ||
		response.protocol_version() != AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION ||
		response.plan_id() != plan.response().plan_id())
		throw std::runtime_error("Flight SQL MPP complete response is invalid");

	std::vector<bool> seen(plan.segment_count(), false);
	std::vector<const mpp::IngestRoute *> planned_routes(plan.segment_count(), nullptr);
	int64_t rows = 0;
	int64_t batches = 0;
	int64_t bytes = 0;

	if (response.routes_size() != (int)plan.segment_count())
		throw std::runtime_error(
			"Flight SQL MPP complete response has an invalid route count");

	for (const mpp::IngestRoute &route : plan.response().routes())
	{
		if (route.segment_index() >= plan.segment_count() ||
			planned_routes[route.segment_index()] != nullptr)
			throw std::runtime_error(
				"Flight SQL MPP dispatched plan has invalid routes");
		planned_routes[route.segment_index()] = &route;
	}

	for (const mpp::IngestRouteResult &route : response.routes())
	{
		const mpp::IngestRoute *planned_route =
			route.segment_index() < plan.segment_count()
				? planned_routes[route.segment_index()]
				: nullptr;

		if (route.segment_index() >= plan.segment_count() ||
			seen[route.segment_index()] || planned_route == nullptr ||
			route.worker_id() != planned_route->worker_id() || route.rows() < 0 ||
			route.batches() < 0 || route.bytes() < 0 ||
			(!route.opened() &&
			 (route.rows() != 0 || route.batches() != 0 || route.bytes() != 0)) ||
			rows > std::numeric_limits<int64_t>::max() - route.rows() ||
			batches > std::numeric_limits<int64_t>::max() - route.batches() ||
			bytes > std::numeric_limits<int64_t>::max() - route.bytes())
		{
			throw std::runtime_error("Flight SQL MPP complete route result is invalid");
		}
		seen[route.segment_index()] = true;
		rows += route.rows();
		batches += route.batches();
		bytes += route.bytes();
	}
	if (response.rows() != rows || response.batches() != batches ||
		response.bytes() != bytes)
		throw std::runtime_error("Flight SQL MPP complete totals are inconsistent");
	return;
}

void
AbortPlan(const AFMppRequest &request)
{
	const ArrowFlightConnection &origin = request.origin;
	const ArrowFlightSecurityOptions *security_options = &request.security;
	const char *serialized_plan = request.serialized_plan;
	int timeout_ms = request.timeout_ms;
	int max_plan_bytes = request.max_plan_bytes;

	mpp::DispatchedMppIngestPlan plan = ParseDispatchedPlan(serialized_plan);
	std::string response_bytes =
		PlanAction(origin, serialized_plan, AbortTimeoutMs(timeout_ms),
				   security_options, AF_FLIGHT_SQL_MPP_ABORT_ACTION, max_plan_bytes);
	mpp::AbortMppIngestPlanResponse response;

	if (!response.ParseFromArray(response_bytes.data(), (int)response_bytes.size()) ||
		response.protocol_version() != AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION ||
		response.plan_id() != plan.response().plan_id())
		throw std::runtime_error("Flight SQL MPP abort response is invalid");
	return;
}

} /* namespace */
#endif /* USE_ARROW_FLIGHT */

bool
af_mpp_runtime_run(const AFMppRequest *request, AFMppOutput *output, char *error,
				   size_t error_size) noexcept
{
#ifdef USE_ARROW_FLIGHT
	try
	{
		auto result = std::make_unique<MppResult>();
		auto cancellation = std::make_shared<FlightSqlReadCancellation>();
		std::exception_ptr failure;
		std::atomic<bool> done{false};
		sigset_t blocked, previous;
		sigfillset(&blocked);
		if (pthread_sigmask(SIG_BLOCK, &blocked, &previous) != 0)
			throw std::runtime_error("could not block Flight worker signals");
		struct RestoreSignals
		{
			sigset_t previous;
			~RestoreSignals()
			{
				pthread_sigmask(SIG_SETMASK, &previous, nullptr);
			}
		} restore{previous};
		std::thread worker(
			[&]
			{
				active_cancellation = cancellation;
				try
				{
					const int64_t plan_limit =
						request->max_plan_bytes > 0
							? request->max_plan_bytes
							: AF_FLIGHT_SQL_DEFAULT_MAX_PLAN_BYTES;
					FlightSqlMemoryPool pool(request->memory_budget > 0
												 ? request->memory_budget
												 : 2 * plan_limit);
					active_memory_pool = &pool;
					active_message_limit = static_cast<int>(std::min<int64_t>(
						FLIGHTSQL_MAX_MESSAGE_BYTES, plan_limit + 65536));
					switch (request->operation)
					{
					case AF_MPP_SUPPORTED:
						result->flag = ActionSupported(*request);
						break;
					case AF_MPP_CREATE:
						CreatePlan(*request, *result);
						break;
					case AF_MPP_SELECT:
						SelectRoute(*request, *result);
						break;
					case AF_MPP_COMPLETE:
						CompletePlan(*request);
						break;
					case AF_MPP_ABORT:
						AbortPlan(*request);
						break;
					}
				}
				catch (...)
				{
					failure = std::current_exception();
				}
				active_memory_pool = nullptr;
				active_cancellation.reset();
				done.store(true, std::memory_order_release);
			});
		pthread_sigmask(SIG_SETMASK, &previous, nullptr);
		while (!done.load(std::memory_order_acquire))
		{
			if (request->interrupted != nullptr && request->interrupted())
				cancellation->Cancel();
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		worker.join();
		if (failure)
			std::rethrow_exception(failure);
		output->flag = result->flag;
		output->plan = result->plan.c_str();
		output->route.url = const_cast<char *>(result->url.c_str());
		output->route.plan_id = const_cast<char *>(result->plan_id.c_str());
		output->route.route_token = const_cast<char *>(result->route_token.c_str());
		output->route.client_operation_id =
			const_cast<char *>(result->client_operation_id.c_str());
		output->route.schema_fingerprint =
			const_cast<char *>(result->schema_fingerprint.c_str());
		output->route.worker_id = const_cast<char *>(result->worker_id.c_str());
		output->route.segment_index = request->segment_index;
		output->route.segment_count = request->segment_count;
		output->owner = result.release();
		return true;
	}
	catch (const std::exception &ex)
	{
		std::snprintf(error, error_size, "%s", ex.what());
	}
	catch (...)
	{
		std::snprintf(error, error_size, "%s", "unknown C++ exception");
	}
#else
	(void)request;
	(void)output;
	std::snprintf(error, error_size, "%s",
				  "Arrow Flight SQL support is not compiled in");
#endif
	return false;
}

void
af_mpp_runtime_free(AFMppOutput *output) noexcept
{
#ifdef USE_ARROW_FLIGHT
	delete static_cast<MppResult *>(output->owner);
#endif
	output->owner = nullptr;
}
