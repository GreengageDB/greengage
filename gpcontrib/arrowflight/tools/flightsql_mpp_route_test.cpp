/* Standalone tests for the production MPP validator, without a PG backend. */

#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

/* Include Protobuf before PostgreSQL's Min/Max/IsPowerOf2 macros. */
#include "flightsql_mpp.pb.h"
#include "../src/flightsql_mpp.cpp"

namespace
{

int checks = 0;

void
Check(bool condition, const std::string& message)
{
	if (!condition)
		throw std::runtime_error(message);
	++checks;
}

template <typename F>
void
ExpectError(F action, const std::string& expected)
{
	bool unwound = false;
	struct Guard
	{
		bool& unwound;
		~Guard() { unwound = true; }
	};

	try
	{
		Guard guard{unwound};
		action();
	}
	catch (const std::exception& ex)
	{
		Check(unwound, "exception did not unwind C++ objects");
		Check(std::string(ex.what()).find(expected) != std::string::npos,
			  "unexpected error: " + std::string(ex.what()));
		return;
	}
	throw std::runtime_error("expected error containing: " + expected);
}

mpp::CreateMppIngestPlanResponse
Plan(const std::vector<std::string>& locations)
{
	mpp::CreateMppIngestPlanResponse response;
	int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
		std::chrono::system_clock::now().time_since_epoch()).count();

	response.set_protocol_version(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION);
	response.set_plan_id("test-plan");
	response.set_expires_at_unix_ms(now_ms + 60000);
	response.set_transaction_scope(mpp::TRANSACTION_SCOPE_CLUSTER);
	for (size_t i = 0; i < locations.size(); ++i)
	{
		auto *route = response.add_routes();
		route->set_segment_index(i);
		route->set_location(locations[i]);
		route->set_route_token("test-token");
		route->set_worker_id("worker-" + std::to_string(i));
	}
	return response;
}

void
TestRouteUrl()
{
	for (const std::string scheme : {"tcp", "tls"})
	{
		const std::string prefix = "grpc+" + scheme + "://";
		const std::string suffix = scheme == "tls" ? "true" : "false";

		for (const std::string authority :
			 {"worker-1:9021", "127.0.0.1:1", "worker_1:65535", "worker:0009021"})
			Check(RouteUrl(prefix + authority) ==
				  "arrowflight://" + authority + "?tls=" + suffix,
				  "valid route URL conversion changed");
		const std::string longest_host(AF_MAX_HOST_LEN, 'a');
		Check(RouteUrl(prefix + longest_host + ":9021") ==
			  "arrowflight://" + longest_host + ":9021?tls=" + suffix,
			  "maximum-length host rejected");

		std::vector<std::string> invalid = {
			"", ":9021", "worker", "worker:", "worker:0", "worker:65536",
			"worker:-1", "worker:+9021", "worker:abc", "worker:9021junk",
			"worker:999999999999999999999", "worker:0000000000009021",
			"worker:9021/", "worker:9021?tls=true", "worker:9021#fragment",
			"[::1]:9021", "::1:9021", "user@worker:9021",
			"user:password@worker:9021", "@worker:9021", "work er:9021",
			"worker:9021\n", "worker\t:9021", "work%65r:9021", "%00:9021",
			std::string(AF_MAX_HOST_LEN + 1, 'a') + ":9021",
			std::string("worker:9021\0other:9022", 22)
		};
		for (const std::string& authority : invalid)
			ExpectError([&] { (void) RouteUrl(prefix + authority); },
						"Flight SQL MPP route");
	}
	for (const std::string location :
		 {"http://worker:9021", "grpc://worker:9021", "grpc+unix:///tmp/socket",
		  "arrow-flight-reuse-connection://?"})
		ExpectError([&] { (void) RouteUrl(location); }, "unsupported location scheme");
}

void
TestPlanLocations()
{
	for (bool tls : {false, true})
	{
		ArrowFlightConnection origin{};
		strcpy(origin.host, "control");
		origin.port = 9020;
		origin.tls = tls;
		const std::string prefix = tls ? "grpc+tls://" : "grpc+tcp://";
		const std::string opposite = tls ? "grpc+tcp://" : "grpc+tls://";
		ArrowFlightSecurityOptions security{};
		std::string allowlist;
		auto validate = [&](const std::vector<std::string>& locations)
		{
			security.endpoint_location_allowlist = allowlist.data();
			ValidatePlan(Plan(locations), "operation", "fingerprint",
						 (int) locations.size(), true, origin, &security);
		};

		validate({prefix + "control:9020", prefix + "control:9020"});
		ValidatePlan(Plan({prefix + "control:9020"}), "operation", "fingerprint",
					 1, false, origin, nullptr);
		checks += 2;
		ExpectError([&] { validate({prefix + "worker:9021"}); }, "not allowed");
		ExpectError([&] { validate({prefix + "control:9021"}); }, "not allowed");
		ExpectError([&] { validate({opposite + "control:9020"}); }, "TLS mode differs");

		allowlist = prefix + "worker:9021," + prefix + "worker-2:9022";
		validate({prefix + "worker:9021", prefix + "control:9020",
				  prefix + "worker-2:9022"});
		++checks;
		ExpectError([&] { validate({prefix + "worker:9022"}); }, "not allowed");
		ExpectError([&] { validate({prefix + "worker.evil:9021"}); }, "not allowed");
		ExpectError([&] { validate({opposite + "worker:9021"}); }, "TLS mode differs");
		ExpectError([&] { validate({prefix + "worker:9021", prefix + "other:9023"}); },
					"not allowed");
		ExpectError([&] { validate({prefix + "worker:bad"}); }, "route");

		allowlist += ",";
		validate({prefix + "worker:9021"});
		++checks; /* Preserve the read parser's trailing-comma behavior. */
		allowlist = opposite + "worker:9021";
		ExpectError([&] { validate({prefix + "control:9020"}); }, "unexpected transport");
		allowlist = "http://worker:9021";
		ExpectError([&] { validate({prefix + "control:9020"}); }, "unexpected transport");
		allowlist = prefix + "worker:not-a-port";
		ExpectError([&] { validate({prefix + "control:9020"}); }, "allowlist entry");
		allowlist = std::string(AF_MAX_ENDPOINT_LOCATION_ALLOWLIST_BYTES + 1, 'a');
		ExpectError([&] { validate({prefix + "control:9020"}); }, "allowlist is too large");
	}
}

void
TestAbortTimeout()
{
	Check(AbortTimeoutMs(-1) == 5000, "negative timeout must be bounded");
	Check(AbortTimeoutMs(0) == 5000, "unlimited timeout must be bounded");
	Check(AbortTimeoutMs(1) == 1, "remaining abort budget must be respected");
	Check(AbortTimeoutMs(75) == 75, "shorter timeout must be respected");
	Check(AbortTimeoutMs(4999) == 4999, "shorter timeout must be respected");
	Check(AbortTimeoutMs(5000) == 5000, "five-second timeout changed");
	Check(AbortTimeoutMs(60000) == 5000, "longer timeout must be capped");
}

void
TestRuntimeBoundary()
{
    AFMppRequest request{};
    strcpy(request.origin.host, "control");
    request.origin.port = 9020;
    request.timeout_ms = 1;
    request.max_plan_bytes = 1024;
    AFMppOutput result{};
    char error[2048];
    char ca_file[] = "unused-ca";
    request.security.tls_ca_file = ca_file;
    request.operation = AF_MPP_SUPPORTED;
    Check(!af_mpp_runtime_run(&request, &result, error, sizeof(error)),
          "insecure authentication accepted");
    Check(std::string(error).find("TLS/auth options require tls=true") != std::string::npos,
          "wrong TLS boundary error");
    Check(result.owner == nullptr, "failed runtime leaked result ownership");
    request.security = {};
    request.operation = AF_MPP_CREATE;
    Check(!af_mpp_runtime_run(&request, &result, error, sizeof(error)),
          "invalid create arguments accepted");
    Check(std::string(error).find("arguments are invalid") != std::string::npos,
          "wrong argument boundary error");

    mpp::DispatchedMppIngestPlan dispatched;
    *dispatched.mutable_response() = Plan({"grpc+tcp://worker:9021"});
    dispatched.set_client_operation_id("operation");
    dispatched.set_schema_fingerprint("fingerprint");
    dispatched.set_segment_count(1);
    std::string serialized = EncodeBase64(dispatched.SerializeAsString());
    request.operation = AF_MPP_SELECT;
    request.serialized_plan = serialized.c_str();
    request.segment_count = 1;
    Check(!af_mpp_runtime_run(&request, &result, error, sizeof(error)),
          "untrusted route accepted");
    Check(std::string(error).find("not allowed") != std::string::npos,
          "wrong route boundary error");
    char allowlist[] = "grpc+tcp://worker:9021";
    request.security.endpoint_location_allowlist = allowlist;
    Check(af_mpp_runtime_run(&request, &result, error, sizeof(error)),
          "allowlisted route rejected");
    Check(std::string(result.route.url) == "arrowflight://worker:9021?tls=false",
          "wrong selected route");
    af_mpp_runtime_free(&result);
    Check(result.owner == nullptr, "free did not clear runtime ownership");
    af_mpp_runtime_free(&result);

    for (auto operation : {AF_MPP_COMPLETE, AF_MPP_ABORT})
    {
        request.operation = operation;
        request.serialized_plan = "not-base64";
        Check(!af_mpp_runtime_run(&request, &result, error, sizeof(error)),
              "invalid dispatched plan accepted");
        Check(std::string(error).find("base64") != std::string::npos,
              "wrong dispatched plan error");
    }
}

void
TestWireRouteLimit()
{
    auto response = Plan({"grpc+tcp://worker:9021"});
    ValidateWireRouteCount(response.SerializeAsString(), 5, 1);
    Check(true, "valid route count rejected before parsing");
    response.add_routes();
    ExpectError([&] { ValidateWireRouteCount(response.SerializeAsString(), 5, 1); },
                "too many routes");
    ExpectError([&] { ValidateWireRouteCount(std::string("\x2a\xff", 2), 5, 1); },
                "not valid Protobuf");
    ExpectError([&] { ValidateWireRouteCount(std::string("\x00", 1), 5, 1); },
                "not valid Protobuf");
}

class FailingResultStream : public arrow::flight::ResultStream
{
public:
    explicit FailingResultStream(std::string bytes) : bytes_(std::move(bytes)) {}
    arrow::Result<std::unique_ptr<arrow::flight::Result>> Next() override
    {
        if (sent_)
            return arrow::Status::Invalid("failure after create response");
        sent_ = true;
        return std::make_unique<arrow::flight::Result>(
            arrow::flight::Result{arrow::Buffer::FromString(bytes_)});
    }
private:
    std::string bytes_;
    bool sent_ = false;
};

class CreateCleanupServer : public arrow::flight::FlightServerBase
{
public:
    enum Mode { TooManyRoutes, MalformedRoutes, OversizedBody, OversizedToken,
                ExtraResult, TrailingFailure };
    std::atomic<Mode> mode{TooManyRoutes};
    std::atomic<int> aborts{0};

    arrow::Status DoAction(const arrow::flight::ServerCallContext&,
                          const arrow::flight::Action& action,
                          std::unique_ptr<arrow::flight::ResultStream>* results) override
    {
        if (action.type == AF_FLIGHT_SQL_MPP_ABORT_ACTION)
        {
            mpp::MppIngestPlanRequest request;
            if (!request.ParseFromArray(action.body->data(), action.body->size()) ||
                request.client_operation_id() != "cleanup-operation" ||
                request.plan_id() != "test-plan")
                return arrow::Status::Invalid("wrong compensating abort identity");
            ++aborts;
            mpp::AbortMppIngestPlanResponse response;
            response.set_protocol_version(AF_FLIGHT_SQL_MPP_PROTOCOL_VERSION);
            response.set_plan_id(request.plan_id());
            *results = std::make_unique<arrow::flight::SimpleResultStream>(
                std::vector<arrow::flight::Result>{{arrow::Buffer::FromString(response.SerializeAsString())}});
            return arrow::Status::OK();
        }
        if (action.type != AF_FLIGHT_SQL_MPP_CREATE_ACTION)
            return arrow::Status::NotImplemented("unexpected test action");
        const std::string location = "grpc+tcp://127.0.0.1:" + std::to_string(port());
        auto response = Plan({location});
        const Mode selected = mode.load();
        if (selected == TooManyRoutes)
            *response.add_routes() = response.routes(0);
        if (selected == MalformedRoutes)
            response.clear_routes();
        if (selected == OversizedBody)
            response.mutable_routes(0)->set_route_token(std::string(512, 'x'));
        if (selected == OversizedToken)
            response.mutable_routes(0)->set_route_token(std::string(AF_MAX_TOKEN_BYTES + 1, 'x'));
        std::string bytes = response.SerializeAsString();
        if (selected == MalformedRoutes)
            bytes.append("\x2a\xff", 2);
        if (selected == TrailingFailure)
            *results = std::make_unique<FailingResultStream>(bytes);
        else
            *results = std::make_unique<arrow::flight::SimpleResultStream>(
                std::vector<arrow::flight::Result>(selected == ExtraResult ? 2 : 1,
                    {arrow::Buffer::FromString(bytes)}));
        return arrow::Status::OK();
    }
};

void
TestCreateCleanup()
{
    auto bytes = Plan({"grpc+tcp://worker:9021"}).SerializeAsString();
    auto identity = [](const std::string& value) {
        return CreatedPlanId(reinterpret_cast<const uint8_t*>(value.data()), value.size());
    };
    Check(identity(bytes) == "test-plan", "lost bounded cleanup identity");
    Check(identity(bytes + std::string("\x2a\xff", 2)) == "test-plan",
          "malformed routes hid cleanup identity");
    mpp::CreateMppIngestPlanResponse repeated;
    repeated.set_plan_id("last-plan");
    Check(identity(bytes + repeated.SerializeAsString()) == "last-plan",
          "cleanup identity did not follow last-value Protobuf semantics");
    repeated.set_plan_id(std::string(kMaxPlanIdBytes + 1, 'x'));
    Check(identity(bytes + repeated.SerializeAsString()).empty(),
          "oversized cleanup identity accepted");
    Check(identity(bytes + std::string("\x12\xff", 2)).empty(),
          "malformed replacement cleanup identity retained an old id");

    CreateCleanupServer server;
    auto location = arrow::flight::Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
    Check(server.Init(arrow::flight::FlightServerOptions(location)).ok(), "start cleanup test server");
    AFMppRequest request{};
    request.operation = AF_MPP_CREATE;
    strcpy(request.origin.host, "127.0.0.1");
    request.origin.port = server.port();
    request.client_operation_id = "cleanup-operation";
    request.table_name = "test";
    request.transaction_mode = AF_FLIGHT_SQL_WRITE_TRANSACTION_AUTO_COMMIT;
    request.schema_ipc = "schema";
    request.schema_ipc_len = 6;
    const std::string fingerprint(64, '0');
    request.schema_fingerprint = fingerprint.c_str();
    request.segment_count = 1;
    request.timeout_ms = 1000;
    const std::vector<std::pair<CreateCleanupServer::Mode, std::string>> cases = {
        {CreateCleanupServer::TooManyRoutes, "too many routes"},
        {CreateCleanupServer::MalformedRoutes, "not valid Protobuf"},
        {CreateCleanupServer::OversizedBody, "supported size"},
        {CreateCleanupServer::OversizedToken, "token has invalid size"},
        {CreateCleanupServer::ExtraResult, "more than one result"},
        {CreateCleanupServer::TrailingFailure, "failure after create response"}};
    int expected_aborts = 0;
    for (const auto& [mode, expected] : cases)
    {
        server.mode = mode;
        request.max_plan_bytes = mode == CreateCleanupServer::OversizedBody ? 128 : 16384;
        AFMppOutput output{};
        char error[2048];
        Check(!af_mpp_runtime_run(&request, &output, error, sizeof(error)),
              "invalid create response accepted");
        Check(std::string(error).find(expected) != std::string::npos,
              std::string("wrong create error: ") + error);
        Check(output.owner == nullptr, "failed create retained output ownership");
        Check(server.aborts == ++expected_aborts,
              "created remote plan was not aborted after response validation failed");
    }
    Check(server.Shutdown().ok(), "stop cleanup test server");
}

} /* namespace */

int
main()
{
	try
	{
		TestRouteUrl();
		TestPlanLocations();
		TestAbortTimeout();
		TestRuntimeBoundary();
		TestWireRouteLimit();
		TestCreateCleanup();
		std::cout << "Flight SQL MPP route validation: " << checks << " checks passed\n";
		return 0;
	}
	catch (const std::exception& ex)
	{
		std::cerr << "Flight SQL MPP route validation failed: " << ex.what() << '\n';
		return 1;
	}
}
