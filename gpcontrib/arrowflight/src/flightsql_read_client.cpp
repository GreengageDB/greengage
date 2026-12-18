/*-------------------------------------------------------------------------
 *
 * flightsql_read_client.cpp
 *    Interruptible GetFlightInfo and DoGet using Arrow's transport interface.
 *
 * PostgreSQL signals are handled by the backend, which calls Cancel(). The
 * read worker owns each gRPC context until completion, including connection
 * establishment and the first schema message. No PostgreSQL API is used here.
 *
 *-------------------------------------------------------------------------
 */

#ifdef USE_ARROW_FLIGHT

#include "flightsql_read_client.h"
#include "arrowflight_wire.h"

#include <arrow/buffer.h>
#include <arrow/ipc/message.h>
#include <arrow/memory_pool.h>
#include <arrow/flight/transport.h>
#include <arrow/util/uri.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/generic/generic_stub.h>

#include <algorithm>
#include <climits>
#include <cstring>
#include <stdexcept>

using arrow::Status;
using namespace arrow::flight;
namespace transport = arrow::flight::internal;

FlightSqlReadCancellation::Registration::Registration(
	std::shared_ptr<FlightSqlReadCancellation> owner, std::function<void()> cancel)
	: owner_(std::move(owner))
{
	std::lock_guard<std::mutex> lock(owner_->mutex_);

	if (owner_->cancel_)
		throw std::logic_error("overlapping Flight SQL read RPCs");
	owner_->cancel_ = std::move(cancel);
	if (owner_->cancelled_)
		owner_->cancel_();
}

FlightSqlReadCancellation::Registration::~Registration()
{
	/* Serialize detachment with Cancel(), before the context is destroyed. */
	std::lock_guard<std::mutex> lock(owner_->mutex_);

	owner_->cancel_ = nullptr;
}

void
FlightSqlReadCancellation::Cancel()
{
	std::lock_guard<std::mutex> lock(mutex_);

	cancelled_ = true;
	if (cancel_)
		cancel_();
}

void
FlightSqlReadCancellation::RetainPendingWrite()
{
	pending_writes_.fetch_add(1, std::memory_order_relaxed);
}

void
FlightSqlReadCancellation::ReleasePendingWrite()
{
	if (pending_writes_.fetch_sub(1, std::memory_order_acq_rel) == 1)
	{
		/* Pair with the wait mutex so its zero check cannot lose this wakeup. */
		std::lock_guard<std::mutex> lock(writes_mutex_);
		writes_released_.notify_all();
	}
}

void
FlightSqlReadCancellation::WaitForPendingWrites()
{
	if (pending_writes_.load(std::memory_order_acquire) == 0)
		return;
	std::unique_lock<std::mutex> lock(writes_mutex_);

	writes_released_.wait(lock, [this]
	{
		return pending_writes_.load(std::memory_order_acquire) == 0;
	});
}

namespace
{
constexpr char kReadScheme[] = "greengage-flight-read";

Status
RpcStatus(const grpc::Status& status, const grpc::ClientContext& context)
{
	if (status.ok())
		return Status::OK();
	TransportStatusCode code;

	switch (status.error_code())
	{
		case grpc::StatusCode::CANCELLED: code = TransportStatusCode::kCancelled; break;
		case grpc::StatusCode::DEADLINE_EXCEEDED: code = TransportStatusCode::kTimedOut; break;
		case grpc::StatusCode::INVALID_ARGUMENT: code = TransportStatusCode::kInvalidArgument; break;
		case grpc::StatusCode::OUT_OF_RANGE: code = TransportStatusCode::kInvalidArgument; break;
		case grpc::StatusCode::NOT_FOUND: code = TransportStatusCode::kNotFound; break;
		case grpc::StatusCode::ALREADY_EXISTS: code = TransportStatusCode::kAlreadyExists; break;
		case grpc::StatusCode::UNAUTHENTICATED: code = TransportStatusCode::kUnauthenticated; break;
		case grpc::StatusCode::PERMISSION_DENIED: code = TransportStatusCode::kUnauthorized; break;
		case grpc::StatusCode::UNIMPLEMENTED: code = TransportStatusCode::kUnimplemented; break;
		case grpc::StatusCode::UNAVAILABLE: code = TransportStatusCode::kUnavailable; break;
		case grpc::StatusCode::RESOURCE_EXHAUSTED: code = TransportStatusCode::kUnavailable; break;
		case grpc::StatusCode::FAILED_PRECONDITION: code = TransportStatusCode::kUnavailable; break;
		case grpc::StatusCode::ABORTED: code = TransportStatusCode::kUnavailable; break;
		case grpc::StatusCode::INTERNAL: code = TransportStatusCode::kInternal; break;
		case grpc::StatusCode::DATA_LOSS: code = TransportStatusCode::kInternal; break;
		default: code = TransportStatusCode::kUnknown; break;
	}
	Status result = transport::TransportStatus{code, status.error_message()}.ToStatus();
	const auto& trailers = context.GetServerTrailingMetadata();
	auto trailer = [&trailers](const char *key) -> std::optional<std::string>
	{
		auto found = trailers.find(key);

		if (found == trailers.end())
			return std::nullopt;
		return std::string(found->second.data(), found->second.size());
	};
	auto arrow_code = trailer("x-arrow-status");

	if (arrow_code)
		return transport::ReconstructStatus(
			*arrow_code, result, trailer("x-arrow-status-message-bin"),
			trailer("x-arrow-status-detail-bin"), trailer("grpc-status-details-bin"),
			FlightStatusDetail::UnwrapStatus(result));
	return result;
}

/* CQ and context outlive all pending operations, even during C++ unwinding. */
class ReadRpc
{
public:
	ReadRpc(const FlightCallOptions& options,
			std::shared_ptr<FlightSqlReadCancellation> cancellation)
		: registration_(std::move(cancellation), [this] { context.TryCancel(); })
	{
		if (options.timeout.count() >= 0)
			context.set_deadline(std::chrono::time_point_cast<
				std::chrono::system_clock::duration>(
					std::chrono::system_clock::now() + options.timeout));
		for (const auto& header : options.headers)
			context.AddMetadata(header.first, header.second);
	}

	~ReadRpc()
	{
		context.TryCancel();
		queue.Shutdown();
		void *tag;
		bool ok;

		while (queue.Next(&tag, &ok))
			;
	}

	bool Wait()
	{
		void *tag;
		bool ok;

		return queue.Next(&tag, &ok) && tag == this && ok;
	}

	grpc::ClientContext context;
	grpc::CompletionQueue queue;

private:
	FlightSqlReadCancellation::Registration registration_;
};

/* Keep gRPC storage alive; large single-slice batches need no payload copy. */
class SliceBuffer : public arrow::Buffer
{
public:
	explicit SliceBuffer(grpc::Slice slice)
		: arrow::Buffer(nullptr, 0), slice_(std::move(slice))
	{
		data_ = slice_.begin();
		size_ = slice_.size();
		capacity_ = size_;
	}

private:
	grpc::Slice slice_;
};

arrow::Result<std::shared_ptr<arrow::Buffer>>
WrapBuffer(grpc::ByteBuffer *bytes,
		   arrow::MemoryPool *pool = arrow::default_memory_pool())
{
	std::vector<grpc::Slice> slices;
	auto status = bytes->Dump(&slices);
	if (!status.ok())
		return Status::IOError("cannot read Flight gRPC buffer: ", status.error_message());
	if (slices.size() == 1)
		return std::make_shared<SliceBuffer>(std::move(slices.front()));
	ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateBuffer(bytes->Length(), pool));
	int64_t offset = 0;

	for (const auto& slice : slices)
	{
		std::memcpy(buffer->mutable_data() + offset, slice.begin(), slice.size());
		offset += slice.size();
	}
	return std::shared_ptr<arrow::Buffer>(std::move(buffer));
}

/* Repeated empty endpoints are tiny on the wire but expensive after parsing. */
Status
CheckFlightInfoEndpoints(const arrow::Buffer& buffer, int max_endpoints)
{
	if (buffer.size() > INT_MAX)
		return Status::Invalid("FlightInfo exceeds protobuf size limit");
	google::protobuf::io::CodedInputStream input(buffer.data(), buffer.size());
	using Wire = google::protobuf::internal::WireFormatLite;
	int endpoints = 0;
	uint32_t tag;

	while ((tag = input.ReadTag()) != 0)
	{
		/* FlightInfo.endpoint is repeated field 3 in the Flight protocol. */
		if (Wire::GetTagFieldNumber(tag) == 3 &&
			Wire::GetTagWireType(tag) == Wire::WIRETYPE_LENGTH_DELIMITED &&
			++endpoints > max_endpoints)
			return Status::Invalid("Flight SQL endpoint count exceeds max_endpoints");
		if (!Wire::SkipField(&input, tag))
			return Status::Invalid("FlightInfo is not valid Protobuf");
	}
	return input.ConsumedEntireMessage() ? Status::OK() :
		Status::Invalid("FlightInfo is not valid Protobuf");
}

/*
 * Decode only the standard FlightData protobuf envelope (Flight.proto).
 * The IPC headers/body remain buffer views; Arrow decodes schemas, dictionaries
 * and RecordBatches. Protobuf handles unknown fields and malformed varints.
 */
Status
ReadFlightData(grpc::ByteBuffer *bytes, transport::FlightData *data,
			   arrow::MemoryPool *pool = arrow::default_memory_pool())
{
	ARROW_ASSIGN_OR_RAISE(auto buffer, WrapBuffer(bytes, pool));
	if (buffer->size() > INT_MAX)
		return Status::Invalid("FlightData exceeds protobuf size limit");
	google::protobuf::io::CodedInputStream input(buffer->data(), buffer->size());
	input.SetTotalBytesLimit(buffer->size());
	using Wire = google::protobuf::internal::WireFormatLite;
	uint32_t tag;

	*data = transport::FlightData{};
	while ((tag = input.ReadTag()) != 0)
	{
		const int field = Wire::GetTagFieldNumber(tag);

		if (Wire::GetTagWireType(tag) != Wire::WIRETYPE_LENGTH_DELIMITED ||
			(field != 1 && field != 2 && field != 3 && field != 1000))
		{
			if (!Wire::SkipField(&input, tag))
				return Status::Invalid("invalid FlightData field");
			continue;
		}
		uint32_t size;

		if (!input.ReadVarint32(&size) || size > INT_MAX ||
			size > buffer->size() - input.CurrentPosition())
			return Status::Invalid("invalid FlightData field length");
		auto value = arrow::SliceBuffer(buffer, input.CurrentPosition(), size);

		if (!input.Skip(size))
			return Status::Invalid("truncated FlightData field");
		switch (field)
		{
			case 1:
				data->descriptor = std::make_unique<FlightDescriptor>();
				ARROW_RETURN_NOT_OK(FlightDescriptor::Deserialize(
					std::string_view(reinterpret_cast<const char *>(value->data()), size),
					data->descriptor.get()));
				break;
			case 2: data->metadata = std::move(value); break;
			case 3: data->app_metadata = std::move(value); break;
			case 1000: data->body = std::move(value); break;
		}
	}
	if (!data->body)
		data->body = std::make_shared<arrow::Buffer>(nullptr, 0);
	return input.ConsumedEntireMessage() ? Status::OK() :
		Status::Invalid("truncated FlightData protobuf");
}

class ReadStream : public transport::ClientDataStream
{
public:
	ReadStream(const FlightCallOptions& options,
			   std::shared_ptr<FlightSqlReadCancellation> cancellation)
		: rpc_(options, std::move(cancellation)),
		  pool_(options.read_options.memory_pool) {}

	~ReadStream() override
	{
		TryCancel();
		try
		{
			(void) DoFinish();
		}
		catch (...)
		{
			/* Error-status reconstruction can allocate while already unwinding. */
		}
	}

	Status Open(grpc::GenericStub *stub, const Ticket& ticket)
	{
		ARROW_ASSIGN_OR_RAISE(auto request, ticket.SerializeToString());
		grpc::Slice slice(request);
		grpc::ByteBuffer bytes(&slice, 1);

		stream_ = stub->PrepareCall(&rpc_.context,
			"/arrow.flight.protocol.FlightService/DoGet", &rpc_.queue);
		stream_->StartCall(&rpc_);
		if (!rpc_.Wait())
			return DoFinish();
		stream_->Write(bytes, &rpc_);
		if (!rpc_.Wait())
			return DoFinish();
		stream_->WritesDone(&rpc_);
		if (!rpc_.Wait())
			return DoFinish();
		return Status::OK();
	}

	bool ReadData(transport::FlightData *data) override
	{
		if (finished_)
			return false;
		grpc::ByteBuffer bytes;

		stream_->Read(&bytes, &rpc_);
		if (!rpc_.Wait())
		{
			read_done_ = true;
			return false;
		}
		client_status_ = ReadFlightData(&bytes, data, pool_);
		if (!client_status_.ok())
			TryCancel();
		return client_status_.ok();
	}

	void TryCancel() override { rpc_.context.TryCancel(); }

protected:
	Status DoFinish() override
	{
		if (!finished_ && stream_)
		{
			/* An IPC error or early close must not wait for unread server data. */
			if (!read_done_)
				TryCancel();
			stream_->Finish(&status_, &rpc_);
			(void) rpc_.Wait();
			finished_ = true;
		}
		return client_status_.ok() ? RpcStatus(status_, rpc_.context) : client_status_;
	}

private:
	ReadRpc rpc_;
	arrow::MemoryPool *pool_;
	std::unique_ptr<grpc::GenericClientAsyncReaderWriter> stream_;
	grpc::Status status_;
	Status client_status_;
	bool read_done_ = false;
	bool finished_ = false;
};

/* A cancellable server-streaming RPC used by actions and capability discovery. */
class ServerStream
{
public:
	ServerStream(const FlightCallOptions& options,
				 std::shared_ptr<FlightSqlReadCancellation> cancellation)
		: rpc_(options, std::move(cancellation)),
		  pool_(options.read_options.memory_pool) {}

	~ServerStream()
	{
		rpc_.context.TryCancel();
		try
		{
			(void) Finish();
		}
		catch (...)
		{
			/* ReadRpc still cancels and drains the CQ without building a Status. */
		}
	}

	Status Open(grpc::GenericStub *stub, const char *method, const std::string& request)
	{
		grpc::Slice slice(request);
		grpc::ByteBuffer bytes(&slice, 1);

		stream_ = stub->PrepareCall(&rpc_.context, method, &rpc_.queue);
		stream_->StartCall(&rpc_);
		if (!rpc_.Wait())
			return Finish();
		stream_->Write(bytes, &rpc_);
		if (!rpc_.Wait())
			return Finish();
		stream_->WritesDone(&rpc_);
		if (!rpc_.Wait())
			return Finish();
		return Status::OK();
	}

	arrow::Result<std::shared_ptr<arrow::Buffer>> Next()
	{
		if (finished_)
		{
			ARROW_RETURN_NOT_OK(RpcStatus(status_, rpc_.context));
			return nullptr;
		}
		grpc::ByteBuffer bytes;

		stream_->Read(&bytes, &rpc_);
		if (!rpc_.Wait())
		{
			ARROW_RETURN_NOT_OK(Finish());
			return nullptr;
		}
		return WrapBuffer(&bytes, pool_);
	}

private:
	Status Finish()
	{
		if (!finished_ && stream_)
		{
			stream_->Finish(&status_, &rpc_);
			(void) rpc_.Wait();
			finished_ = true;
		}
		return RpcStatus(status_, rpc_.context);
	}

	ReadRpc rpc_;
	arrow::MemoryPool *pool_;
	std::unique_ptr<grpc::GenericClientAsyncReaderWriter> stream_;
	grpc::Status status_;
	bool finished_ = false;
};

class ActionResultStream : public ResultStream
{
public:
	ActionResultStream(const FlightCallOptions& options,
					   std::shared_ptr<FlightSqlReadCancellation> cancellation)
		: stream_(options, std::move(cancellation)) {}

	Status Open(grpc::GenericStub *stub, const std::string& request)
	{
		return stream_.Open(stub, "/arrow.flight.protocol.FlightService/DoAction", request);
	}

	arrow::Result<std::unique_ptr<Result>> Next() override
	{
		ARROW_ASSIGN_OR_RAISE(auto buffer, stream_.Next());
		if (!buffer)
			return nullptr;
		auto result = std::make_unique<Result>();

		ARROW_RETURN_NOT_OK(Result::Deserialize(
			std::string_view(reinterpret_cast<const char *>(buffer->data()), buffer->size()),
			result.get()));
		return result;
	}

private:
	ServerStream stream_;
};

void
AppendVarint(std::string *out, uint32_t value)
{
	while (value > 127)
	{
		out->push_back(static_cast<char>((value & 127) | 128));
		value >>= 7;
	}
	out->push_back(static_cast<char>(value));
}

/* The pool and buffer must both survive deferred gRPC slice destruction. */
struct WriteSliceOwner
{
	std::shared_ptr<arrow::MemoryPool> pool;
	std::shared_ptr<arrow::Buffer> buffer;
	std::shared_ptr<FlightSqlReadCancellation> cancellation;

	WriteSliceOwner(std::shared_ptr<arrow::MemoryPool> pool_owner,
					std::shared_ptr<arrow::Buffer> buffer_owner,
					std::shared_ptr<FlightSqlReadCancellation> cancellation_owner)
		: pool(std::move(pool_owner)), buffer(std::move(buffer_owner)),
		  cancellation(std::move(cancellation_owner))
	{
		cancellation->RetainPendingWrite();
	}
	~WriteSliceOwner()
	{
		/* The backend may release its vmem reservation as soon as this wakes. */
		buffer.reset();
		pool.reset();
		cancellation->ReleasePendingWrite();
	}
};

/* Standard FlightData envelope; Arrow has already produced the IPC payload. */
arrow::Result<grpc::ByteBuffer>
WriteFlightData(const FlightPayload& payload,
				const std::shared_ptr<arrow::MemoryPool>& pool_owner = nullptr,
				const std::shared_ptr<FlightSqlReadCancellation>& cancellation = nullptr)
{
	ARROW_RETURN_NOT_OK(payload.Validate());
	const auto& ipc = payload.ipc_message;
	const bool has_ipc = ipc.type != arrow::ipc::MessageType::NONE;
	const bool has_body = has_ipc && arrow::ipc::Message::HasBody(ipc.type);
	int64_t total = 64;

	for (const auto& buffer : {payload.descriptor, payload.app_metadata, ipc.metadata})
		if (buffer)
			total += buffer->size();
	if (has_body)
		total += ipc.body_length;
	if (total > FLIGHTSQL_MAX_MESSAGE_BYTES)
		return Status::Invalid("Flight SQL outgoing message exceeds safety limit");

	std::string header;
	auto field = [&header](int number, const std::shared_ptr<arrow::Buffer>& buffer)
	{
		if (!buffer)
			return;
		AppendVarint(&header, (number << 3) | 2);
		AppendVarint(&header, static_cast<uint32_t>(buffer->size()));
		header.append(reinterpret_cast<const char *>(buffer->data()), buffer->size());
	};
	field(1, payload.descriptor);
	if (has_ipc)
		field(2, ipc.metadata);
	field(3, payload.app_metadata);
	if (has_body)
	{
		AppendVarint(&header, (1000 << 3) | 2);
		AppendVarint(&header, static_cast<uint32_t>(ipc.body_length));
	}
	std::vector<grpc::Slice> slices;

	slices.reserve(1 + (has_body ? 2 * ipc.body_buffers.size() : 0));
	slices.emplace_back(header);
	int64_t body_written = 0;
	if (has_body)
	{
		static const char padding[8] = {};

		for (const auto& buffer : ipc.body_buffers)
		{
			if (!buffer || buffer->size() == 0)
				continue;
			const int pad = (8 - buffer->size() % 8) % 8;

			body_written += buffer->size() + pad;
			if (body_written > ipc.body_length)
				return Status::Invalid("Flight SQL IPC body size mismatch");
			if (pool_owner && cancellation)
			{
				auto owner = std::make_unique<WriteSliceOwner>(pool_owner, buffer, cancellation);

				slices.emplace_back(const_cast<uint8_t *>(buffer->data()), buffer->size(),
					[](void *opaque) { delete static_cast<WriteSliceOwner *>(opaque); },
					owner.get());
				(void) owner.release();
			}
			else
				/* An externally supplied raw pool cannot safely be retained. */
				slices.emplace_back(buffer->data(), buffer->size());
			if (pad)
				slices.emplace_back(padding, pad, grpc::Slice::STATIC_SLICE);
		}
		if (body_written != ipc.body_length)
			return Status::Invalid("Flight SQL IPC body size mismatch");
	}
	return grpc::ByteBuffer(slices.data(), slices.size());
}

/* Parse PutResult.app_metadata without relying on private generated headers. */
arrow::Result<std::shared_ptr<arrow::Buffer>>
ReadPutResult(grpc::ByteBuffer *bytes, arrow::MemoryPool *pool)
{
	ARROW_ASSIGN_OR_RAISE(auto buffer, WrapBuffer(bytes, pool));
	if (buffer->size() > INT_MAX)
		return Status::Invalid("PutResult exceeds protobuf size limit");
	google::protobuf::io::CodedInputStream input(buffer->data(), buffer->size());
	input.SetTotalBytesLimit(buffer->size());
	using Wire = google::protobuf::internal::WireFormatLite;
	auto metadata = std::make_shared<arrow::Buffer>(nullptr, 0);
	uint32_t tag;

	while ((tag = input.ReadTag()) != 0)
	{
		if (Wire::GetTagFieldNumber(tag) != 1 ||
			Wire::GetTagWireType(tag) != Wire::WIRETYPE_LENGTH_DELIMITED)
		{
			if (!Wire::SkipField(&input, tag))
				return Status::Invalid("invalid PutResult field");
			continue;
		}
		uint32_t size;

		if (!input.ReadVarint32(&size) || size > INT_MAX ||
			size > buffer->size() - input.CurrentPosition())
			return Status::Invalid("invalid PutResult field length");
		metadata = arrow::SliceBuffer(buffer, input.CurrentPosition(), size);
		if (!input.Skip(size))
			return Status::Invalid("truncated PutResult field");
	}
	if (!input.ConsumedEntireMessage())
		return Status::Invalid("truncated PutResult protobuf");
	return metadata;
}

/* ExecuteIngest uses this stream serially from its one owning worker. */
class PutStream : public transport::ClientDataStream
{
public:
	PutStream(const FlightCallOptions& options,
			  std::shared_ptr<FlightSqlReadCancellation> cancellation,
			  std::shared_ptr<arrow::MemoryPool> pool_owner)
		: rpc_(options, cancellation), pool_(options.read_options.memory_pool),
		  pool_owner_(std::move(pool_owner)), cancellation_(std::move(cancellation)) {}

	~PutStream() override
	{
		TryCancel();
		try
		{
			(void) DoFinish();
		}
		catch (...)
		{
			/* Explicit Finish reports errors; destructor cleanup must not throw. */
		}
	}

	Status Open(grpc::GenericStub *stub)
	{
		stream_ = stub->PrepareCall(&rpc_.context,
			"/arrow.flight.protocol.FlightService/DoPut", &rpc_.queue);
		stream_->StartCall(&rpc_);
		return rpc_.Wait() ? Status::OK() : DoFinish();
	}

	arrow::Result<bool> WriteData(const FlightPayload& payload) override
	{
		if (finished_ || writes_done_)
			return false;
		ARROW_ASSIGN_OR_RAISE(auto bytes, WriteFlightData(payload, pool_owner_, cancellation_));

		/* Flow-control admission alone may retain several previous batches. */
		stream_->Write(bytes, grpc::WriteOptions().set_write_through(), &rpc_);
		const bool written = rpc_.Wait();

		bytes.Clear();
		return written;
	}

	Status WritesDone() override
	{
		if (writes_done_ || finished_)
			return Status::OK();
		writes_done_ = true;
		stream_->WritesDone(&rpc_);
		if (!rpc_.Wait())
			return DoFinish();
		return Status::OK();
	}

	bool ReadPutMetadata(std::shared_ptr<arrow::Buffer> *out) override
	{
		*out = nullptr;
		if (finished_ || read_done_)
			return false;
		grpc::ByteBuffer bytes;

		stream_->Read(&bytes, &rpc_);
		if (!rpc_.Wait())
		{
			read_done_ = true;
			return false;
		}
		auto metadata = ReadPutResult(&bytes, pool_);
		if (!metadata.ok())
		{
			client_status_ = metadata.status();
			TryCancel();
			return false;
		}
		*out = std::move(*metadata);
		return true;
	}

	void TryCancel() override { rpc_.context.TryCancel(); }

protected:
	Status DoFinish() override
	{
		if (!finished_ && stream_)
		{
			if (!writes_done_)
			{
				writes_done_ = true;
				stream_->WritesDone(&rpc_);
				(void) rpc_.Wait();
			}
			/* Drain acknowledgements before Finish, cancellable at every read. */
			while (!read_done_)
			{
				grpc::ByteBuffer bytes;

				stream_->Read(&bytes, &rpc_);
				if (!rpc_.Wait())
					read_done_ = true;
			}
			stream_->Finish(&status_, &rpc_);
			(void) rpc_.Wait();
			finished_ = true;
		}
		return client_status_.ok() ? RpcStatus(status_, rpc_.context) : client_status_;
	}

private:
	ReadRpc rpc_;
	arrow::MemoryPool *pool_;
	std::shared_ptr<arrow::MemoryPool> pool_owner_;
	std::shared_ptr<FlightSqlReadCancellation> cancellation_;
	std::unique_ptr<grpc::GenericClientAsyncReaderWriter> stream_;
	grpc::Status status_;
	Status client_status_;
	bool writes_done_ = false;
	bool read_done_ = false;
	bool finished_ = false;
};

struct ConnectContext
{
	Location location;
	std::shared_ptr<FlightSqlReadCancellation> cancellation;
	std::shared_ptr<arrow::MemoryPool> memory_pool_owner;
};

/* FlightClient::Connect invokes the registered factory synchronously. */
thread_local const ConnectContext *connecting = nullptr;

class ReadTransport : public transport::ClientTransport
{
public:
	explicit ReadTransport(const ConnectContext& context) : context_(context) {}

	Status Init(const FlightClientOptions& options, const Location&,
				const arrow::util::Uri&) override
	{
		if (!options.middleware.empty() || options.disable_server_verification)
			return Status::NotImplemented("Flight SQL read transport requires verified TLS and no client middleware");
		arrow::util::Uri uri;

		ARROW_RETURN_NOT_OK(uri.Parse(context_.location.ToString()));
		const auto& scheme = context_.location.scheme();
		std::shared_ptr<grpc::ChannelCredentials> credentials;

		if (scheme == "grpc+tls")
		{
			grpc::SslCredentialsOptions tls;

			tls.pem_root_certs = options.tls_root_certs;
			tls.pem_cert_chain = options.cert_chain;
			tls.pem_private_key = options.private_key;
			credentials = grpc::SslCredentials(tls);
		}
		else if (scheme == "grpc" || scheme == "grpc+tcp")
			credentials = grpc::InsecureChannelCredentials();
		else
			return Status::Invalid("unsupported Flight SQL read transport: ", scheme);
		grpc::ChannelArguments arguments;

		arguments.SetInt("grpc.initial_reconnect_backoff_ms", 100);
		arguments.SetInt("grpc.use_local_subchannel_pool", 1);
		int max_receive = FLIGHTSQL_MAX_MESSAGE_BYTES;
		if (!options.override_hostname.empty())
			arguments.SetSslTargetNameOverride(options.override_hostname);
		for (const auto& option : options.generic_options)
		{
			if (option.first == "greengage.max_flight_endpoints")
			{
				if (!std::holds_alternative<int>(option.second) ||
					std::get<int>(option.second) <= 0)
					return Status::Invalid("Flight SQL endpoint limit must be positive");
				max_endpoints_ = std::get<int>(option.second);
				continue;
			}
			if (option.first == "grpc.max_receive_message_length")
			{
				if (!std::holds_alternative<int>(option.second) ||
					std::get<int>(option.second) <= 0)
					return Status::Invalid("Flight SQL receive limit must be positive");
				max_receive = std::min(max_receive, std::get<int>(option.second));
				continue;
			}
			if (std::holds_alternative<int>(option.second))
				arguments.SetInt(option.first, std::get<int>(option.second));
			else
				arguments.SetString(option.first, std::get<std::string>(option.second));
		}
		/* Bounds apply before protobuf/IPC decoding and cannot be disabled. */
		max_receive_ = max_receive;
		arguments.SetMaxReceiveMessageSize(max_receive);
		arguments.SetMaxSendMessageSize(FLIGHTSQL_MAX_MESSAGE_BYTES);
		/* Kernel zero-copy ACKs may outlive write-through socket completion. */
		arguments.SetInt("grpc.experimental.tcp_tx_zerocopy_enabled", 0);
		/*
		 * Adaptive BDP can advertise a window larger than a finite quota before
		 * reacting to memory pressure. Bound read-ahead instead of cancelling
		 * healthy streams under that transient pressure ("Buffers full").
		 */
		arguments.SetInt("grpc.http2.bdp_probe", 0);
		arguments.SetInt("grpc.http2.lookahead_bytes", std::max(65536, max_receive * 2));
		grpc::ResourceQuota quota;
		/*
		 * Cover current/next receive buffers, the bounded HTTP/2 lookahead,
		 * and TCP working space. Both terms fit the PG memory reservation.
		 */
		quota.Resize(static_cast<size_t>(max_receive) * 4 + 8 * 1024 * 1024);
		arguments.SetResourceQuota(quota);
		channel_ = grpc::CreateCustomChannel(
			arrow::util::UriEncodeHost(uri.host()) + ":" + uri.port_text(),
			credentials, arguments);
		stub_ = std::make_unique<grpc::GenericStub>(channel_);
		return Status::OK();
	}

	Status Close() override
	{
		stub_.reset();
		channel_.reset();
		return Status::OK();
	}

	Status GetFlightInfo(const FlightCallOptions& options,
						 const FlightDescriptor& descriptor,
						 std::unique_ptr<FlightInfo> *info) override
	{
		ARROW_ASSIGN_OR_RAISE(auto request, descriptor.SerializeToString());
		grpc::Slice slice(request);
		grpc::ByteBuffer bytes(&slice, 1);
		grpc::ByteBuffer response;
		grpc::Status status;
		ReadRpc rpc(options, context_.cancellation);
		auto call = stub_->PrepareUnaryCall(&rpc.context,
			"/arrow.flight.protocol.FlightService/GetFlightInfo", bytes, &rpc.queue);

		call->StartCall();
		call->Finish(&response, &status, &rpc);
		if (!rpc.Wait())
			return Status::IOError("Flight SQL GetFlightInfo completion failed");
		ARROW_RETURN_NOT_OK(RpcStatus(status, rpc.context));
		ARROW_ASSIGN_OR_RAISE(auto buffer, WrapBuffer(&response, options.read_options.memory_pool));
		ARROW_RETURN_NOT_OK(CheckFlightInfoEndpoints(*buffer, max_endpoints_));
		return FlightInfo::Deserialize(
			std::string_view(reinterpret_cast<const char *>(buffer->data()), buffer->size()), info);
	}

	Status DoGet(const FlightCallOptions& options, const Ticket& ticket,
				 std::unique_ptr<transport::ClientDataStream> *out) override
	{
		auto stream = std::make_unique<ReadStream>(options, context_.cancellation);

		ARROW_RETURN_NOT_OK(stream->Open(stub_.get(), ticket));
		*out = std::move(stream);
		return Status::OK();
	}

	Status DoPut(const FlightCallOptions& options,
				 std::unique_ptr<transport::ClientDataStream> *out) override
	{
		auto stream = std::make_unique<PutStream>(options, context_.cancellation, context_.memory_pool_owner);

		ARROW_RETURN_NOT_OK(stream->Open(stub_.get()));
		*out = std::move(stream);
		return Status::OK();
	}

	Status DoAction(const FlightCallOptions& options, const Action& action,
					std::unique_ptr<ResultStream> *results) override
	{
		ARROW_ASSIGN_OR_RAISE(auto request, action.SerializeToString());
		auto stream = std::make_unique<ActionResultStream>(options, context_.cancellation);

		ARROW_RETURN_NOT_OK(stream->Open(stub_.get(), request));
		*results = std::move(stream);
		return Status::OK();
	}

	Status ListActions(const FlightCallOptions& options,
					   std::vector<ActionType> *actions) override
	{
		ServerStream stream(options, context_.cancellation);

		ARROW_RETURN_NOT_OK(stream.Open(stub_.get(),
			"/arrow.flight.protocol.FlightService/ListActions", ""));
		actions->clear();
		int64_t total_bytes = 0;
		for (;;)
		{
			ARROW_ASSIGN_OR_RAISE(auto buffer, stream.Next());
			if (!buffer)
				return Status::OK();
			total_bytes += buffer->size();
			if (total_bytes > max_receive_ || actions->size() >= 4096)
				return Status::Invalid("Flight SQL action list exceeds safety limit");
			ARROW_ASSIGN_OR_RAISE(auto action, ActionType::Deserialize(
				std::string_view(reinterpret_cast<const char *>(buffer->data()), buffer->size())));
			actions->push_back(std::move(action));
		}
	}

private:
	ConnectContext context_;
	std::shared_ptr<grpc::Channel> channel_;
	std::unique_ptr<grpc::GenericStub> stub_;
	int max_endpoints_ = AF_FLIGHT_SQL_DEFAULT_MAX_ENDPOINTS;
	int max_receive_ = FLIGHTSQL_MAX_MESSAGE_BYTES;
};
} /* namespace */

arrow::Result<std::unique_ptr<FlightClient>>
FlightSqlConnectReadClient(const Location& location,
						  const FlightClientOptions& options,
						  std::shared_ptr<FlightSqlReadCancellation> cancellation,
						  std::shared_ptr<arrow::MemoryPool> memory_pool_owner)
{
	static const Status registered = transport::GetDefaultTransportRegistry()->RegisterClient(
		kReadScheme, []() -> arrow::Result<std::unique_ptr<transport::ClientTransport>>
		{
			if (!connecting)
				return Status::Invalid("Flight SQL read client has no connection context");
			return std::make_unique<ReadTransport>(*connecting);
		});

	ARROW_RETURN_NOT_OK(registered);
	ConnectContext context{location, std::move(cancellation), std::move(memory_pool_owner)};
	struct Scope
	{
		const ConnectContext *previous = connecting;
		~Scope() { connecting = previous; }
	} scope;

	connecting = &context;
	ARROW_ASSIGN_OR_RAISE(auto private_location,
		Location::Parse(std::string(kReadScheme) + "://localhost"));
	return FlightClient::Connect(private_location, options);
}

#endif /* USE_ARROW_FLIGHT */
