/*-------------------------------------------------------------------------
 *
 * flightsql_read_client.h
 *    Cancellation ownership for Flight SQL read RPCs.
 *
 *-------------------------------------------------------------------------
 */

#ifndef FLIGHTSQL_READ_CLIENT_H
#define FLIGHTSQL_READ_CLIENT_H

#include <arrow/flight/api.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>

/* Hard wire-message ceiling, including protobuf/IPC metadata. */
constexpr int FLIGHTSQL_MAX_MESSAGE_BYTES = 64 * 1024 * 1024;

/* One RPC at a time; cancellation also applies to a subsequently opened RPC. */
class FlightSqlReadCancellation
{
public:
	class Registration
	{
	public:
		Registration(std::shared_ptr<FlightSqlReadCancellation> owner,
					 std::function<void()> cancel);
		~Registration();
		Registration(const Registration&) = delete;
		Registration& operator=(const Registration&) = delete;

	private:
		std::shared_ptr<FlightSqlReadCancellation> owner_;
	};

	void Cancel();

	/* Close/join all streams first, then drain zero-copy write buffer leases. */
	void WaitForPendingWrites();
	void RetainPendingWrite();
	void ReleasePendingWrite();

private:
	std::mutex mutex_;
	std::function<void()> cancel_;
	bool cancelled_ = false;
	std::atomic<size_t> pending_writes_{0};
	std::mutex writes_mutex_;
	std::condition_variable writes_released_;
};

arrow::Result<std::unique_ptr<arrow::flight::FlightClient>>
FlightSqlConnectReadClient(
	const arrow::flight::Location& location,
	const arrow::flight::FlightClientOptions& options,
	std::shared_ptr<FlightSqlReadCancellation> cancellation,
	/* Required for zero-copy DoPut: must own the payload buffers' allocator. */
	std::shared_ptr<arrow::MemoryPool> memory_pool_owner = nullptr);

#endif /* FLIGHTSQL_READ_CLIENT_H */
