/* A thread-safe, bounded Arrow allocator. This header has no PostgreSQL API. */
#ifndef FLIGHTSQL_MEMORY_POOL_H
#define FLIGHTSQL_MEMORY_POOL_H

#include <arrow/memory_pool.h>
#include <arrow/status.h>

#include <atomic>

class FlightSqlMemoryPool final : public arrow::MemoryPool
{
public:
	explicit FlightSqlMemoryPool(int64_t limit)
		: limit_(limit), delegate_(arrow::default_memory_pool()) {}

	using arrow::MemoryPool::Allocate;
	using arrow::MemoryPool::Free;
	using arrow::MemoryPool::Reallocate;

	arrow::Status Allocate(int64_t size, int64_t alignment, uint8_t **out) override
	{
		*out = nullptr;
		if (size < 0)
			return arrow::Status::Invalid("negative Flight SQL allocation");
		int64_t reserved;
		ARROW_RETURN_NOT_OK(Reserve(size, &reserved));
		auto status = delegate_->Allocate(size, alignment, out);
		if (!status.ok())
		{
			allocated_.fetch_sub(size, std::memory_order_relaxed);
			return status;
		}
		RecordAllocation(size, reserved);
		return arrow::Status::OK();
	}

	arrow::Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment,
							 uint8_t **ptr) override
	{
		if (old_size < 0 || new_size < 0)
			return arrow::Status::Invalid("negative Flight SQL reallocation");
		if (old_size == new_size)
			return arrow::Status::OK();
		/* Reserve the full new buffer even if the allocator can grow in place. */
		int64_t reserved;
		ARROW_RETURN_NOT_OK(Reserve(new_size, &reserved));
		auto status = delegate_->Reallocate(old_size, new_size, alignment, ptr);
		if (!status.ok())
		{
			allocated_.fetch_sub(new_size, std::memory_order_relaxed);
			return status;
		}
		RecordAllocation(new_size, reserved);
		allocated_.fetch_sub(old_size, std::memory_order_relaxed);
		return arrow::Status::OK();
	}

	void Free(uint8_t *buffer, int64_t size, int64_t alignment) override
	{
		delegate_->Free(buffer, size, alignment);
		allocated_.fetch_sub(size, std::memory_order_relaxed);
	}

	int64_t bytes_allocated() const override { return allocated_.load(std::memory_order_relaxed); }
	int64_t max_memory() const override { return peak_.load(std::memory_order_relaxed); }
	int64_t total_bytes_allocated() const override { return total_.load(std::memory_order_relaxed); }
	int64_t num_allocations() const override { return allocations_.load(std::memory_order_relaxed); }
	std::string backend_name() const override { return "flight-sql-bounded-" + delegate_->backend_name(); }

private:
	arrow::Status Reserve(int64_t size, int64_t *reserved)
	{
		int64_t old = allocated_.load(std::memory_order_relaxed);
		do
		{
			if (size > limit_ || old > limit_ - size)
				return arrow::Status::OutOfMemory("Arrow Flight memory budget exceeded: requested ",
					size, " bytes, already reserved ", old, " bytes, limit ", limit_, " bytes");
		} while (!allocated_.compare_exchange_weak(old, old + size, std::memory_order_relaxed));
		*reserved = old + size;
		return arrow::Status::OK();
	}

	void RecordAllocation(int64_t size, int64_t reserved)
	{
		total_.fetch_add(size, std::memory_order_relaxed);
		allocations_.fetch_add(1, std::memory_order_relaxed);
		int64_t peak = peak_.load(std::memory_order_relaxed);
		while (peak < reserved && !peak_.compare_exchange_weak(peak, reserved, std::memory_order_relaxed))
			;
	}

	const int64_t limit_;
	arrow::MemoryPool *delegate_;
	std::atomic<int64_t> allocated_{0};
	std::atomic<int64_t> peak_{0};
	std::atomic<int64_t> total_{0};
	std::atomic<int64_t> allocations_{0};
};

#endif
