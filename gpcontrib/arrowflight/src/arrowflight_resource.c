/*-------------------------------------------------------------------------
 * arrowflight_resource.c
 *    Backend ownership and admission control for Arrow Flight resources.
 *
 * Registry entries and cleanup state outlive portal memory. In particular,
 * abort frees portals before ResourceOwner callbacks: never retain or write
 * through a slot in a query memory context here.
 *-------------------------------------------------------------------------
 */
#include "arrowflight_internal.h"
#include "arrowflight_resource.h"

#include "access/xact.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/vmem_tracker.h"
#include "portability/instr_time.h"

#define AF_MB ((int64) 1024 * 1024)
#define AF_RESOURCE_OVERHEAD_BYTES (16 * AF_MB)

typedef struct ArrowFlightResource
{
	void	   *resource;
	ResourceOwner owner;
	ArrowFlightResourceCleanup cleanup;
	const char *description;
	struct ArrowFlightResource *previous;
	struct ArrowFlightResource *next;
} ArrowFlightResource;

typedef struct ArrowFlightReservation
{
	int64		charged_bytes;
	int64		pool_bytes;
} ArrowFlightReservation;

static ArrowFlightResource *open_resources = NULL;
static bool resource_callback_registered = false;
static int	max_active_resources = 4;
static int	max_memory_mb = 256;
static int	active_resources = 0;
static int64 reserved_bytes = 0;
static int	cleanup_depth = 0;
static bool cleanup_budget_started = false;
static TimestampTz cleanup_statement;
static instr_time cleanup_start;

static void af_resource_release_callback(ResourceReleasePhase phase,
										 bool is_commit, bool is_top_level, void *arg);
static void af_resource_unlink(ArrowFlightResource *resource);
static void af_reservation_cleanup(void *resource);
static void af_resource_begin_cleanup(void);

/* All owners unwound by one failed statement share a bounded RPC budget. */
static void
af_resource_begin_cleanup(void)
{
	TimestampTz statement = GetCurrentStatementStartTimestamp();

	if (!cleanup_budget_started || cleanup_statement != statement)
	{
		INSTR_TIME_SET_CURRENT(cleanup_start);
		cleanup_statement = statement;
		cleanup_budget_started = true;
	}
	cleanup_depth++;
}

int
af_resource_cleanup_remaining_ms(void)
{
	instr_time	now;
	double		remaining;

	if (cleanup_depth == 0)
		return -1;
	INSTR_TIME_SET_CURRENT(now);
	INSTR_TIME_SUBTRACT(now, cleanup_start);
	remaining = 1000.0 - INSTR_TIME_GET_MILLISEC(now);
	return remaining < 1.0 ? 0 : (int) remaining;
}

void
af_resource_init(void)
{
	DefineCustomIntVariable("arrowflight.max_active_resources",
							"Maximum simultaneously open Flight SQL streams and control operations per backend.",
							NULL, &max_active_resources, 4, 1, 64, PGC_SUSET, GUC_GPDB_NEED_SYNC, NULL, NULL, NULL);
	DefineCustomIntVariable("arrowflight.max_memory_mb",
							"Maximum reserved Flight SQL memory per backend, in megabytes.",
							"Reservations cover bounded Arrow pools and transport working space; library metadata and thread stacks are not allocator-accounted.",
							&max_memory_mb, 256, 16, 16384, PGC_SUSET, GUC_GPDB_NEED_SYNC, NULL, NULL, NULL);
}

void
af_resource_register(void *resource, ArrowFlightResourceCleanup cleanup,
					 const char *description)
{
	ArrowFlightResource *entry;

	if (resource == NULL || cleanup == NULL)
		elog(ERROR, "cannot register an empty Arrow Flight resource");
	if (CurrentResourceOwner == NULL)
		elog(ERROR, "cannot register an Arrow Flight resource without a resource owner");
	for (entry = open_resources; entry != NULL; entry = entry->next)
		if (entry->resource == resource)
			elog(ERROR, "Arrow Flight resource is already registered");

	if (!resource_callback_registered)
	{
		RegisterResourceReleaseCallback(af_resource_release_callback, NULL);
		resource_callback_registered = true;
	}
	entry = MemoryContextAllocZero(TopMemoryContext, sizeof(*entry));
	entry->resource = resource;
	entry->owner = CurrentResourceOwner;
	entry->cleanup = cleanup;
	entry->description = description;
	entry->next = open_resources;
	if (open_resources != NULL)
		open_resources->previous = entry;
	open_resources = entry;
}

/* Check an opaque handle without dereferencing memory already released on abort. */
bool
af_resource_is_registered(const void *resource)
{
	ArrowFlightResource *entry;

	for (entry = open_resources; entry != NULL; entry = entry->next)
		if (entry->resource == resource)
			return true;
	return false;
}

void
af_resource_unregister(void *resource)
{
	ArrowFlightResource *entry;

	for (entry = open_resources; entry != NULL; entry = entry->next)
		if (entry->resource == resource)
		{
			af_resource_unlink(entry);
			pfree(entry);
			return;
		}
}

void *
af_resource_reserve(int max_batch_bytes, bool writer)
{
	ArrowFlightReservation *reservation;
	MemoryAllocationStatus status;
	int64		charge;

	if (max_batch_bytes <= 0)
		elog(ERROR, "invalid Arrow Flight batch memory limit");
	/* Arrow pools use 2x/6x; the transport quota needs another 4x. */
	charge = AF_RESOURCE_OVERHEAD_BYTES + (writer ? 10 : 6) * (int64) max_batch_bytes;
	if (active_resources >= max_active_resources)
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("Arrow Flight active resource limit exceeded"),
				 errdetail("This backend already has %d active resources; arrowflight.max_active_resources is %d.",
						   active_resources, max_active_resources)));
	if (charge > (int64) max_memory_mb * AF_MB - reserved_bytes)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("Arrow Flight memory reservation limit exceeded"),
				 errdetail("Requested " INT64_FORMAT " bytes with " INT64_FORMAT " bytes already reserved; arrowflight.max_memory_mb is %d.",
						   charge, reserved_bytes, max_memory_mb)));

	reservation = MemoryContextAllocZero(TopMemoryContext, sizeof(*reservation));
	PG_TRY();
	{
		af_resource_register(reservation, af_reservation_cleanup,
							 "Arrow Flight memory reservation");
	}
	PG_CATCH();
	{
		pfree(reservation);
		PG_RE_THROW();
	}
	PG_END_TRY();
	/* Reserve only on the backend thread. The call itself may raise ERROR. */
	status = VmemTracker_ReserveVmem(charge);
	if (status != MemoryAllocation_Success)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("Greengage memory limit prevents Arrow Flight allocation"),
				 errdetail("Could not reserve " INT64_FORMAT " bytes (memory status %d).",
						   charge, (int) status)));
	reservation->charged_bytes = charge;
	/* Writers need headroom for queued/in-flight batches and builder realloc. */
	reservation->pool_bytes = (writer ? 6 : 2) * (int64) max_batch_bytes;
	reserved_bytes += charge;
	active_resources++;
	return reservation;
}

int64
af_resource_memory_budget(void *opaque)
{
	ArrowFlightReservation *reservation = opaque;

	return reservation->pool_bytes;
}

void
af_resource_release(void *reservation)
{
	if (reservation == NULL)
		return;
	af_resource_unregister(reservation);
	af_reservation_cleanup(reservation);
}

static void
af_reservation_cleanup(void *opaque)
{
	ArrowFlightReservation *reservation = opaque;

	if (reservation->charged_bytes != 0)
	{
		VmemTracker_ReleaseVmem(reservation->charged_bytes);
		reserved_bytes -= reservation->charged_bytes;
		active_resources--;
	}
	pfree(reservation);
}

/* Stop streams before remote rollback, scoped to the aborted owner tree. */
void
af_resource_abort(ResourceOwner owner)
{
	ArrowFlightResource *entry;
	bool		cleaning = false;

	if (owner == NULL)
		return;
	for (;;)
	{
		for (entry = open_resources; entry != NULL; entry = entry->next)
		{
			ResourceOwner ancestor;

			for (ancestor = entry->owner; ancestor != NULL;
				 ancestor = ResourceOwnerGetParent(ancestor))
				if (ancestor == owner)
					break;
			if (ancestor == owner)
				break;
		}
		if (entry == NULL)
			break;
		if (!cleaning)
		{
			af_resource_begin_cleanup();
			cleaning = true;
		}
		af_resource_unlink(entry);
		entry->cleanup(entry->resource);
		pfree(entry);
	}
	if (cleaning)
		cleanup_depth--;
}

static void
af_resource_release_callback(ResourceReleasePhase phase, bool is_commit,
							 bool is_top_level, void *arg)
{
	ArrowFlightResource *entry;

	(void) is_top_level;
	(void) arg;
	if (phase != RESOURCE_RELEASE_BEFORE_LOCKS)
		return;

	/* Cleanup may unregister a dependent reservation: don't cache next. */
	for (;;)
	{
		const char *description;

		for (entry = open_resources; entry != NULL; entry = entry->next)
			if (entry->owner == CurrentResourceOwner)
				break;
		if (entry == NULL)
			break;
		description = entry->description;
		af_resource_begin_cleanup();
		af_resource_unlink(entry);
		entry->cleanup(entry->resource);
		cleanup_depth--;
		pfree(entry);
		/* Reporting a leak can itself fail; release ownership first. */
		if (is_commit)
			elog(WARNING, "%s resource leak: resource was still open",
				 description);
	}
}

static void
af_resource_unlink(ArrowFlightResource *resource)
{
	if (resource->previous != NULL)
		resource->previous->next = resource->next;
	else
		open_resources = resource->next;
	if (resource->next != NULL)
		resource->next->previous = resource->previous;
}
