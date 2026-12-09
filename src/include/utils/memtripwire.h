/*-------------------------------------------------------------------------
 *
 * memtripwire.h
 *	  Tripwires for the palloc double-free / chunk-aliasing memory
 *	  corruption family (ADBDEV-11099).
 *
 * Everything in here is gated on MEMORY_CONTEXT_CHECKING, which is defined
 * automatically for --enable-cassert and USE_VALGRIND builds, so the checks
 * are active in the ordinary debug CI build and in sanitizer/soak builds,
 * and compile out of release builds.
 *
 * The tripwires target the aliasing chain observed in the ADBDEV-11033 /
 * ADBDEV-10040 coredumps: a chunk is freed twice or its freelist link is
 * scribbled over, palloc hands the same chunk to two owners, and the chain
 * ends in a wild jump through a garbage context.  The checks are:
 *
 * - freed-marker check at pfree/repalloc dispatch (mcxt.c): a chunk whose
 *   requested_size carries the freed marker is being freed a second time.
 * - header guard (header_guard field): a checksum over the chunk header,
 *   refreshed by the allocator and verified before the header is consumed;
 *   catches a scribbled header before it is dereferenced.
 * - freelist-pop check (aset.c): a chunk popped from a freelist must carry
 *   the freed marker, i.e. no live chunk may sit on a freelist.
 * - palloc quarantine (aset.c): freed chunks are withheld from reuse for a
 *   while, so a pfree through a stale pointer -- the seed of the whole
 *   family, which is bit-for-bit a legal free -- hits a chunk that still
 *   carries the freed marker and trips the check above at the guilty call.
 * - lifetime attribution (mcxt.c): best-effort record of the last alloc
 *   and the last two frees per chunk, printed whenever a tripwire fires.
 *   Disabled unless MEMTRIPWIRE_ATTRIBUTION is set, because the capture
 *   costs a backtrace() on every palloc and pfree.
 *
 * Portions Copyright (c) 1996-2019, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, Greengage
 *
 * src/include/utils/memtripwire.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef MEMTRIPWIRE_H
#define MEMTRIPWIRE_H

#include "c.h"
#include "utils/memutils.h"

#ifdef MEMORY_CONTEXT_CHECKING

/*
 * Header guard: a cheap checksum over the fields a stale-pointer free or a
 * rogue pointer write would disturb (the freelist link in particular, which
 * doubles as the shared-chunk-header backpointer while the chunk is live).
 * Refreshed by the allocator after every change to the header; verified
 * before the header is consumed.  This is detection, not protection -- the
 * guard cannot stop a write, it only makes sure the next allocator operation
 * that touches the chunk notices.
 */
#define CHUNK_GUARD_MAGIC	UINT64CONST(0x51ED270BA110CA7E)

static inline Size
memtripwire_chunk_guard(const StandardChunkHeader *chunk)
{
	uint64		g = CHUNK_GUARD_MAGIC;

	g ^= (uint64) (uintptr_t) chunk->sharedHeader;
	g ^= g >> 27;
	g *= UINT64CONST(0xBF58476D1CE4E5B9);
	g ^= g >> 31;
	g += (uint64) chunk->size + 1;
	g ^= (uint64) chunk->requested_size;
	g ^= g >> 17;
	g *= UINT64CONST(0x94D049BB133111EB);
	g ^= g >> 30;
	return (Size) g;
}

/*
 * Kill switch for the tripwires, set by the unit-test binaries (see
 * src/test/unit/mock/main_mock.c).  The unit tests link the real allocator
 * objects but drive them with hand-built state and depend on immediate
 * reuse of freed chunks, so the quarantine and the checks are turned off
 * there.  Everywhere else (server debug builds, soaks, ASan builds) the
 * tripwires are active.
 */
extern bool memtripwire_disabled;

/*
 * Lifetime attribution: best-effort record of where the chunk was allocated
 * and where it was freed (twice).  Recorded at native palloc/pfree speed
 * with a backtrace() capture; never fires on its own.  The text is printed
 * via errdetail() by every tripwire PANIC so the seed free is named.
 */
extern void memtripwire_record_alloc(void *pointer);
extern void memtripwire_record_free(void *pointer);
extern const char *memtripwire_attribution(void *pointer);

#endif							/* MEMORY_CONTEXT_CHECKING */

#endif							/* MEMTRIPWIRE_H */
