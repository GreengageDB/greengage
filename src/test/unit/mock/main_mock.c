/*
 * This is a mock version of src/backend/main/main.c. In a unit test, the test
 * program contains the real main() function, so we don't want to link the
 * postgres backend's main() function into the test program. (Alternatively,
 * we could use ld's --wrap option and call the test program's main()
 * __wrap_main(), but this seems nicer.)
 */

#include "postgres.h"

#include "utils/memtripwire.h"

/* The only thing we need from main.c is this global variable */
const char *progname;

/*
 * The unit tests link the real allocator and drive it with hand-built
 * state; several of them depend on freed chunks being reused immediately
 * (the freelist is LIFO, so a pfree followed by a same-size palloc
 * silently heals their stale pointers).  The ADBDEV-11099 quarantine
 * withholds freed chunks from reuse and turns that into stale reads of
 * clobbered memory, so switch the tripwires off here -- their CI value is
 * in the server regression and soak runs, not in these binaries.
 */
__attribute__((constructor))
static void
memtripwire_disable_for_unittests(void)
{
#ifdef MEMORY_CONTEXT_CHECKING
	memtripwire_disabled = true;
#endif
}
