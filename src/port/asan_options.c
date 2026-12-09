/*-------------------------------------------------------------------------
 *
 * asan_options.c
 *	  default AddressSanitizer runtime options for --enable-asan builds
 *
 * The AddressSanitizer runtime asks the program for default options through
 * __asan_default_options(); options in the ASAN_OPTIONS environment variable
 * override them one by one.  Greengage management tools start initdb, pg_ctl
 * and postgres over ssh without the caller's environment, so these defaults
 * are the only options such processes see.
 *
 * detect_leaks=0: LeakSanitizer makes a short-lived tool that exits with
 * unreachable memory return 23, which fails gpinitsystem and gpstart.
 *
 * abort_on_error=1: after a report a backend would otherwise exit with
 * status 1, which the postmaster takes for an ordinary FATAL exit.
 *
 * detect_odr_violation=1: report a global defined by two modules only if the
 * definitions differ in size.  The regression test library compiles libpq
 * sources on purpose, and the dynamic linker binds their globals to the
 * copies in the postgres binary; the default level aborts on loading it.
 *
 * detect_stack_use_after_return=0 on AArch64 with GCC before 13.4 and 14.3:
 * when it poisons the fake frame of a returning function with an inline
 * memset not stored by pieces, as it does there for frames up to 1 kB, it
 * leaves the frame marked in use (GCC commit 13d971601175, "asan: Fix missing
 * FakeStack flag cleanup").  The fake stack fills after a few thousand calls;
 * from then on every call scans it in vain and gets a real frame: no use
 * after return is caught, and a query can run hundreds of times slower.
 *
 * With ALLOCSET_MALLOC_EVERY_CHUNK (pg_config_manual.h), where every palloc
 * is a malloc of its own: quarantine_size_mb=16, from 256, so that a cluster
 * of many processes fits in memory, and malloc_context_size=15, from 30,
 * which leaves about ten frames past the allocator's own and unwinds and
 * keeps less for each palloc.
 *
 * configure passes -Wl,-u,pg_asan_options_anchor for executables when
 * --enable-asan is given, which pulls this file out of libpgport.  It cannot
 * name __asan_default_options itself: the sanitizer runtime comes first on
 * the link line and its weak default would satisfy the reference.  In other
 * builds nothing references the anchor and the linker leaves the file out.
 *
 * Portions Copyright (c) 2026, Greengage Community.
 *
 * IDENTIFICATION
 *	  src/port/asan_options.c
 *
 *-------------------------------------------------------------------------
 */

#include "c.h"

extern int	pg_asan_options_anchor;
extern const char *__asan_default_options(void);

int			pg_asan_options_anchor;

const char *
__asan_default_options(void)
{
	return "detect_leaks=0:abort_on_error=1:detect_odr_violation=1"
#if defined(__aarch64__) && !defined(__clang__) && \
	(__GNUC__ < 13 || (__GNUC__ == 13 && __GNUC_MINOR__ < 4) || \
	 (__GNUC__ == 14 && __GNUC_MINOR__ < 3))
		":detect_stack_use_after_return=0"
#endif
#ifdef ALLOCSET_MALLOC_EVERY_CHUNK
		":quarantine_size_mb=16:malloc_context_size=15"
#endif
		;
}
