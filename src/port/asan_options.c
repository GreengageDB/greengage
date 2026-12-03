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
	return "detect_leaks=0:abort_on_error=1:detect_odr_violation=1";
}
