top_builddir = ..
include $(top_builddir)/src/Makefile.global
include $(top_builddir)/gpMgmt/Makefile.behave

SUBDIRS= sbin bin doc

$(recurse)

generate_greengage_path_file:
	mkdir -p $(DESTDIR)$(prefix)
	unset LIBPATH; \
	bin/generate-greengage-path.sh > $(DESTDIR)$(prefix)/greengage_path.sh
	@test -z "$(GP_ENV_SCRIPT_ALIAS)" || \
	    ln -sf greengage_path.sh $(DESTDIR)$(prefix)/$(GP_ENV_SCRIPT_ALIAS)

install: generate_greengage_path_file
	mkdir -p $(DESTDIR)$(prefix)/lib/python

	# Setup /lib/python contents
	if [ -e bin/ext/__init__.py ]; then \
	    cp -rp bin/ext/__init__.py $(DESTDIR)$(prefix)/lib/python ; \
	fi
	if [ -e bin/ext/psutil ]; then \
	    cp -rp bin/ext/psutil $(DESTDIR)$(prefix)/lib/python ; \
	fi
	# Move _pg extension to sys.path root for Python 3 import (from _pg import *)
	if [ -e bin/ext/pygresql ]; then \
	    cp -rp bin/ext/pygresql/* $(DESTDIR)$(prefix)/lib/python; \
	fi
	if [ -e bin/ext/yaml ]; then \
	    cp -rp bin/ext/yaml $(DESTDIR)$(prefix)/lib/python ; \
	fi
	if [ -e bin/ext/subprocess32.py ]; then \
	    cp -p bin/ext/subprocess32.py $(DESTDIR)$(prefix)/lib/python ; \
	    cp -p bin/ext/subprocess32-ChangeLog $(DESTDIR)$(prefix)/lib/python ; \
	    cp -p bin/ext/_posixsubprocess.so $(DESTDIR)$(prefix)/lib/python ; \
	fi

# With --enable-asan, the management tools load the instrumented libpq from
# $(prefix)/lib (gppylib imports _pg) in an uninstrumented Python, which
# aborts because the sanitizer runtime is not the first library.  Ask the
# runtime to accept that instead of preloading it: a global LD_PRELOAD
# deadlocks non-instrumented tools, procps' ps in particular.
# log_path sends every report to a complete per-process file; with it set,
# reports no longer reach the stderr the syslogger captures, so anything
# reading reports must look at the files instead.  A failed log_path is
# fatal (abort_on_error is on), and the directory must be writable by
# whoever ends up sourcing this file: CI scripts su from root to gpadmin
# without resetting HOME, so ${HOME} points wherever the source chain
# started.  /var/tmp is world-writable on every supported image and gives
# every user the same location.
# 6.x: greengage_path.sh does not source this file yet; export ASAN_OPTIONS
# or source the file manually.
# quarantine_size_mb is a compromise between memory and diagnosability:
# every instrumented process retains that much freed memory un-reusable,
# and the CI run died under memory pressure at 64 MB, while 16 MB is small
# enough for freed metadata to be recycled before a premature Release is
# noticed -- silent corruption instead of a use-after-free report.  32 MB
# paired with MAX_CONNECTIONS=6 in the workflow keeps the run alive while
# keeping the larger window.
ifeq ($(enable_asan),yes)
install: install-asan-environment

install-asan-environment:
	mkdir -p $(DESTDIR)$(prefix)/etc/environment.d
	printf '%s\n' 'ASAN_OPTIONS=$${ASAN_OPTIONS:-detect_leaks=0:verify_asan_link_order=0:quarantine_size_mb=32:malloc_context_size=15:log_path=/var/tmp/asanlogs/asan}' \
	  > $(DESTDIR)$(prefix)/etc/environment.d/50-asan.conf
endif

clean distclean:
	$(MAKE) -C bin $@
