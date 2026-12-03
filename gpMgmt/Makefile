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

# With --enable-asan, psycopg2 in the uninstrumented Python loads the
# instrumented libpq, which aborts unless the sanitizer runtime is preloaded.
# greengage_path.sh sources this file, also for commands run over ssh.
# shortcut: the runtime path comes from GCC; Clang builds must edit the file.
ifeq ($(enable_asan),yes)
install: install-asan-environment

install-asan-environment:
	mkdir -p $(DESTDIR)$(prefix)/etc/environment.d
	printf '%s\n' 'LD_PRELOAD=$(shell $(CC) -print-file-name=libasan.so)' \
	  'ASAN_OPTIONS=$${ASAN_OPTIONS:-detect_leaks=0}' \
	  > $(DESTDIR)$(prefix)/etc/environment.d/50-asan.conf
endif

clean distclean:
	$(MAKE) -C bin $@
