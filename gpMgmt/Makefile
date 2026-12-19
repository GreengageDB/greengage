top_builddir = ..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/gpMgmt/Makefile.behave

SUBDIRS = sbin bin doc
PIP ?= python3 -m pip
PYLIB_TARGET_DIR = $(DESTDIR)$(prefix)/lib/python
PIP_TARGET = $(PYLIB_TARGET_DIR)/vendor

.ext-pip-deps: requirements.txt
	mkdir -p $(PIP_TARGET)
	$(PIP) install \
	--no-compile \
	--target $(PIP_TARGET) \
	-r $<
	touch $@

$(recurse)

generate_greengage_path_file:
	mkdir -p $(DESTDIR)$(prefix)
	unset LIBPATH; \
	bin/generate-greengage-path.sh > $(DESTDIR)$(prefix)/greengage_path.sh

install: generate_greengage_path_file .ext-pip-deps
	mkdir -p $(PYLIB_TARGET_DIR)

	# Setup /lib/python contents
	if [ -e bin/ext/__init__.py ]; then \
	    cp -rp bin/ext/__init__.py $(PYLIB_TARGET_DIR) ; \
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
	  'ASAN_OPTIONS=detect_leaks=0$${ASAN_OPTIONS:+:$$ASAN_OPTIONS}' \
	  > $(DESTDIR)$(prefix)/etc/environment.d/50-asan.conf
endif

clean distclean:
	rm -f .ext-pip-deps
	rm -rf $(PIP_TARGET)
	$(MAKE) -C bin $@
